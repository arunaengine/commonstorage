// SPDX-License-Identifier: MIT OR Apache-2.0
//! Whose turn it is to commit, and how callers that wait at the same time share one commit.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::Thread;

use crate::error::{Error, ErrorKind, Result};

/// Members and bytes that share one commit at most. A larger member commits alone.
const GROUP_MEMBERS: usize = 64;
const GROUP_BYTES: usize = 8 << 20;

/// Lets one caller at a time lead. A leader applies what has waited until then, and nobody waits
/// for more callers to come. Commits that wait for the disk never share with those that do not.
pub(crate) struct CommitGroup<C>(Mutex<GroupState<C>>);

struct GroupState<C> {
    leading: bool,
    last_ticket: u64,
    /// Commits that wait, first those that need no disk, then those that do.
    queues: [VecDeque<Member<C>>; 2],
    /// Callers that want to lead without a commit.
    alone: VecDeque<u64>,
    /// Every caller that waits, by its ticket.
    places: BTreeMap<u64, Place>,
}

pub(crate) struct Member<C> {
    pub(crate) commit: C,
    /// Whether the commit has to reach the disk before it is visible.
    pub(crate) durable: bool,
    pub(crate) bytes: usize,
    ticket: u64,
}

struct Place {
    thread: Thread,
    turn: Turn,
}

enum Turn {
    Waits,
    Leads,
    Done(Result<()>),
}

impl<C> Member<C> {
    pub(crate) fn new(commit: C, durable: bool, bytes: usize) -> Self {
        Self {
            commit,
            durable,
            bytes,
            ticket: 0,
        }
    }
}

impl<C> Default for CommitGroup<C> {
    fn default() -> Self {
        Self(Mutex::new(GroupState {
            leading: false,
            last_ticket: 0,
            queues: [VecDeque::new(), VecDeque::new()],
            alone: VecDeque::new(),
            places: BTreeMap::new(),
        }))
    }
}

impl<C> CommitGroup<C> {
    /// The lead, if nobody has it or waits for it.
    #[inline]
    pub(crate) fn try_lead(&self) -> Option<Lead<'_, C>> {
        let mut state = self.lock();
        if !state.is_free() {
            return None;
        }
        state.leading = true;
        Some(Lead(self))
    }

    /// Returns once `member` is applied or refused, by this caller or by the one that led when
    /// it came. `apply` answers each commit it is given, in their order.
    pub(crate) fn wait(
        &self,
        member: Member<C>,
        apply: impl Fn(Vec<C>) -> Vec<Result<()>>,
    ) -> Result<()> {
        let durable = member.durable;
        let mut state = self.lock();
        let ticket = state.enter();
        state.queues[usize::from(durable)].push_back(Member { ticket, ..member });
        drop(state);
        loop {
            if let Some(answer) = self.wait_turn(ticket) {
                return answer;
            }
            let _lead = Lead(self);
            // The others need no disk, so they go first and do not wait for this one.
            if durable {
                self.apply_waiting(false, ticket, &apply);
            }
            self.apply_waiting(durable, ticket, &apply);
        }
    }

    /// Waits for the lead and keeps it, with no commit in between, until the guard drops.
    #[cfg(any(test, feature = "fjall", feature = "test-hooks"))]
    pub(crate) fn lead(&self) -> Lead<'_, C> {
        if let Some(lead) = self.try_lead() {
            return lead;
        }
        let mut state = self.lock();
        let ticket = state.enter();
        state.alone.push_back(ticket);
        drop(state);
        while self.wait_turn(ticket).is_some() {}
        let mut state = self.lock();
        state.places.remove(&ticket);
        state.alone.retain(|waiting| *waiting != ticket);
        drop(state);
        Lead(self)
    }

    /// Commits that wait for their turn now.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn waiting(&self) -> usize {
        self.lock().queues.iter().map(VecDeque::len).sum()
    }

    /// Waits for the answer of a commit, or for the lead, which gives `None`.
    fn wait_turn(&self, ticket: u64) -> Option<Result<()>> {
        loop {
            let mut state = self.lock();
            let leading = state.leading;
            let Some(place) = state.places.get_mut(&ticket) else {
                return Some(Err(unfinished()));
            };
            match std::mem::replace(&mut place.turn, Turn::Waits) {
                Turn::Done(answer) => {
                    state.places.remove(&ticket);
                    return Some(answer);
                }
                Turn::Waits if leading => {}
                Turn::Waits | Turn::Leads => {
                    state.leading = true;
                    return None;
                }
            }
            drop(state);
            std::thread::park();
        }
    }

    /// Applies commits of one queue for the caller that leads with `ticket`.
    fn apply_waiting(
        &self,
        durable: bool,
        ticket: u64,
        apply: &impl Fn(Vec<C>) -> Vec<Result<()>>,
    ) {
        let members = self.lock().take_members(durable);
        if members.is_empty() {
            return;
        }
        let (tickets, commits) = (members.into_iter())
            .map(|member| (member.ticket, member.commit))
            .unzip();
        let mut answers = Answers {
            group: self,
            leader: ticket,
            tickets,
            answers: None,
        };
        answers.answers = Some(apply(commits));
    }

    fn lock(&self) -> MutexGuard<'_, GroupState<C>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<C> GroupState<C> {
    fn is_free(&self) -> bool {
        !self.leading && self.alone.is_empty() && self.queues.iter().all(VecDeque::is_empty)
    }

    fn enter(&mut self) -> u64 {
        self.last_ticket += 1;
        let place = Place {
            thread: std::thread::current(),
            turn: Turn::Waits,
        };
        self.places.insert(self.last_ticket, place);
        self.last_ticket
    }

    /// Removes the members of the next commit from the front of a queue, at least one.
    fn take_members(&mut self, durable: bool) -> Vec<Member<C>> {
        let queue = &mut self.queues[usize::from(durable)];
        let mut bytes = 0_usize;
        let fitting = queue.iter().take(GROUP_MEMBERS).take_while(|member| {
            bytes = bytes.saturating_add(member.bytes);
            bytes <= GROUP_BYTES
        });
        let count = fitting.count().max(1).min(queue.len());
        queue.drain(..count).collect()
    }

    /// Ends a lead and names the caller to wake.
    fn pass_on(&mut self) -> Option<Thread> {
        let first = |queue: &VecDeque<Member<C>>| queue.front().map(|member| member.ticket);
        let [quick, durable] = &self.queues;
        let (quick, slow) = (first(quick), [first(durable), self.alone.front().copied()]);
        let slow = slow.into_iter().flatten().min();
        // Quick commits take a free lead before a sleeping thread wakes, and those that wait join
        // them. Others would never get it that way, so then the lead goes to the oldest caller.
        self.leading = false;
        let next = quick.into_iter().chain(slow).min()?;
        let place = self.places.get_mut(&next)?;
        if slow.is_some() {
            self.leading = true;
            place.turn = Turn::Leads;
        }
        Some(place.thread.clone())
    }
}

/// The lead, passed on when it drops, also by a panic.
pub(crate) struct Lead<'a, C>(&'a CommitGroup<C>);

impl<C> Drop for Lead<'_, C> {
    fn drop(&mut self) {
        let next = self.0.lock().pass_on();
        if let Some(thread) = next {
            thread.unpark();
        }
    }
}

/// Hands out the answers of one commit, also when it panics, so that nobody waits forever.
struct Answers<'a, C> {
    group: &'a CommitGroup<C>,
    leader: u64,
    tickets: Vec<u64>,
    /// Missing after a panic.
    answers: Option<Vec<Result<()>>>,
}

impl<C> Drop for Answers<'_, C> {
    fn drop(&mut self) {
        let panicked = self.answers.is_none();
        let mut answers = self.answers.take().unwrap_or_default().into_iter();
        let mut woken = Vec::with_capacity(self.tickets.len());
        let mut state = self.group.lock();
        for ticket in &self.tickets {
            let answer = answers.next().unwrap_or_else(|| Err(unfinished()));
            if let Some(place) = state.places.get_mut(ticket) {
                place.turn = Turn::Done(answer);
                if *ticket != self.leader {
                    woken.push(place.thread.clone());
                }
            }
        }
        if panicked {
            // Its own commit may still wait for a later turn, and nobody would answer it.
            state.places.remove(&self.leader);
            for queue in &mut state.queues {
                queue.retain(|member| member.ticket != self.leader);
            }
        }
        drop(state);
        for thread in woken {
            thread.unpark();
        }
    }
}

/// The outcome is unknown, since the commit may have panicked after it reached the disk.
fn unfinished() -> Error {
    let message = "the commit this one had joined did not finish";
    Error::new(ErrorKind::Io, message)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    use super::{CommitGroup, GROUP_BYTES, GROUP_MEMBERS, Member};
    use crate::error::Result;

    /// What each commit was given while callers with these bytes had waited in their order.
    fn commits(callers: Vec<(bool, usize)>) -> Vec<Vec<usize>> {
        let (group, commits) = (CommitGroup::default(), Mutex::new(Vec::new()));
        let apply = |members: Vec<usize>| -> Vec<Result<()>> {
            let answers = members.iter().map(|_| Ok(())).collect();
            commits.lock().unwrap().push(members);
            answers
        };
        std::thread::scope(|scope| {
            let lead = group.lead();
            for (number, (durable, bytes)) in callers.into_iter().enumerate() {
                let (group, apply) = (&group, &apply);
                let member = Member::new(number, durable, bytes);
                scope.spawn(move || group.wait(member, apply).unwrap());
                let deadline = Instant::now() + Duration::from_secs(60);
                while group.waiting() <= number {
                    assert!(Instant::now() < deadline, "caller {number} never waited");
                    std::thread::yield_now();
                }
            }
            drop(lead);
        });
        assert!(group.lock().places.is_empty() && group.lock().is_free());
        commits.into_inner().unwrap()
    }

    /// Callers join the next commit in the order they came, up to its limits.
    #[test]
    fn groups_have_limits() {
        let callers = vec![(true, 1); GROUP_MEMBERS + 3];
        let all: Vec<_> = (0..GROUP_MEMBERS + 3).collect();
        let (first, second) = all.split_at(GROUP_MEMBERS);
        assert_eq!(commits(callers), [first, second]);
        let half = GROUP_BYTES / 2;
        let sizes = [half, half, 1, GROUP_BYTES + 1, 1];
        let found = commits(sizes.map(|bytes| (true, bytes)).to_vec());
        assert_eq!(found, [vec![0, 1], vec![2], vec![3], vec![4]]);
    }

    #[test]
    fn quick_ones_first() {
        let callers = [true, false, true, false].map(|durable| (durable, 1));
        assert_eq!(commits(callers.to_vec()), [vec![1, 3], vec![0, 2]]);
    }

    /// Whoever has waited longest gets the lead, whatever it is wanted for.
    #[test]
    fn oldest_caller_leads() {
        // Nothing for a caller that wants to be alone, else whether its commit is durable.
        let kinds = [None, Some(false), Some(true)];
        for (first, second) in [(0, 1), (1, 0), (0, 2), (2, 0), (0, 0)] {
            let (group, turns) = (CommitGroup::default(), Mutex::new(Vec::new()));
            std::thread::scope(|scope| {
                let lead = group.lead();
                for (number, kind) in [kinds[first], kinds[second]].into_iter().enumerate() {
                    let (group, turns) = (&group, &turns);
                    scope.spawn(move || match kind {
                        None => {
                            let _lead = group.lead();
                            turns.lock().unwrap().push(number);
                        }
                        Some(durable) => {
                            let apply = |members: Vec<usize>| {
                                turns.lock().unwrap().extend(&members);
                                vec![Ok(()); members.len()]
                            };
                            group.wait(Member::new(number, durable, 1), apply).unwrap();
                        }
                    });
                    let deadline = Instant::now() + Duration::from_secs(60);
                    while group.lock().places.len() <= number {
                        assert!(Instant::now() < deadline, "caller {number} never waited");
                        std::thread::yield_now();
                    }
                }
                drop(lead);
            });
            let turns = turns.into_inner().unwrap();
            assert_eq!(
                turns,
                [0, 1],
                "{:?} before {:?}",
                kinds[first],
                kinds[second]
            );
        }
    }
}
