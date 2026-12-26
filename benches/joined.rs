// SPDX-License-Identifier: MIT OR Apache-2.0
//! Measures documents of 20 rows in several keyspaces: each in a commit of its own, and many in
//! one joined commit. Words on the command line choose cases, such as `sqlite` or `beside`.
//! `ROUNDS` sets the rounds, `DOCUMENTS` those of one round, `MEMBERS` those of one commit, and
//! `KEYSPACES` over how many keyspaces the rows of a document are spread. `SMALL_ROWS=1` gives
//! that hint for them. With `TURNS=1` each round waits for a line on the input and prints its
//! microseconds per document, also those on a processor, so that two versions can take turns.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use commonstorage::{
    Database, DatabaseKind, Durability, Keyspace, KeyspaceOptions, OpenOptions, Readable,
    WriteTransaction,
};

/// Rows of a document in its keyspaces, apart from the counter that all of them raise.
const ROWS: u64 = 19;

fn main() {
    let words: Vec<String> = (std::env::args().skip(1))
        .filter(|word| !word.starts_with('-'))
        .collect();
    let number = |name, other| {
        let text = std::env::var(name).ok();
        text.and_then(|text| text.parse().ok()).unwrap_or(other)
    };
    let (rounds, documents) = (number("ROUNDS", 7), number("DOCUMENTS", 20_000));
    let (members, keyspaces) = (number("MEMBERS", 512), number("KEYSPACES", 6));
    let turns = number("TURNS", 0) == 1;
    println!(
        "{:<26} {:>10} {:>7} {:>12} {:>12}",
        "documents per second", "median", "spread", "commit us", "longest us"
    );
    for kind in DatabaseKind::DURABLE {
        // Transactions of other work that began after each of the last commits and are open.
        for (name, members, open) in [
            ("single", 1, 0),
            ("joined", members, 0),
            ("joined beside", members, 1),
        ] {
            let title = format!("{kind} {name}");
            if !words.iter().all(|word| title.contains(word.as_str())) {
                continue;
            }
            let mut rates = Vec::new();
            let mut commits = Vec::new();
            for _ in 0..rounds {
                if turns {
                    std::io::stdin().read_line(&mut String::new()).unwrap();
                }
                let started = Instant::now();
                let folder = tempfile::tempdir().expect("a temporary folder");
                let store = Store::open(*kind, folder.path(), keyspaces);
                let (opened, before) = (started.elapsed(), busy_time());
                store.write(documents, members, open, &mut commits);
                let elapsed = (started.elapsed() - opened).as_secs_f64();
                rates.push(documents as f64 / elapsed);
                if turns {
                    let busy = (busy_time() - before) as f64 / documents as f64 / 1e3;
                    println!(
                        "{title:<26} {:.1} {busy:.1}",
                        elapsed / documents as f64 * 1e6
                    );
                }
            }
            if turns {
                continue;
            }
            rates.sort_unstable_by(f64::total_cmp);
            commits.sort_unstable();
            let median = rates[rates.len() / 2];
            let spread = (rates[rates.len() * 3 / 4] - rates[rates.len() / 4]) / median;
            let mean = commits.iter().sum::<Duration>() / commits.len() as u32;
            println!(
                "{title:<26} {median:>10.0} {:>6.0}% {:>12} {:>12}",
                spread * 100.0,
                mean.as_micros(),
                commits[commits.len() - 1].as_micros()
            );
        }
    }
}

/// Nanoseconds that this thread has been on a processor, or zero where the system does not tell.
fn busy_time() -> u64 {
    let times = std::fs::read_to_string("/proc/thread-self/schedstat").unwrap_or_default();
    let first = times.split_whitespace().next();
    first.and_then(|time| time.parse().ok()).unwrap_or(0)
}

struct Store {
    database: Database,
    tables: Vec<Keyspace>,
    counters: Keyspace,
}

impl Store {
    fn open(kind: DatabaseKind, folder: &std::path::Path, keyspaces: u64) -> Self {
        let database = Database::open(kind, folder, OpenOptions::new()).unwrap();
        let open = |name: String| {
            let small = std::env::var("SMALL_ROWS").is_ok_and(|small| small == "1");
            let options = KeyspaceOptions::default().small_rows(small);
            database.keyspace(&name, options).unwrap()
        };
        let tables = (0..keyspaces).map(|number| open(format!("rows {number}")));
        let tables = tables.collect();
        let counters = open("counters".to_owned());
        Self {
            database,
            tables,
            counters,
        }
    }

    /// One thread writes all documents and keeps `open` transactions from between its commits.
    fn write(&self, documents: u64, members: u64, open: usize, commits: &mut Vec<Duration>) {
        let mut others: VecDeque<WriteTransaction> = VecDeque::new();
        for start in (0..documents).step_by(members as usize) {
            let group = start..(start + members).min(documents);
            let mut transactions: Vec<_> = group.map(|number| self.document(number)).collect();
            let started = Instant::now();
            if members == 1 {
                let mut transaction = transactions.remove(0);
                let count = self.count(&transaction);
                transaction.insert(&self.counters, "count", (count + 1).to_be_bytes());
                transaction.commit().unwrap();
            } else {
                self.join(transactions);
            }
            commits.push(started.elapsed());
            if open > 0 {
                others.push_back(self.database.transaction().unwrap());
                others.drain(..others.len().saturating_sub(open));
            }
        }
        assert_eq!(self.count(&self.database.snapshot()), documents);
    }

    fn join(&self, transactions: Vec<WriteTransaction>) {
        let prepare = |_: usize, view: &WriteTransaction, member: &mut WriteTransaction| {
            let count = self.count(view) + 1;
            member.insert(&self.counters, "count", count.to_be_bytes());
            Ok(())
        };
        let answers = (self.database).commit_joined(transactions, Durability::Buffer, prepare);
        assert!(answers.iter().all(Result::is_ok));
    }

    /// Reads whether the document is there and writes its rows with keys as others spread them.
    fn document(&self, number: u64) -> WriteTransaction {
        let mut transaction = self.database.transaction().unwrap();
        let id = number.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        for row in 0..ROWS {
            let table = &self.tables[row as usize % self.tables.len()];
            let key = [id.to_be_bytes(), row.to_be_bytes()].concat();
            if row < 3 {
                assert!(!transaction.contains_key(table, &key).unwrap());
            }
            transaction.insert(table, key, value(id ^ row, 100 + (row * 21) as usize));
        }
        transaction
    }

    fn count(&self, view: &impl Readable) -> u64 {
        let stored = view.get(&self.counters, "count").unwrap();
        stored.map_or(0, |stored| {
            u64::from_be_bytes(stored[..].try_into().unwrap())
        })
    }
}

/// Bytes that no compression makes much shorter.
fn value(seed: u64, length: usize) -> Vec<u8> {
    let mut state = seed;
    let mut value = Vec::with_capacity(length + 8);
    while value.len() < length {
        state = (state ^ (state >> 29)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        value.extend_from_slice(&state.to_le_bytes());
    }
    value.truncate(length);
    value
}
