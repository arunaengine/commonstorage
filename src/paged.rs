// SPDX-License-Identifier: MIT OR Apache-2.0
//! Ranges of databases that answer in pages instead of row by row.

use std::collections::VecDeque;
use std::ops::Bound;

use byteview::ByteView;

use crate::engine::KeyBounds;
use crate::error::Result;

pub(crate) type Pair = (ByteView, ByteView);

/// Rows of the first page. Later pages double up to [`LAST_PAGE`], so short reads stay cheap.
const FIRST_PAGE: usize = 16;
const LAST_PAGE: usize = 1024;

/// The first rows of a range in reading order.
pub(crate) struct Page {
    pub(crate) rows: Vec<Pair>,
    /// Key to go on from, or `None` when the range holds no further row. It may be set with no
    /// rows at all.
    pub(crate) next: Option<ByteView>,
}

impl Page {
    /// A page that asked for `limit` rows and got `rows`; a full page may have a successor.
    pub(crate) fn of(rows: Vec<Pair>, limit: usize) -> Self {
        let next = match rows.last() {
            Some((key, _)) if rows.len() >= limit => Some(key.clone()),
            _ => None,
        };
        Self { rows, next }
    }
}

/// One fixed state that answers pages. Later commits must not change its answers.
pub(crate) trait PageSource: Send {
    /// Up to about `limit` rows within `bounds`, from the upper end when `reverse` is set.
    fn page(&self, bounds: KeyBounds<'_>, reverse: bool, limit: usize) -> Result<Page>;
}

/// Reads a range page by page from either end.
pub(crate) struct PagedRows {
    source: Box<dyn PageSource>,
    start: Bound<ByteView>,
    end: Bound<ByteView>,
    front: VecDeque<Pair>,
    back: VecDeque<Pair>,
    limit: usize,
    /// No row lies between the two buffers.
    met: bool,
}

impl PagedRows {
    pub(crate) fn new(source: impl PageSource + 'static, bounds: KeyBounds<'_>) -> Self {
        Self {
            source: Box::new(source),
            start: bounds.0.map(ByteView::from),
            end: bounds.1.map(ByteView::from),
            front: VecDeque::new(),
            back: VecDeque::new(),
            limit: FIRST_PAGE,
            met: false,
        }
    }

    fn fill(&mut self, reverse: bool) -> Result<()> {
        let bounds = (as_slice(&self.start), as_slice(&self.end));
        let page = self.source.page(bounds, reverse, self.limit);
        let page = page.inspect_err(|_| self.met = true)?;
        self.limit = (self.limit * 2).min(LAST_PAGE);
        match page.next {
            Some(next) if reverse => self.end = Bound::Excluded(next),
            Some(next) => self.start = Bound::Excluded(next),
            None => self.met = true,
        }
        match reverse {
            true => self.back.extend(page.rows),
            false => self.front.extend(page.rows),
        }
        Ok(())
    }

    /// The next row from one end: from its own buffer, a new page, or the other end's buffer.
    fn take(&mut self, reverse: bool) -> Option<Result<Pair>> {
        loop {
            let own = match reverse {
                true => self.back.pop_front(),
                false => self.front.pop_front(),
            };
            if let Some(row) = own {
                return Some(Ok(row));
            }
            if self.met {
                return match reverse {
                    true => self.front.pop_back(),
                    false => self.back.pop_back(),
                }
                .map(Ok);
            }
            if let Err(error) = self.fill(reverse) {
                self.front.clear();
                self.back.clear();
                return Some(Err(error));
            }
        }
    }
}

impl Iterator for PagedRows {
    type Item = Result<Pair>;

    fn next(&mut self) -> Option<Self::Item> {
        self.take(false)
    }
}

impl DoubleEndedIterator for PagedRows {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.take(true)
    }
}

fn as_slice(bound: &Bound<ByteView>) -> Bound<&[u8]> {
    bound.as_ref().map(|key| &**key)
}
