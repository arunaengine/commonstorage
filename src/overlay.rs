// SPDX-License-Identifier: MIT OR Apache-2.0
//! Lays the writes of a transaction over the rows it reads, row by row from either end.

use std::cmp::Ordering;
use std::ops::Bound;
use std::sync::Arc;

use byteview::ByteView;

use crate::buffered::TableWrites;
use crate::engine::KeyBounds;
use crate::read::{Row, Rows};

/// Rows of a snapshot and the writes of a transaction, merged in the order of their keys.
pub(crate) struct Overlay {
    rows: Rows,
    writes: Arc<TableWrites>,
    /// The writes between these bounds have not been passed yet.
    start: Bound<ByteView>,
    end: Bound<ByteView>,
    /// What comes next at the front and at the back.
    heads: [Head; 2],
}

#[derive(Default)]
struct Head {
    row: Option<Row>,
    write: Option<(ByteView, Option<ByteView>)>,
}

impl Overlay {
    pub(crate) fn new(rows: Rows, writes: Arc<TableWrites>, bounds: KeyBounds<'_>) -> Self {
        let mut overlay = Self {
            rows,
            writes,
            start: bounds.0.map(ByteView::from),
            end: bounds.1.map(ByteView::from),
            heads: Default::default(),
        };
        overlay.find_write(false);
        overlay.find_write(true);
        overlay
    }

    /// The next row from one end, with the write of a key in the place of its stored row.
    pub(crate) fn take(&mut self, reverse: bool) -> Option<Row> {
        let (own, other) = (usize::from(reverse), usize::from(!reverse));
        loop {
            let waiting = self.heads[own].row.take();
            let row = waiting.or_else(|| match reverse {
                true => self.rows.next_back(),
                false => self.rows.next(),
            });
            // The last row may wait at the other end already.
            let row = row.or_else(|| self.heads[other].row.take());
            let Some((written, _)) = &self.heads[own].write else {
                return row;
            };
            let order = match row.as_ref().map(Row::known_key) {
                None => Ordering::Greater,
                // A failed read has no key and comes first, since the range ends with it.
                Some(None) => Ordering::Less,
                Some(Some(key)) if reverse => written.cmp(key),
                Some(Some(key)) => key.cmp(written),
            };
            match order {
                Ordering::Less => return row,
                Ordering::Equal => {}
                Ordering::Greater => self.heads[own].row = row,
            }
            if let Some(row) = self.take_write(reverse) {
                return Some(row);
            }
        }
    }

    /// Passes the write at one end and returns its row, unless it removes one.
    fn take_write(&mut self, reverse: bool) -> Option<Row> {
        let (key, value) = self.heads[usize::from(reverse)].write.take()?;
        let passed = Bound::Excluded(key.clone());
        match reverse {
            true => self.end = passed,
            false => self.start = passed,
        }
        self.find_write(reverse);
        // The last write waits at both ends.
        let other = &mut self.heads[usize::from(!reverse)].write;
        if other.as_ref().is_some_and(|(other, _)| *other == key) {
            *other = None;
        }
        value.map(|value| Row::pair(key, value))
    }

    fn find_write(&mut self, reverse: bool) {
        let bounds = (self.start.as_ref(), self.end.as_ref());
        let mut left = self.writes.range::<ByteView, _>(bounds);
        let next = match reverse {
            true => left.next_back(),
            false => left.next(),
        };
        let next = next.map(|(key, value)| (key.clone(), value.clone()));
        self.heads[usize::from(reverse)].write = next;
    }
}
