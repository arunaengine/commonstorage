// SPDX-License-Identifier: MIT OR Apache-2.0
//! The rows of a commit as one block of bytes. A block costs a few pages in the write log, where
//! rows in their tables cost one page each. The tables get them later, many at once.

use byteview::ByteView;
use xxhash_rust::xxh3::xxh3_64;

use crate::changes::{KeyspaceId, Writes};
use crate::error::{Error, ErrorKind, Result};
use crate::sqlite::table::SqliteTable;

/// Bytes after which another block begins. SQLite allows a thousand million for one, and a longer
/// row is alone in its block.
const BLOCK_BYTES: usize = 64 << 20;
/// Bytes of the checksum at the start of a block.
const CHECKSUM: usize = 8;
/// Bytes of the head of a run.
const HEAD: usize = 12;
/// Stands for the length of the value where the row is removed.
const REMOVED: u32 = u32::MAX;

/// Writes the rows of `commits` into blocks. They hold for each run of rows of one keyspace its
/// number and theirs, and for each row the lengths of its key and value and then both.
pub(crate) fn encode(commits: &[Writes<SqliteTable>]) -> Vec<Vec<u8>> {
    let bytes: usize = commits
        .iter()
        .map(|writes| writes.bytes + writes.rows.len() * 7)
        .sum();
    let mut blocks = Vec::new();
    let mut block = begin(bytes);
    for writes in commits {
        for rows in (writes.rows).chunk_by(|one, next| one.table == next.table) {
            let id = writes.tables[rows[0].table].info.id;
            let mut count_place = begin_run(&mut block, id);
            let mut count = 0_u32;
            for row in rows {
                let length = row.value.as_ref().map_or(0, |value| value.len());
                let has_rows = block.len() > CHECKSUM + HEAD;
                if has_rows && block.len() + row.key.len() + length > BLOCK_BYTES {
                    set_count(&mut block, count_place, count);
                    blocks.push(std::mem::replace(&mut block, begin(bytes)));
                    (count_place, count) = (begin_run(&mut block, id), 0);
                }
                let value = row.value.as_deref();
                // A key has up to 65,535 bytes and a value fewer than a thousand million.
                block.extend_from_slice(&(row.key.len() as u16).to_le_bytes());
                let length = value.map_or(REMOVED, |value| value.len() as u32);
                block.extend_from_slice(&length.to_le_bytes());
                block.extend_from_slice(&row.key);
                block.extend_from_slice(value.unwrap_or_default());
                count += 1;
            }
            set_count(&mut block, count_place, count);
        }
    }
    blocks.push(block);
    for block in &mut blocks {
        let checksum = xxh3_64(&block[CHECKSUM..]);
        block[..CHECKSUM].copy_from_slice(&checksum.to_le_bytes());
    }
    blocks
}

fn begin(bytes: usize) -> Vec<u8> {
    let mut block = Vec::with_capacity(bytes.min(BLOCK_BYTES) + 1024);
    block.resize(CHECKSUM, 0);
    block
}

/// Writes the head of a run and returns where the number of its rows goes.
fn begin_run(block: &mut Vec<u8>, id: KeyspaceId) -> usize {
    block.extend_from_slice(&id.to_le_bytes());
    block.extend_from_slice(&[0; 4]);
    block.len() - 4
}

fn set_count(block: &mut [u8], place: usize, count: u32) {
    block[place..place + 4].copy_from_slice(&count.to_le_bytes());
}

/// Gives each row of a block to `take`, in their order.
pub(crate) fn decode(
    block: &[u8],
    mut take: impl FnMut(KeyspaceId, ByteView, Option<ByteView>) -> Result<()>,
) -> Result<()> {
    let mut rest = Rest(block);
    let checksum = u64::from_le_bytes(rest.array()?);
    if xxh3_64(rest.0) != checksum {
        return Err(damaged());
    }
    while !rest.0.is_empty() {
        let id = u64::from_le_bytes(rest.array()?);
        for _ in 0..u32::from_le_bytes(rest.array()?) {
            let key = usize::from(u16::from_le_bytes(rest.array()?));
            let length = u32::from_le_bytes(rest.array()?);
            let key = rest.take(key)?.into();
            let value = match length {
                REMOVED => None,
                length => Some(rest.take(length as usize)?.into()),
            };
            take(id, key, value)?;
        }
    }
    Ok(())
}

/// The bytes of a block that are not read yet.
struct Rest<'a>(&'a [u8]);

impl<'a> Rest<'a> {
    fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(count).ok_or_else(damaged)?;
        self.0 = rest;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let (taken, rest) = self.0.split_first_chunk().ok_or_else(damaged)?;
        self.0 = rest;
        Ok(*taken)
    }
}

pub(crate) fn damaged() -> Error {
    let message = "a block of the last commits has another checksum or an unknown keyspace";
    Error::new(ErrorKind::Damaged, message)
}
