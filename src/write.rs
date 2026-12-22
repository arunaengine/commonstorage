// SPDX-License-Identifier: MIT OR Apache-2.0
//! Writes that are applied together: blind batches and transactions that check their reads.

use std::sync::Arc;

use byteview::ByteView;

use crate::config::Durability;
use crate::database::Shared;
use crate::engine::{AnyBatch, AnyKeyspace, AnyTransaction, Reader, Writer, with_keyspace};
use crate::error::{Error, ErrorKind, Result};
use crate::keyspace::Keyspace;
use crate::read::impl_readable;

/// The longest key, in bytes.
pub(crate) const KEY_BYTES: usize = 65_535;
/// The longest value, in bytes. SQLite allows a thousand million for a whole row.
const VALUE_BYTES: usize = 999_000_000;

/// Writes that become visible together. Dropping the batch discards them.
#[must_use = "a batch does nothing until it is committed"]
pub struct WriteBatch {
    database: Arc<Shared>,
    writes: Result<AnyBatch>,
    len: usize,
    durability: Durability,
}

impl WriteBatch {
    pub(crate) fn new(database: Arc<Shared>, writes: Result<AnyBatch>) -> Self {
        Self {
            database,
            writes,
            len: 0,
            durability: Durability::Buffer,
        }
    }

    /// How durable the commit is before it returns; [`Durability::Buffer`] unless set.
    pub fn durability(mut self, durability: Durability) -> Self {
        self.durability = durability;
        self
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn insert(
        &mut self,
        keyspace: impl AsRef<Keyspace>,
        key: impl Into<ByteView>,
        value: impl Into<ByteView>,
    ) {
        self.write(keyspace.as_ref(), key.into(), Some(value.into()));
    }

    #[inline]
    pub fn remove(&mut self, keyspace: impl AsRef<Keyspace>, key: impl Into<ByteView>) {
        self.write(keyspace.as_ref(), key.into(), None);
    }

    #[inline]
    fn write(&mut self, keyspace: &Keyspace, key: ByteView, value: Option<ByteView>) {
        self.len += 1;
        let Ok(writes) = &mut self.writes else {
            return;
        };
        if let Err(error) = check_row(&key, value.as_ref()) {
            self.writes = Err(error);
            return;
        }
        let table = match keyspace.owned_by(self.database.id()) {
            Ok(table) => table,
            Err(error) => {
                self.writes = Err(error);
                return;
            }
        };
        with_keyspace!(
            AnyBatch, writes, table,
            (batch, table) => match value {
                Some(value) => batch.insert(table, key, value),
                None => batch.remove(table, key),
            },
            ()
        );
    }

    /// Applies all writes. An empty batch succeeds without a sync.
    pub fn commit(self) -> Result<()> {
        let writes = self.writes?;
        if self.len == 0 {
            return Ok(());
        }
        let durability = self.durability;
        self.database
            .commit(durability, || commit_batch(writes, durability))
    }
}

fn commit_batch(writes: AnyBatch, durability: Durability) -> Result<()> {
    match writes {
        AnyBatch::Memory(batch) => batch.commit(durability),
        #[cfg(feature = "fjall")]
        AnyBatch::Fjall(batch) => batch.commit(durability),
        #[cfg(feature = "sqlite")]
        AnyBatch::Sqlite(batch) => batch.commit(durability),
    }
}

/// Reads one state, collects writes, and commits them only if nothing it read has changed.
#[must_use = "a transaction does nothing until it is committed"]
pub struct WriteTransaction {
    database: Arc<Shared>,
    inner: AnyTransaction,
    writes: usize,
    /// The first write that breaks the contract, reported by the commit.
    invalid: Option<Error>,
    durability: Durability,
}

impl WriteTransaction {
    pub(crate) fn new(database: Arc<Shared>, inner: AnyTransaction) -> Self {
        Self {
            database,
            inner,
            writes: 0,
            invalid: None,
            durability: Durability::Buffer,
        }
    }

    fn inner(&self) -> Result<&AnyTransaction> {
        Ok(&self.inner)
    }

    fn owner(&self) -> u64 {
        self.database.id()
    }

    /// How durable the commit is before it returns; [`Durability::Buffer`] unless set.
    pub fn durability(mut self, durability: Durability) -> Self {
        self.durability = durability;
        self
    }

    #[inline]
    pub fn insert(
        &mut self,
        keyspace: impl AsRef<Keyspace>,
        key: impl Into<ByteView>,
        value: impl Into<ByteView>,
    ) {
        self.write(keyspace.as_ref(), key.into(), Some(value.into()));
    }

    #[inline]
    pub fn remove(&mut self, keyspace: impl AsRef<Keyspace>, key: impl Into<ByteView>) {
        self.write(keyspace.as_ref(), key.into(), None);
    }

    #[inline]
    fn write(&mut self, keyspace: &Keyspace, key: ByteView, value: Option<ByteView>) {
        self.writes += 1;
        if let Err(error) = check_row(&key, value.as_ref()) {
            self.invalid = Some(error);
            return;
        }
        let table = match keyspace.owned_by(self.database.id()) {
            Ok(table) => table,
            Err(error) => {
                self.invalid = Some(error);
                return;
            }
        };
        with_keyspace!(
            AnyTransaction, &mut self.inner, table,
            (transaction, table) => match value {
                Some(value) => transaction.insert(table, key, value),
                None => transaction.remove(table, key),
            },
            ()
        );
    }

    /// Applies all writes, or fails with [`crate::ErrorKind::Conflict`] and changes nothing.
    pub fn commit(self) -> Result<()> {
        if let Some(error) = self.invalid {
            return Err(error);
        }
        if self.writes == 0 {
            return Ok(());
        }
        let (inner, durability) = (self.inner, self.durability);
        self.database.commit(durability, || match inner {
            AnyTransaction::Memory(transaction) => transaction.commit(durability),
            #[cfg(feature = "fjall")]
            AnyTransaction::Fjall(transaction) => transaction.commit(durability),
            #[cfg(feature = "sqlite")]
            AnyTransaction::Sqlite(transaction) => transaction.commit(durability),
        })
    }

    /// Discards all writes, as dropping the transaction does.
    pub fn rollback(self) {}
}

impl_readable!(WriteTransaction, AnyTransaction);

#[inline]
fn check_row(key: &ByteView, value: Option<&ByteView>) -> Result<()> {
    if !(1..=KEY_BYTES).contains(&key.len()) {
        let message = format!("a key has 1 to {KEY_BYTES} bytes");
        return Err(Error::new(ErrorKind::Invalid, message));
    }
    if value.is_some_and(|value| value.len() > VALUE_BYTES) {
        let message = format!("a value has up to {VALUE_BYTES} bytes");
        return Err(Error::new(ErrorKind::Invalid, message));
    }
    Ok(())
}
