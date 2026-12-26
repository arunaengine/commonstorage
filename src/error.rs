// SPDX-License-Identifier: MIT OR Apache-2.0
//! The errors every database reports, named by what a caller can do about them.

use std::sync::Arc;

pub type Result<T, E = Error> = std::result::Result<T, E>;

type Source = Arc<dyn std::error::Error + Send + Sync>;

/// What went wrong. `CONTRACT.md` says which kinds prove that a commit did not happen.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// Another process or connection holds the database.
    Locked,
    /// A key or range the transaction read was written by a later commit.
    Conflict,
    /// Stored bytes failed a check or cannot be read as a database.
    Damaged,
    OutOfSpace,
    /// An earlier commit or sync failed; only a reopen accepts writes again.
    Refused,
    /// The files belong to a format this version cannot open.
    Unsupported,
    /// The folder holds another kind of database than the one asked for.
    Mismatch,
    /// The database or keyspace does not exist, or the keyspace was deleted.
    Missing,
    /// The call breaks the contract, such as a keyspace of another database.
    Invalid,
    /// The database was closed with [`crate::Database::close`].
    Closed,
    Io,
}

/// A database error with its kind and the cause the adapter saw.
#[derive(Clone, Debug)]
pub struct Error(Box<Inner>);

#[derive(Clone, Debug)]
struct Inner {
    kind: ErrorKind,
    /// Whether the failed call certainly changed nothing, although its kind leaves that open.
    unapplied: bool,
    source: Source,
}

impl Error {
    pub fn new(
        kind: ErrorKind,
        source: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Self {
        Self(Box::new(Inner {
            kind,
            unapplied: false,
            source: Arc::from(source.into()),
        }))
    }

    /// The same error of a call that certainly changed nothing.
    #[allow(dead_code)]
    pub(crate) fn unapplied(mut self) -> Self {
        self.0.unapplied = true;
        self
    }

    pub fn kind(&self) -> ErrorKind {
        self.0.kind
    }

    pub fn is_conflict(&self) -> bool {
        self.kind() == ErrorKind::Conflict
    }

    /// Whether a commit that returned this error certainly changed nothing.
    pub fn is_unapplied(&self) -> bool {
        self.0.unapplied
            || matches!(
                self.kind(),
                ErrorKind::Locked
                    | ErrorKind::Conflict
                    | ErrorKind::Refused
                    | ErrorKind::Missing
                    | ErrorKind::Invalid
                    | ErrorKind::Closed
            )
    }

    pub(crate) fn conflict() -> Self {
        Self::new(ErrorKind::Conflict, "a later commit wrote what was read")
    }

    pub(crate) fn refused() -> Self {
        Self::new(ErrorKind::Refused, "an earlier commit or sync failed")
    }

    pub(crate) fn closed() -> Self {
        Self::new(ErrorKind::Closed, "a handle was used after the close")
    }

    pub(crate) fn read_only() -> Self {
        Self::new(
            ErrorKind::Invalid,
            "the database was opened to be read only",
        )
    }

    pub(crate) fn foreign() -> Self {
        Self::new(ErrorKind::Invalid, "the handle is of another database")
    }

    pub(crate) fn deleted(name: &str) -> Self {
        Self::new(ErrorKind::Missing, format!("keyspace {name} was deleted"))
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let label = match self.kind() {
            ErrorKind::Locked => "database is in use",
            ErrorKind::Conflict => "transaction conflict",
            ErrorKind::Damaged => "database is damaged",
            ErrorKind::OutOfSpace => "no space left for the database",
            ErrorKind::Refused => "database refuses writes until it is reopened",
            ErrorKind::Unsupported => "database format is not supported",
            ErrorKind::Mismatch => "folder holds another database",
            ErrorKind::Missing => "database or keyspace is missing",
            ErrorKind::Invalid => "invalid database call",
            ErrorKind::Closed => "database is closed",
            ErrorKind::Io => "database input or output failed",
        };
        write!(f, "{label}: {}", self.0.source)
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.0.source)
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        let kind = match error.kind() {
            std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded => {
                ErrorKind::OutOfSpace
            }
            _ => ErrorKind::Io,
        };
        Self::new(kind, error)
    }
}
