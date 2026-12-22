// SPDX-License-Identifier: MIT OR Apache-2.0
//! Names SQLite errors by what a caller can do about them.

use std::error::Error as _;

use rusqlite::{ErrorCode, ffi};

use crate::error::{Error, ErrorKind};

/// Names an error of one of the adapter's own statements. They always fit an intact file, so
/// one that finds no table or another type of value shows damage.
pub(crate) fn named_error(error: rusqlite::Error) -> Error {
    let kind = match error.sqlite_error_code() {
        Some(
            ErrorCode::DatabaseBusy
            | ErrorCode::DatabaseLocked
            | ErrorCode::FileLockingProtocolFailed,
        ) => ErrorKind::Locked,
        Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase | ErrorCode::Unknown) => {
            ErrorKind::Damaged
        }
        Some(ErrorCode::DiskFull) => ErrorKind::OutOfSpace,
        Some(
            ErrorCode::TooBig
            | ErrorCode::ApiMisuse
            | ErrorCode::ParameterOutOfRange
            | ErrorCode::TypeMismatch,
        ) => ErrorKind::Invalid,
        Some(_) => ErrorKind::Io,
        None => match &error {
            rusqlite::Error::InvalidPath(_) | rusqlite::Error::NulError(_) => ErrorKind::Invalid,
            _ => ErrorKind::Damaged,
        },
    };
    Error::new(kind, error)
}

/// Whether a sync of a file failed. The system may report such a loss only once, so a later
/// sync that succeeds proves nothing.
pub(crate) fn is_lost_sync(error: &Error) -> bool {
    let source = error.source().and_then(|cause| cause.downcast_ref());
    let code = source.and_then(rusqlite::Error::sqlite_extended_error_code);
    matches!(
        code,
        Some(ffi::SQLITE_IOERR_FSYNC | ffi::SQLITE_IOERR_DIR_FSYNC)
    )
}
