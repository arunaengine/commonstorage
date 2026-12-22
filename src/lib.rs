// SPDX-License-Identifier: MIT OR Apache-2.0
#![doc = include_str!("../README.md")]
#![deny(unsafe_code)]

mod buffered;
mod config;
mod database;
mod engine;
mod error;
#[cfg(feature = "fjall")]
mod fjall;
mod keyspace;
mod memory;
mod paged;
mod read;
#[cfg(feature = "sqlite")]
mod sqlite;
mod sync;
mod write;

pub use byteview::ByteView;
pub use config::{
    AccessPattern, Compression, DatabaseKind, Durability, KeyspaceOptions, LevelShape, OpenOptions,
    Strengths,
};
pub use database::Database;
#[cfg(feature = "test-hooks")]
pub use database::Failure;
pub use error::{Error, ErrorKind, Result};
pub use keyspace::Keyspace;
pub use read::{Readable, Row, Rows, Snapshot, prefix_end};
pub use write::{WriteBatch, WriteTransaction};
