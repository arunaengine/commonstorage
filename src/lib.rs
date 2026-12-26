// SPDX-License-Identifier: MIT OR Apache-2.0
#![doc = include_str!("../README.md")]
#![deny(unsafe_code)]
// The proofs that the values of a database may cross threads exceed the default limit.
#![recursion_limit = "256"]

#[cfg(feature = "tools")]
pub mod backup;
mod buffered;
mod changes;
mod config;
mod database;
mod engine;
mod error;
#[cfg(feature = "tools")]
pub mod export;
#[cfg(feature = "fjall")]
mod fjall;
#[cfg(any(feature = "fjall", feature = "sqlite"))]
mod gate;
mod group;
#[cfg(feature = "tools")]
mod hash;
#[cfg(any(feature = "fjall", feature = "sqlite"))]
mod holder;
mod keyspace;
mod memory;
#[cfg(feature = "tools")]
pub mod migrate;
mod overlay;
mod paged;
mod read;
#[cfg(feature = "sqlite")]
mod sqlite;
#[cfg(feature = "tools")]
pub mod staging;
mod sync;
#[cfg(feature = "tools")]
mod tree;
mod write;
#[cfg(feature = "fjall")]
mod written;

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
