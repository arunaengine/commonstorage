// SPDX-License-Identifier: MIT OR Apache-2.0
//! A program that changes its working folder while a tool runs. This is one test in a process of
//! its own, since all threads share that folder.

use std::env::set_current_dir;

use commonstorage::migrate::copy_database;
use commonstorage::{Database, DatabaseKind, KeyspaceOptions, OpenOptions};

#[test]
fn relative_targets_stay() {
    let place = tempfile::tempdir().unwrap();
    let [first, second] = ["first", "second"].map(|name| place.path().join(name));
    for folder in [&first, &second] {
        std::fs::create_dir(folder).unwrap();
    }
    let source = Database::memory();
    let table = |database: &Database| database.keyspace("rows", KeyspaceOptions::default());
    table(&source).unwrap().insert("key", "copied").unwrap();
    for kind in DatabaseKind::DURABLE {
        let name = kind.to_string();
        let value = |folder: &std::path::Path| {
            let database = Database::open_existing(folder.join(&name), OpenOptions::new()).unwrap();
            table(&database).unwrap().get("key").unwrap()
        };
        let other = Database::open(*kind, second.join(&name), OpenOptions::new()).unwrap();
        table(&other).unwrap().insert("key", "other").unwrap();
        drop(other);
        set_current_dir(&first).unwrap();
        let moved = |_: &Database| Ok(set_current_dir(&second)?);
        copy_database(&source, &name, *kind, moved).unwrap();
        assert_eq!(value(&second).as_deref(), Some(&b"other"[..]), "{kind}");
        assert_eq!(value(&first).as_deref(), Some(&b"copied"[..]), "{kind}");
    }
    // The folder could not be removed on Windows while it is the working folder.
    set_current_dir(std::env::temp_dir()).unwrap();
}
