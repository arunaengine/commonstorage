// SPDX-License-Identifier: MIT OR Apache-2.0
//! A folder for one database under test and short ways to fill and read it.

use std::path::{Path, PathBuf};

use commonstorage::{
    ByteView, Database, DatabaseKind, Keyspace, KeyspaceOptions, OpenOptions, Result, Rows,
};

pub type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

/// Where one test keeps its database, removed when the test ends.
pub struct Place {
    kind: DatabaseKind,
    root: tempfile::TempDir,
}

impl Place {
    pub fn new(kind: DatabaseKind) -> Self {
        let root = tempfile::tempdir().expect("a temporary folder");
        Self { kind, root }
    }

    pub fn folder(&self) -> PathBuf {
        self.root.path().join("database")
    }

    pub fn open(&self) -> Database {
        self.open_with(OpenOptions::new()).expect("database opens")
    }

    pub fn open_with(&self, options: OpenOptions) -> Result<Database> {
        self.open_at(&self.folder(), options)
    }

    pub fn open_at(&self, folder: &Path, options: OpenOptions) -> Result<Database> {
        Database::open(self.kind, folder, options)
    }

    /// Copies the files of an open, idle database, as a crash of its process would leave them.
    pub fn crashed_copy(&self, name: &str) -> PathBuf {
        let copy = self.root.path().join(name);
        copy_folder(&self.folder(), &copy);
        copy
    }
}

pub fn rows(database: &Database, name: &str) -> Keyspace {
    (database.keyspace(name, KeyspaceOptions::default())).expect("keyspace opens")
}

/// All rows of a range. Panics on a read error.
pub fn collect(rows: Rows) -> Pairs {
    rows.map(|row| {
        let (key, value) = row.into_inner().expect("row is readable");
        (key.to_vec(), value.to_vec())
    })
    .collect()
}

pub fn keys(rows: impl Iterator<Item = commonstorage::Row>) -> Vec<Vec<u8>> {
    rows.map(|row| row.key().expect("key is readable").to_vec())
        .collect()
}

pub fn text(value: Option<ByteView>) -> Option<String> {
    value.map(|value| String::from_utf8(value.to_vec()).expect("text value"))
}

/// A fixed sequence of numbers, so every run of a randomized test is the same.
pub struct Numbers(u64);

impl Numbers {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn below(&mut self, limit: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (mixed ^ (mixed >> 31)) % limit
    }
}

pub fn copy_folder(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("copy folder");
    for entry in std::fs::read_dir(from).expect("source folder") {
        let entry = entry.expect("source entry");
        let target = to.join(entry.file_name());
        match entry.file_type().expect("entry type").is_dir() {
            true => copy_folder(&entry.path(), &target),
            false => drop(std::fs::copy(entry.path(), &target).expect("copied file")),
        }
    }
}

/// The files below `folder` that this process has open, as far as the system tells.
pub fn open_files(folder: &Path) -> Vec<String> {
    let open = std::fs::read_dir("/proc/self/fd").into_iter().flatten();
    let open = open.filter_map(|file| std::fs::read_link(file.ok()?.path()).ok());
    let open = open.filter(|file| file.starts_with(folder));
    open.map(|file| file.display().to_string()).collect()
}

/// Every file below `folder` in path order.
pub fn files(folder: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut waiting = vec![folder.to_path_buf()];
    while let Some(folder) = waiting.pop() {
        for entry in std::fs::read_dir(folder).expect("readable folder") {
            let path = entry.expect("folder entry").path();
            match path.is_dir() {
                true => waiting.push(path),
                false => found.push(path),
            }
        }
    }
    found.sort();
    found
}
