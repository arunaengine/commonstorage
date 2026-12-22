// SPDX-License-Identifier: MIT OR Apache-2.0
//! Where the files and folders of a backup go, and which paths a backup may name.

use std::fs::File;
use std::io::{ErrorKind, Write};
use std::path::Path;

use crate::backup::BackupError;

/// Takes the value of one entry of a file tree.
pub(crate) enum TreeValue {
    File(File),
    /// A folder, whose value is empty.
    Folder,
}

impl TreeValue {
    /// Makes the file or folder that `key` names below `root`. It replaces no file.
    pub(crate) fn create(
        root: &Path,
        key: &[u8],
        accept: &impl Fn(&str) -> bool,
    ) -> Result<Self, BackupError> {
        let key = std::str::from_utf8(key)
            .map_err(|_| BackupError::InvalidStructure("a file path is no UTF-8"))?;
        let relative = key.strip_suffix('/').unwrap_or(key);
        if !stays_inside(relative, cfg!(windows)) {
            return Err(BackupError::InvalidStructure("unsafe file path"));
        }
        if !accept(key) {
            return Err(BackupError::InvalidStructure("unexpected file"));
        }
        let path = root.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if key.ends_with('/') {
            // It comes before its files, so one that exists has another name here, as `a` and `A`
            // on a file system that takes them for one.
            std::fs::create_dir(path)?;
            return Ok(Self::Folder);
        }
        Ok(Self::File(File::create_new(path)?))
    }
}

impl Write for TreeValue {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::File(file) => file.write(bytes),
            Self::Folder if bytes.is_empty() => Ok(0),
            Self::Folder => {
                let message = "a folder in the backup has a value";
                Err(std::io::Error::new(ErrorKind::InvalidData, message))
            }
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::File(file) => file.flush(),
            Self::Folder => Ok(()),
        }
    }
}

/// Whether a relative path with `/` between its parts names something below its root. On
/// Windows `\` also parts names, and `:` ends the name of a drive or starts that of a stream.
fn stays_inside(relative: &str, windows: bool) -> bool {
    relative
        .split('/')
        .all(|part| !matches!(part, "" | "." | "..") && !(windows && part.contains(['\\', ':'])))
}

#[cfg(test)]
mod tests {
    use super::stays_inside;
    use crate::backup::{BackupError, BackupReader, BackupRecord, BackupWriter};

    /// A backup with the keyspaces `files`, which holds `entries`, and an empty one.
    fn backup(entries: &[(&str, &str)]) -> Vec<u8> {
        let mut writer = BackupWriter::new(Vec::new(), 1).unwrap();
        writer.begin_keyspace("files").unwrap();
        for (key, value) in entries {
            writer.entry(key.as_bytes(), value.as_bytes()).unwrap();
        }
        writer.end_keyspace().unwrap();
        writer.begin_keyspace("after").unwrap();
        writer.end_keyspace().unwrap();
        writer.finish().unwrap().0
    }

    fn files_reader(bytes: &[u8]) -> BackupReader<&[u8]> {
        let mut reader = BackupReader::new(bytes).unwrap();
        let first = reader.next_record().unwrap();
        assert_eq!(first, Some(BackupRecord::Keyspace("files".to_string())));
        reader
    }

    #[test]
    fn unsafe_paths_named() {
        for inside in ["file", "a/b.git/HEAD", ".env", "a/...", "a b/ö", "..a/b.."] {
            assert!(stays_inside(inside, false) && stays_inside(inside, true));
        }
        for outside in [
            "",
            "/",
            "/etc/passwd",
            "..",
            "a/../../b",
            "a/..",
            ".",
            "a//b",
            "a/./b",
        ] {
            assert!(!stays_inside(outside, false), "{outside}");
            assert!(!stays_inside(outside, true), "{outside}");
        }
        for name in [
            "C:",
            "C:file",
            "C:/file",
            "a/D:b",
            "file:stream",
            "\\\\server\\share",
            "..\\up",
            "a\\b",
        ] {
            assert!(!stays_inside(name, true), "{name}");
            assert!(
                stays_inside(name, false),
                "{name} is an ordinary name elsewhere"
            );
        }
    }

    /// What the writer took from a folder comes back, and the reader goes on behind it.
    #[test]
    fn tree_comes_back() {
        let root = tempfile::tempdir().unwrap();
        let from = root.path().join("from");
        std::fs::create_dir_all(from.join("one.git/refs/heads")).unwrap();
        std::fs::create_dir_all(from.join("one.git/empty")).unwrap();
        std::fs::write(from.join("one.git/refs/heads/main"), "abc\n").unwrap();
        std::fs::write(from.join("large"), vec![7_u8; 300_000]).unwrap();
        std::fs::write(from.join("nothing"), "").unwrap();
        let mut writer = BackupWriter::new(Vec::new(), 1).unwrap();
        writer.begin_keyspace("files").unwrap();
        writer.tree(&from, |_| false, |_| ()).unwrap();
        writer.end_keyspace().unwrap();
        writer.begin_keyspace("after").unwrap();
        writer.end_keyspace().unwrap();
        let bytes = writer.finish().unwrap().0;

        let to = root.path().join("to");
        let mut reader = files_reader(&bytes);
        reader.tree(&to, |_| true).unwrap();
        let after = reader.next_record().unwrap();
        assert_eq!(after, Some(BackupRecord::Keyspace("after".to_string())));
        assert_eq!(
            reader.next_record().unwrap(),
            Some(BackupRecord::EndKeyspace)
        );
        assert_eq!(reader.next_record().unwrap(), None);
        assert!(to.join("one.git/empty").is_dir());
        for file in ["one.git/refs/heads/main", "large", "nothing"] {
            let restored = std::fs::read(to.join(file)).unwrap();
            assert!(
                restored == std::fs::read(from.join(file)).unwrap(),
                "{file}"
            );
        }
        // Nothing is replaced, so a second run over the same folder fails.
        let again = files_reader(&bytes).tree(&to, |_| true).unwrap_err();
        assert!(matches!(again, BackupError::Io(error)
            if error.kind() == std::io::ErrorKind::AlreadyExists));
    }

    #[test]
    fn bad_trees_refused() {
        let root = tempfile::tempdir().unwrap();
        let outside = root.path().join("outside");
        let absolute = outside.to_str().unwrap();
        for path in ["../outside", "a/../../outside", absolute, "", "/"] {
            let bytes = backup(&[(path, "")]);
            let refused = files_reader(&bytes).tree(&root.path().join("to"), |_| true);
            let refused = refused.unwrap_err();
            assert!(
                matches!(refused, BackupError::InvalidStructure(_)),
                "{path}"
            );
        }
        assert!(!outside.exists());

        let folder = backup(&[("folder/", "value")]);
        let refused = files_reader(&folder).tree(&root.path().join("folder"), |_| true);
        assert!(matches!(refused, Err(BackupError::Io(_))));
        let twice = backup(&[("file", "first"), ("file", "second")]);
        let to = root.path().join("twice");
        assert!(files_reader(&twice).tree(&to, |_| true).is_err());
        assert_eq!(std::fs::read(to.join("file")).unwrap(), b"first");

        let unknown = backup(&[("known", ""), ("other", "")]);
        let to = root.path().join("unknown");
        let refused = files_reader(&unknown).tree(&to, |name| name == "known");
        assert!(matches!(refused, Err(BackupError::InvalidStructure(_))));
        assert!(!to.join("other").exists());
        let cut = &unknown[..60];
        assert!(
            files_reader(cut)
                .tree(&root.path().join("cut"), |_| true)
                .is_err()
        );

        // Two names that a file system takes for one meet like the same name twice.
        let merged = backup(&[("folder/", ""), ("folder/", "")]);
        let refused = files_reader(&merged).tree(&root.path().join("merged"), |_| true);
        assert!(matches!(refused, Err(BackupError::Io(_))));
        // A link in a used folder could lead out of it.
        let used = root.path().join("used");
        std::fs::create_dir_all(used.join("folder")).unwrap();
        let entry = backup(&[("folder/file", "")]);
        let refused = files_reader(&entry).tree(&used, |_| true);
        assert!(matches!(refused, Err(BackupError::Io(_))));
        assert!(!used.join("folder/file").exists());

        // Without an open keyspace there are no files to restore.
        let mut reader = BackupReader::new(&unknown[..]).unwrap();
        let refused = reader.tree(&root.path().join("closed"), |_| true);
        assert!(matches!(refused, Err(BackupError::InvalidStructure(_))));
    }
}
