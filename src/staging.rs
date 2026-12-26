// SPDX-License-Identifier: MIT OR Apache-2.0
//! Builds folders and files beside their place and moves them there once they are complete.

use std::path::{Path, PathBuf};

use crate::config::DatabaseKind;
use crate::error::{Error, ErrorKind, Result};

/// Start of the names this crate gives to unfinished folders. `CONTRACT.md` tells users to look
/// for it.
pub(crate) const UNFINISHED: &str = ".unfinished-";

/// A new folder that gets its name only when it is complete.
///
/// It is built beside its target under a name of its own. On Unix only its owner may enter it, on
/// Windows it has the rights of the folder around it. It is removed when it drops, so an error leaves nothing behind. After a crash or kill it stays,
/// and its prefix tells what it is. [`Self::publish`] gives it the name of the target.
///
/// Close all files in it before it drops or is published, since Windows neither moves nor
/// removes a folder with open files.
pub struct Staging {
    folder: tempfile::TempDir,
    target: PathBuf,
}

impl Staging {
    /// Makes an empty folder beside `target`, whose name starts with `prefix`. The target must
    /// not exist, but the folder that holds it must.
    pub fn begin(target: impl AsRef<Path>, prefix: &str) -> Result<Self> {
        // The program may change its folder before the target gets its name.
        let target = std::path::absolute(target)?;
        if target.symlink_metadata().is_ok() {
            return Err(name_taken(&target));
        }
        let mut builder = tempfile::Builder::new();
        builder.prefix(prefix);
        #[cfg(unix)]
        builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
        Ok(Self {
            folder: builder.tempdir_in(parent_folder(&target))?,
            target,
        })
    }

    /// Begins a folder for one database of `kind`.
    pub(crate) fn for_database(target: &Path, kind: DatabaseKind) -> Result<Self> {
        match DatabaseKind::DURABLE.contains(&kind) {
            true => Self::begin(target, UNFINISHED),
            false => {
                let message = format!("a {kind} database has no folder");
                Err(Error::new(ErrorKind::Invalid, message))
            }
        }
    }

    /// The folder to fill.
    pub fn folder(&self) -> &Path {
        self.folder.path()
    }

    /// Makes the names of everything in the folder durable, moves it to the target without
    /// replacing anything, and syncs the folder that holds the target. The caller has synced
    /// the files. If only the last sync fails, the complete folder stays at the target.
    ///
    /// Linux and macOS refuse a target that appeared meanwhile by themselves. Where the system
    /// or file system cannot, such as on NFS, a look right before the move does, and an empty
    /// folder that appears between the two is the only thing that can be replaced.
    pub fn publish(self) -> Result<()> {
        sync_tree(self.folder.path())?;
        rename_new(self.folder.path(), &self.target)
            .map_err(|error| named_error(error, &self.target))?;
        let _published = self.folder.keep();
        sync_folder(parent_folder(&self.target))?;
        Ok(())
    }

    /// Moves only the file `name` of the folder to the target, without replacing anything and
    /// readable for its owner only. The rest of the folder is removed.
    pub(crate) fn publish_file(self, name: &str) -> Result<()> {
        let file = self.folder.path().join(name);
        #[cfg(unix)]
        std::fs::set_permissions(&file, std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
        std::fs::File::options()
            .write(true)
            .open(&file)?
            .sync_all()?;
        let moved = tempfile::TempPath::try_from_path(file)?.persist_noclobber(&self.target);
        moved.map_err(|failed| named_error(failed.error, &self.target))?;
        sync_folder(parent_folder(&self.target))?;
        Ok(())
    }
}

pub(crate) fn name_taken(target: &Path) -> Error {
    let message = format!("{} exists already", target.display());
    Error::new(ErrorKind::Invalid, message)
}

fn named_error(error: std::io::Error, target: &Path) -> Error {
    match error.kind() {
        std::io::ErrorKind::AlreadyExists => name_taken(target),
        _ => error.into(),
    }
}

/// Renames a folder. The system call alone would replace an empty one.
fn rename_new(from: &Path, to: &Path) -> std::io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
    {
        use rustix::fs::{CWD, RenameFlags, renameat_with};
        use rustix::io::Errno;
        match renameat_with(CWD, from, CWD, to, RenameFlags::NOREPLACE) {
            // The file system cannot refuse by itself.
            Err(Errno::INVAL | Errno::NOSYS | Errno::NOTSUP) => {}
            renamed => return renamed.map_err(Into::into),
        }
    }
    match to.symlink_metadata() {
        Ok(_) => Err(std::io::ErrorKind::AlreadyExists.into()),
        Err(_) => std::fs::rename(from, to),
    }
}

/// The folder that holds `path`, the working folder for a bare name.
fn parent_folder(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

/// Makes the names of all files below `root` durable.
fn sync_tree(root: &Path) -> std::io::Result<()> {
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            sync_tree(&entry.path())?;
        }
    }
    sync_folder(root)
}

/// Windows cannot open a folder to sync it, and needs no sync.
fn sync_folder(folder: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    std::fs::File::open(folder)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = folder;
    Ok(())
}
