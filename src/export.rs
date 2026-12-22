// SPDX-License-Identifier: MIT OR Apache-2.0
//! Writes a database to one file for other programs: an SQLite file or lines of JSON.

use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

use byteview::ByteView;

use crate::database::Database;
use crate::error::Result;
use crate::migrate::{KeyspaceRows, RowSink, read_rows};
#[cfg(feature = "sqlite")]
use crate::staging::name_taken;
use crate::staging::{Staging, UNFINISHED};

/// Name of the lines while they are written.
const LINES_FILE: &str = "lines";

/// Writes one snapshot of `database` as a single SQLite file to the new path `file`. It may be
/// in use and keep serving writes. `keyspaces` limits the export to those names.
///
/// The file has the tables of the SQLite adapter: one per keyspace with `key`, `value` and
/// `checksum`, and the table `keyspaces` with the name that belongs to each. A folder that holds
/// it as `database.sqlite` is a database again. Every row was read back and compared before the
/// file appears.
#[cfg(feature = "sqlite")]
pub fn export_sqlite(
    database: &Database,
    file: impl AsRef<Path>,
    keyspaces: Option<&[&str]>,
) -> Result<Vec<KeyspaceRows>> {
    use crate::config::{DatabaseKind, SQLITE_FILE};

    let file = file.as_ref();
    // SQLite would take a log that lies beside the new file for its own.
    for ending in ["-wal", "-journal"] {
        let mut beside = file.as_os_str().to_owned();
        beside.push(ending);
        if Path::new(&beside).symlink_metadata().is_ok() {
            return Err(name_taken(Path::new(&beside)));
        }
    }
    let staging = Staging::begin(file, UNFINISHED)?;
    let folder = staging.folder();
    let kind = DatabaseKind::Sqlite;
    let copied = crate::migrate::copy_named(database, keyspaces, folder, kind, |_| Ok(()))?;
    close_log(&folder.join(SQLITE_FILE))?;
    staging.publish_file(SQLITE_FILE)?;
    Ok(copied)
}

/// Lets a closed SQLite file do without a write log. With one, a program could not open it on a
/// medium or in a folder that it may only read. The adapter turns the log on again.
#[cfg(feature = "sqlite")]
fn close_log(file: &Path) -> Result<()> {
    use crate::error::{Error, ErrorKind};

    let failed = |error: rusqlite::Error| Error::new(ErrorKind::Io, error);
    let connection = rusqlite::Connection::open(file).map_err(failed)?;
    // Runs to the end of the statement, since the change is written only after its one row.
    let mode: String = connection
        .query_one("PRAGMA journal_mode=delete", [], |row| row.get(0))
        .map_err(failed)?;
    connection.close().map_err(|(_, error)| failed(error))?;
    match mode.as_str() {
        "delete" => Ok(()),
        _ => {
            let message = format!("the exported file kept the journal mode {mode}");
            Err(Error::new(ErrorKind::Io, message))
        }
    }
}

/// Writes the lines of [`write_lines`] to the new file `file`, which appears once they are
/// complete and on disk. They are not read back.
pub fn export_lines(
    database: &Database,
    file: impl AsRef<Path>,
    keyspaces: Option<&[&str]>,
) -> Result<Vec<KeyspaceRows>> {
    let staging = Staging::begin(file, UNFINISHED)?;
    let lines = File::create_new(staging.folder().join(LINES_FILE))?;
    let written = write_lines(database, &lines, keyspaces)?;
    // Through the handle that wrote, which alone may learn of a failed write.
    lines.sync_all()?;
    drop(lines);
    staging.publish_file(LINES_FILE)?;
    Ok(written)
}

/// Writes one snapshot of `database` to `out` as JSON Lines, row by row. It may be in use and
/// keep serving writes. `keyspaces` limits the export to those names.
///
/// Each keyspace begins with `{"keyspace":"name"}`. A row is an object with `keyspace`, `key`
/// and `value`, the last two as lowercase hex. `key_text` and `value_text` follow them when the
/// bytes are UTF-8 without control characters.
pub fn write_lines(
    database: &Database,
    out: impl Write,
    keyspaces: Option<&[&str]>,
) -> Result<Vec<KeyspaceRows>> {
    let mut lines = Lines {
        out: BufWriter::new(out),
        start: Vec::new(),
    };
    let written = read_rows(database, &database.snapshot(), keyspaces, &mut lines)?;
    lines.out.flush()?;
    Ok(written)
}

struct Lines<W: Write> {
    out: W,
    /// The start of every line of the present keyspace.
    start: Vec<u8>,
}

impl<W: Write> RowSink for Lines<W> {
    fn begin(&mut self, name: &str) -> Result<()> {
        self.start.clear();
        self.start.extend_from_slice(b"{\"keyspace\":");
        write_text(&mut self.start, name)?;
        self.out.write_all(&self.start)?;
        self.out.write_all(b"}\n")?;
        Ok(())
    }

    fn row(&mut self, key: ByteView, value: ByteView) -> Result<()> {
        self.out.write_all(&self.start)?;
        let names = [",\"key\":\"", ",\"value\":\""];
        let text_names = [",\"key_text\":", ",\"value_text\":"];
        for (at, bytes) in [&key, &value].into_iter().enumerate() {
            self.out.write_all(names[at].as_bytes())?;
            write_hex(&mut self.out, bytes)?;
            self.out.write_all(b"\"")?;
            let text = std::str::from_utf8(bytes).ok();
            if let Some(text) = text.filter(|text| !text.contains(char::is_control)) {
                self.out.write_all(text_names[at].as_bytes())?;
                write_text(&mut self.out, text)?;
            }
        }
        self.out.write_all(b"}\n")?;
        Ok(())
    }
}

fn write_hex(out: &mut impl Write, bytes: &[u8]) -> std::io::Result<()> {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    // Many small writes would take longer than the digits.
    let mut digits = [0; 128];
    for part in bytes.chunks(digits.len() / 2) {
        let (pairs, _) = digits.as_chunks_mut();
        for (byte, pair) in part.iter().zip(pairs) {
            *pair = [byte >> 4, byte & 15].map(|digit| DIGITS[usize::from(digit)]);
        }
        out.write_all(&digits[..part.len() * 2])?;
    }
    Ok(())
}

/// Writes a JSON string. Only quotes, backslashes and the control characters below the space
/// need another form there.
fn write_text(out: &mut impl Write, text: &str) -> std::io::Result<()> {
    out.write_all(b"\"")?;
    let mut rest = text;
    while let Some(at) = rest.find(|letter: char| letter < ' ' || letter == '"' || letter == '\\') {
        out.write_all(&rest.as_bytes()[..at])?;
        write!(out, "\\u{:04x}", rest.as_bytes()[at])?;
        rest = &rest[at + 1..];
    }
    out.write_all(rest.as_bytes())?;
    out.write_all(b"\"")
}

#[cfg(test)]
mod tests {
    use super::{write_lines, write_text};
    use crate::{Database, ErrorKind, Keyspace, KeyspaceOptions};

    fn rows(database: &Database, name: &str) -> Keyspace {
        (database.keyspace(name, KeyspaceOptions::default())).unwrap()
    }

    fn lines(database: &Database, keyspaces: Option<&[&str]>) -> String {
        let mut out = Vec::new();
        write_lines(database, &mut out, keyspaces).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn text_is_escaped() {
        for (text, expected) in [
            ("", r#""""#),
            ("plain ä \u{1f980}", "\"plain ä \u{1f980}\""),
            ("a\"b\\", r#""a\u0022b\u005c""#),
            ("\0\n\u{1f} \u{7f}", "\"\\u0000\\u000a\\u001f \u{7f}\""),
        ] {
            let mut out = Vec::new();
            write_text(&mut out, text).unwrap();
            assert_eq!(String::from_utf8(out).unwrap(), expected);
        }
    }

    #[test]
    fn lines_name_rows() {
        let database = Database::memory();
        rows(&database, "empty");
        let odd = rows(&database, "odd \"name\"");
        odd.insert("k1", "a \"text\"").unwrap();
        odd.insert([0xff_u8, 0x0a], "").unwrap();
        odd.insert("k2", "two\nlines").unwrap();
        let expected = [
            r#"{"keyspace":"empty"}"#,
            r#"{"keyspace":"odd \u0022name\u0022"}"#,
            r#"{"keyspace":"odd \u0022name\u0022","key":"6b31","key_text":"k1","value":"6120227465787422","value_text":"a \u0022text\u0022"}"#,
            r#"{"keyspace":"odd \u0022name\u0022","key":"6b32","key_text":"k2","value":"74776f0a6c696e6573"}"#,
            r#"{"keyspace":"odd \u0022name\u0022","key":"ff0a","value":"","value_text":""}"#,
        ];
        assert_eq!(lines(&database, None).lines().collect::<Vec<_>>(), expected);
    }

    #[test]
    fn unknown_name_refused() {
        let database = Database::memory();
        rows(&database, "left").insert("key", "1").unwrap();
        rows(&database, "right").insert("key", "2").unwrap();
        let chosen = lines(&database, Some(&["right", "right"]));
        assert_eq!(chosen.lines().count(), 2);
        assert!(!chosen.contains("left"));
        let unknown = write_lines(&database, Vec::new(), Some(&["left", "wrong"]));
        let unknown = unknown.unwrap_err();
        assert_eq!(unknown.kind(), ErrorKind::Missing);
        assert!(unknown.to_string().contains("wrong"), "{unknown}");
    }
}
