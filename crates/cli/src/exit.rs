//! Exit statuses and how errors are reported.

use std::io::Write;

use pigeonhole::{Error, ErrorCode};

use crate::args::Format;

/// The status `phdb` exits with ([`run`](crate::run)'s result).
///
/// | Status | Meaning |
/// |---|---|
/// | 0 | Success |
/// | 1 | An error not listed below |
/// | 2 | Usage: bad arguments |
/// | 3 | Corruption |
/// | 4 | Locked or busy: another process holds the writer lock, or the database is too busy |
/// | 5 | Not found: the file, a table or a family |
/// | 6 | Unsupported: the file's format version, or a feature this system lacks |
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ExitStatus(u8);

impl ExitStatus {
    /// 0: success.
    pub const SUCCESS: Self = Self(0);
    /// 1: an error not listed below.
    pub const ERROR: Self = Self(1);
    /// 2: bad arguments.
    pub const USAGE: Self = Self(2);
    /// 3: corruption.
    pub const CORRUPTION: Self = Self(3);
    /// 4: locked or busy.
    pub const LOCKED: Self = Self(4);
    /// 5: the file, a table or a family is missing.
    pub const NOT_FOUND: Self = Self(5);
    /// 6: unsupported format version or feature.
    pub const UNSUPPORTED: Self = Self(6);

    /// The numeric status.
    pub fn code(self) -> u8 {
        self.0
    }
}

impl From<ExitStatus> for std::process::ExitCode {
    fn from(s: ExitStatus) -> Self {
        s.0.into()
    }
}

/// A command that failed: what to print and the status to exit with.
#[derive(Debug)]
pub(crate) struct Failure {
    /// The `ErrorCode` name, or a CLI name such as `FileNotFound` when none applies.
    code: String,
    /// The `ErrorCode` number; `None` for a CLI-side failure.
    code_num: Option<u32>,
    message: String,
    status: ExitStatus,
}

impl Failure {
    /// The database file does not exist.
    pub(crate) fn file_not_found(path: &std::path::Path) -> Self {
        Self {
            code: "FileNotFound".into(),
            code_num: None,
            message: format!("{}: no such file", path.display()),
            status: ExitStatus::NOT_FOUND,
        }
    }

    /// A family the table doesn't have (exit 5, `FamilyNotFound`).
    pub(crate) fn family_not_found(table: &str, family: &str) -> Self {
        Self {
            code: "FamilyNotFound".into(),
            code_num: Some(ErrorCode::FamilyNotFound as u32),
            message: format!("table {table} has no family {family}"),
            status: ExitStatus::NOT_FOUND,
        }
    }

    /// Bad usage that clap's checks do not catch (exit 2).
    pub(crate) fn usage(message: &str) -> Self {
        Self {
            code: "Usage".into(),
            code_num: None,
            message: message.into(),
            status: ExitStatus::USAGE,
        }
    }

    /// An input `phdb load` refuses before it opens anything: no `phdb dump` header, an empty
    /// input included (exit 2, #1037).
    pub(crate) fn not_a_dump(message: String) -> Self {
        Self {
            code: "BadInput".into(),
            code_num: None,
            message,
            status: ExitStatus::USAGE,
        }
    }

    /// Bad input: a dump file `phdb load` can't read (exit 1).
    pub(crate) fn input(message: String) -> Self {
        Self {
            code: "BadInput".into(),
            code_num: None,
            message,
            status: ExitStatus::ERROR,
        }
    }

    /// Data the output format can't hold: a cell `dump --format arrow` can't put in an Arrow
    /// batch, such as a timestamp above `i64::MAX` (exit 6, `Unsupported`).
    pub(crate) fn unsupported(message: String) -> Self {
        Self {
            code: "Unsupported".into(),
            code_num: None,
            message,
            status: ExitStatus::UNSUPPORTED,
        }
    }

    /// The Arrow IPC writer failed for a reason other than the data (exit 1, `Export`).
    pub(crate) fn export(message: String) -> Self {
        Self {
            code: "Export".into(),
            code_num: None,
            message,
            status: ExitStatus::ERROR,
        }
    }

    /// A write in a read-only shell (exit 1, the `ReadOnly` error code).
    pub(crate) fn read_only(mode: &str) -> Self {
        Self {
            code: "ReadOnly".into(),
            code_num: Some(ErrorCode::ReadOnly as u32),
            message: format!("read-only ({mode}): writes are refused"),
            status: ExitStatus::ERROR,
        }
    }

    /// A call outside what the caller may do: a namespace beyond its token's, on `phdb
    /// serve`'s `/mcp` (8c-3b).
    pub(crate) fn permission_denied(message: &str) -> Self {
        Self {
            code: "PermissionDenied".into(),
            code_num: None,
            message: message.into(),
            status: ExitStatus::ERROR,
        }
    }

    /// The same failure, naming the script or `-c` line it came from.
    pub(crate) fn at_line(mut self, line: usize) -> Self {
        self.message = format!("line {line}: {}", self.message);
        self
    }

    /// A wait given up at its limit (`phdb cluster move --timeout`, exit 1).
    #[cfg(feature = "serve")]
    pub(crate) fn timed_out(message: String) -> Self {
        Self {
            code: "TimedOut".into(),
            code_num: None,
            message,
            status: ExitStatus::ERROR,
        }
    }

    /// The same failure, naming the part of a request it came from (`ops[3]: …`).
    /// The failure's code: an `ErrorCode` name, or a CLI name.
    pub(crate) fn code(&self) -> &str {
        &self.code
    }

    pub(crate) fn within(mut self, what: &str) -> Self {
        self.message = format!("{what}: {}", self.message);
        self
    }

    /// The same failure with a hint at what to do about it.
    pub(crate) fn hint(mut self, hint: &str) -> Self {
        self.message = format!("{} ({hint})", self.message);
        self
    }

    /// An I/O error outside the database (writing the output).
    pub(crate) fn io(what: &str, e: &std::io::Error) -> Self {
        Self {
            code: "Io".into(),
            code_num: Some(ErrorCode::Io as u32),
            message: format!("{what}: {e}"),
            status: ExitStatus::ERROR,
        }
    }

    /// An error of a crate over the public API (`pigeonhole-memory`) by its code, with
    /// phdb's message.
    pub(crate) fn coded(code: ErrorCode, message: String) -> Self {
        Self {
            code: format!("{code:?}"),
            code_num: Some(code as u32),
            message,
            status: status_of(code),
        }
    }

    /// A database error with phdb's own message, keeping the error's code and status.
    pub(crate) fn db_with(message: String, e: &Error) -> Self {
        Self {
            message,
            ..Self::db("", e)
        }
    }

    /// A database error, with `context` (what phdb was doing) before its message.
    pub(crate) fn db(context: &str, e: &Error) -> Self {
        let code = e.code();
        Self {
            code: format!("{code:?}"),
            code_num: Some(code as u32),
            message: format!("{context}: {}", e.message()),
            status: status_of(code),
        }
    }

    /// A failure with a server's code (`phdb serve`'s `/mcp`: a refusal from the service
    /// layer, as its tools' result).
    #[cfg(feature = "serve")]
    pub(crate) fn served(code: &str, code_num: u32, message: &str) -> Self {
        Self {
            code: code.into(),
            code_num: Some(code_num),
            message: message.into(),
            status: ExitStatus::ERROR,
        }
    }

    /// A cluster map refused by its compare-and-set (`Conflict`, #2399): the map changed
    /// since the one this change was built on. Exit 2, as the map's other refusals.
    #[cfg(feature = "serve")]
    pub(crate) fn conflict(message: &str) -> Self {
        Self {
            code: "Conflict".into(),
            code_num: Some(ErrorCode::Conflict as u32),
            message: message.into(),
            status: ExitStatus::USAGE,
        }
    }

    /// `phdb cluster promote`'s first map lost a race with another change of the map
    /// (#2399): nothing of the promote took effect, and it may run again from the new map.
    #[cfg(feature = "serve")]
    pub(crate) fn map_changed(message: &str) -> Self {
        Self {
            code: "MapChanged".into(),
            code_num: None,
            message: message.into(),
            status: ExitStatus::USAGE,
        }
    }

    /// The message alone.
    #[cfg_attr(not(feature = "serve"), allow(dead_code))]
    pub(crate) fn message(&self) -> &str {
        &self.message
    }

    pub(crate) fn status(&self) -> ExitStatus {
        self.status
    }

    /// The failure as `{"code", "code_num", "message"}`.
    pub(crate) fn json(&self) -> serde_json::Value {
        serde_json::json!({"code": self.code, "code_num": self.code_num, "message": self.message})
    }

    /// Writes the failure to `out`: one line for people, or with `--format json`/`jsonl` a
    /// JSON object `{"phdb":1,"error":{"code","code_num","message"}}`.
    pub(crate) fn render(&self, format: Format, out: &mut dyn Write) {
        let _ = match format {
            Format::Json | Format::Jsonl => writeln!(
                out,
                "{}",
                serde_json::json!({"phdb": 1, "error": self.json()})
            ),
            Format::Table | Format::Csv | Format::Arrow => {
                writeln!(out, "phdb: error: {}", self.message)
            }
        };
    }
}

/// The exit status for a database error.
fn status_of(code: ErrorCode) -> ExitStatus {
    match code {
        ErrorCode::Corruption => ExitStatus::CORRUPTION,
        ErrorCode::WriterLocked
        | ErrorCode::Busy
        | ErrorCode::NoReaderSlot
        | ErrorCode::NoWriter => ExitStatus::LOCKED,
        ErrorCode::TableNotFound | ErrorCode::FamilyNotFound => ExitStatus::NOT_FOUND,
        ErrorCode::UnsupportedFormat
        | ErrorCode::UnsupportedFeature
        | ErrorCode::ShmVersionMismatch
        | ErrorCode::Unsupported => ExitStatus::UNSUPPORTED,
        _ => ExitStatus::ERROR,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statuses_follow_the_documented_table() {
        assert_eq!(status_of(ErrorCode::Corruption).code(), 3);
        assert_eq!(status_of(ErrorCode::WriterLocked).code(), 4);
        assert_eq!(status_of(ErrorCode::Busy).code(), 4);
        assert_eq!(status_of(ErrorCode::NoReaderSlot).code(), 4);
        assert_eq!(status_of(ErrorCode::NoWriter).code(), 4);
        assert_eq!(status_of(ErrorCode::UnsupportedFeature).code(), 6);
        assert_eq!(status_of(ErrorCode::TableNotFound).code(), 5);
        assert_eq!(status_of(ErrorCode::FamilyNotFound).code(), 5);
        assert_eq!(status_of(ErrorCode::UnsupportedFormat).code(), 6);
        assert_eq!(status_of(ErrorCode::ShmVersionMismatch).code(), 6);
        assert_eq!(status_of(ErrorCode::Unsupported).code(), 6);
        assert_eq!(status_of(ErrorCode::Io).code(), 1);
        assert_eq!(status_of(ErrorCode::Conflict).code(), 1);
    }
}
