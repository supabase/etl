//! DuckDB errors with credentials removed.
//!
//! DuckDB's Postgres extension writes the full catalog connection string,
//! password included, into the messages of errors such as a lost catalog
//! connection, and DuckDB can echo a failed statement, such as the
//! `CREATE SECRET` that carries the S3 credentials. DuckLake must convert every
//! [`duckdb::Error`] into a [`RedactedDuckDbError`] before it logs the error or
//! attaches it to an [`etl::error::EtlError`].

use std::{borrow::Cow, sync::LazyLock};

use regex::Regex;

/// Replaces a redacted libpq `password` field.
const PASSWORD_FIELD_REPLACEMENT: &str = "password='[redacted]'";
/// Replaces the password in URL userinfo, keeping the scheme and user.
const URL_PASSWORD_REPLACEMENT: &str = "$1:[redacted]@";
/// Replaces a redacted DuckDB secret option value, keeping the option name.
const SECRET_OPTION_REPLACEMENT: &str = "$1 '[redacted]'";

/// Matches one libpq `password` field and its value.
///
/// Values may be single-quoted with backslash escapes (libpq conninfo), or
/// conninfo quoted again inside a SQL string literal, where libpq's `\'` and
/// `\\` become `\\''` and `\\\\` and the quotes around the value double. A
/// value that does not close cleanly redacts the rest of the line, so an
/// unknown escape over-redacts instead of leaking. Unquoted values end at
/// whitespace or punctuation.
static PASSWORD_FIELD_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)\bpassword\s*=\s*(?:''(?:\\\\''|\\\\\\\\|[^'\\])*(?:''|[^\r\n]*)|'(?:[^'\\]|\\.)*(?:'|[^\r\n]*)|[^\s'",);]+)"#,
    )
    .expect("password field redaction regex should compile")
});

/// Matches the password in the userinfo of a URL such as
/// `postgres://user:password@host`.
static URL_PASSWORD_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)\b([a-z][a-z0-9+.-]*://[^\s:/@'"]*):[^\s@/'"]*@"#)
        .expect("url password redaction regex should compile")
});

/// Matches one DuckDB secret option that carries a credential, such as
/// `KEY_ID 'value'` or `SECRET 'value'`, and its SQL string literal.
///
/// Literals may double quotes and backslashes and carry an `E` prefix, as
/// `pg_escape::quote_literal` writes them, or be cut off where DuckDB truncates
/// an echoed statement, which redacts the rest of the line. A secret's name is
/// a double-quoted identifier and stays visible.
static SECRET_OPTION_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)\b(\w*SECRET|KEY_ID|SESSION_TOKEN)(?:\s+|\s*=\s*)E?'(?:(?:[^'\\]|''|\\.)*'|[^\r\n]*)"#,
    )
    .expect("secret option redaction regex should compile")
});

/// Returns `message` with every credential replaced by `[redacted]`.
///
/// Covers libpq conninfo passwords, including conninfo embedded in a SQL string
/// literal, URL userinfo, and DuckDB secret options.
pub fn redact_credentials(message: &str) -> Cow<'_, str> {
    let mut redacted = Cow::Borrowed(message);
    for (regex, replacement) in [
        (&*PASSWORD_FIELD_REGEX, PASSWORD_FIELD_REPLACEMENT),
        (&*URL_PASSWORD_REGEX, URL_PASSWORD_REPLACEMENT),
        (&*SECRET_OPTION_REGEX, SECRET_OPTION_REPLACEMENT),
    ] {
        // Only an owned result changed the message.
        let replaced = match regex.replace_all(&redacted, replacement) {
            Cow::Owned(replaced) => Some(replaced),
            Cow::Borrowed(_) => None,
        };
        if let Some(replaced) = replaced {
            redacted = Cow::Owned(replaced);
        }
    }

    redacted
}

/// A failed DuckDB call whose message has its credentials removed.
///
/// Keeps no source: the wrapped [`duckdb::Error`] would expose the original
/// message to anything that walks the error chain.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct RedactedDuckDbError {
    message: String,
}

impl RedactedDuckDbError {
    /// Returns the redacted message.
    ///
    /// DuckDB starts the message with its exception type, which redaction
    /// leaves in place.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl From<duckdb::Error> for RedactedDuckDbError {
    fn from(error: duckdb::Error) -> Self {
        Self { message: redact_credentials(&error.to_string()).into_owned() }
    }
}

#[cfg(test)]
#[path = "duckdb_error_test.rs"]
mod tests;
