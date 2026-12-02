use etl::{
    error::{ErrorKind, EtlResult},
    etl_error,
};

use crate::bigquery::client::{BigQueryDatasetId, BigQueryProjectId, BigQueryTableId};

/// Escapes a BigQuery identifier using GoogleSQL quoted-identifier escape
/// sequences.
///
/// BigQuery quoted identifiers are enclosed in backticks and use the same
/// escape sequences as string literals. Empty quoted identifiers are invalid,
/// and control characters are rejected to avoid relying on less-readable
/// numeric escapes.
fn escape_identifier(identifier: &str, context: &str) -> EtlResult<String> {
    if identifier.is_empty() {
        return Err(etl_error!(
            ErrorKind::DestinationTableNameInvalid,
            "Invalid BigQuery identifier",
            format!("{context} cannot be empty")
        ));
    }

    if identifier.chars().any(char::is_control) {
        return Err(etl_error!(
            ErrorKind::DestinationTableNameInvalid,
            "Invalid BigQuery identifier",
            format!("{context} contains control characters")
        ));
    }

    let mut escaped = String::with_capacity(identifier.len());

    for ch in identifier.chars() {
        match ch {
            '`' => escaped.push_str("\\`"),
            '\\' => escaped.push_str("\\\\"),
            _ => escaped.push(ch),
        }
    }

    Ok(escaped)
}

/// Quotes one BigQuery SQL identifier with backticks.
pub(super) fn quote_identifier(identifier: &str, context: &str) -> EtlResult<String> {
    Ok(format!("`{}`", escape_identifier(identifier, context)?))
}

/// Quotes a GoogleSQL string literal.
///
/// Takes the decoded string value, not a literal from another SQL dialect.
/// PostgreSQL literals must be decoded first because PostgreSQL doubles single
/// quotes and treats a backslash as an ordinary character, while GoogleSQL
/// rejects doubled quotes, treats a backslash as an escape, and does not allow
/// raw newlines inside single-quoted literals.
/// Supplementary Unicode characters use eight-digit escapes because BigQuery's
/// default-expression validation corrupts their literal UTF-8 into surrogate
/// encodings, even though the same literals work in SELECT expressions.
pub(super) fn quote_string_literal(value: &str) -> String {
    let mut quoted = String::with_capacity(value.len() + 2);
    quoted.push('\'');

    for ch in value.chars() {
        match ch {
            '\\' => quoted.push_str("\\\\"),
            '\'' => quoted.push_str("\\'"),
            '\n' => quoted.push_str("\\n"),
            '\r' => quoted.push_str("\\r"),
            '\t' => quoted.push_str("\\t"),
            ch if ch.is_control() => quoted.push_str(&format!("\\u{:04x}", u32::from(ch))),
            ch if u32::from(ch) > 0xffff => {
                quoted.push_str(&format!("\\U{:08x}", u32::from(ch)));
            }
            _ => quoted.push(ch),
        }
    }

    quoted.push('\'');
    quoted
}

/// Quotes a fully qualified BigQuery table path as one GoogleSQL path
/// expression.
///
/// BigQuery treats backtick-quoted table paths as dotted path expressions, so
/// the project, dataset, and table parts are escaped separately and then joined
/// inside one quoted path.
pub(super) fn quote_table_path(
    project_id: &BigQueryProjectId,
    dataset_id: &BigQueryDatasetId,
    table_id: &BigQueryTableId,
) -> EtlResult<String> {
    let project_id = escape_identifier(project_id, "BigQuery project id")?;
    let dataset_id = escape_identifier(dataset_id, "BigQuery dataset id")?;
    let table_id = escape_identifier(table_id, "BigQuery table id")?;

    Ok(format!("`{project_id}.{dataset_id}.{table_id}`"))
}

/// Quotes the BigQuery `INFORMATION_SCHEMA.TABLES` path for a dataset.
///
/// The fixed `INFORMATION_SCHEMA.TABLES` suffix is intentionally not escaped as
/// user input.
pub(super) fn quote_information_schema_tables_path(
    project_id: &BigQueryProjectId,
    dataset_id: &BigQueryDatasetId,
) -> EtlResult<String> {
    let project_id = escape_identifier(project_id, "BigQuery project id")?;
    let dataset_id = escape_identifier(dataset_id, "BigQuery dataset id")?;

    Ok(format!("`{project_id}.{dataset_id}.INFORMATION_SCHEMA.TABLES`"))
}

#[cfg(test)]
#[path = "sql_test.rs"]
mod tests;
