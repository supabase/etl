use std::{collections::BTreeSet, sync::Arc, time::Duration};

use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use tracing::{debug, warn};
use uuid::Uuid;

use crate::{
    retry::{RetryPolicy, retry_with_backoff},
    snowflake::{
        Config, Error, Result,
        auth::{TokenProvider, send_with_token_refresh},
        sql::{quote_identifier, quote_string_literal},
    },
};

/// Retry policy for retryable SQL API errors, such as transport failures and
/// 408, 429, and 5xx statuses.
const SQL_RETRY_POLICY: RetryPolicy = RetryPolicy {
    max_retries: 3,
    initial_delay: Duration::from_millis(500),
    max_delay: Duration::from_secs(10),
};

/// Starting delay between polls when waiting for an async statement (HTTP 202).
const POLL_INITIAL_DELAY: Duration = Duration::from_millis(100);

/// Upper bound on exponential backoff between poll requests.
const POLL_MAX_DELAY: Duration = Duration::from_secs(5);

/// Hard deadline for async statement completion before returning a timeout
/// error.
const POLL_TIMEOUT: Duration = Duration::from_secs(30);

/// Sent with every request to the Snowflake SQL REST API.
const USER_AGENT: &str = "supabase-etl/0.1.0";

/// Executes DDL and metadata operations against Snowflake's SQL REST API.
///
/// Metadata-only DDL does not require a warehouse. Statements that query data,
/// including `CREATE TABLE ... AS SELECT`, require an active warehouse.
pub struct SqlClient<T> {
    config: Config,
    http: Client,
    auth: Arc<T>,
}

#[derive(Debug, Serialize)]
struct StatementRequest<'a> {
    statement: &'a str,
    database: &'a str,
    schema: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<&'a str>,
}

/// Snowflake SQL REST API response body.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StatementResponse {
    #[serde(default)]
    pub(crate) statement_handle: Option<String>,
    #[serde(default)]
    pub(crate) data: Option<Vec<Vec<serde_json::Value>>>,
    /// Names and positions for values in each result row.
    #[serde(default)]
    result_set_meta_data: Option<ResultSetMetadata>,
}

#[cfg(test)]
impl StatementResponse {
    /// Returns column nullability for live query contract tests.
    pub(crate) fn column_nullability(&self) -> Vec<(&str, Option<bool>)> {
        self.result_set_meta_data
            .as_ref()
            .unwrap()
            .row_type
            .iter()
            .map(|column| (column.name.as_str(), column.nullable))
            .collect()
    }
}

/// Column metadata returned with a Snowflake SQL result set.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResultSetMetadata {
    /// Total rows across every result partition.
    #[serde(default)]
    num_rows: Option<u64>,
    /// Result columns in row order.
    #[serde(default)]
    row_type: Vec<ResultColumnMetadata>,
}

/// One named Snowflake SQL result column.
#[derive(Debug, Deserialize)]
struct ResultColumnMetadata {
    /// Column name supplied by Snowflake.
    name: String,
    /// Query result nullability, retained only for provider contract tests.
    #[cfg(test)]
    #[serde(default)]
    nullable: Option<bool>,
}

/// Borrowed metadata fields for one physical table column.
struct ShowColumn<'a> {
    /// Exact, case-sensitive column identifier.
    name: &'a str,
    /// Provider type metadata, interpreted only for columns we validate.
    data_type: &'a str,
    /// Default expression or SQL NULL returned by Snowflake.
    default: &'a serde_json::Value,
}

impl<T: TokenProvider> SqlClient<T> {
    pub fn new(config: Config, auth: Arc<T>, http: Client) -> Self {
        Self { config: config.without_credentials(), http, auth }
    }

    /// Executes a DDL statement, discarding its result rows.
    ///
    /// Generates one request ID for this invocation so Snowflake can reconcile
    /// transport retries. A later invocation gets a new ID: recovery across
    /// invocations requires an operation-specific caller-owned identity.
    pub async fn execute_ddl(&self, sql: &str) -> Result<()> {
        let request_id = Uuid::new_v4();
        self.execute_statement_with_request_id(sql, request_id).await?;
        Ok(())
    }

    /// Create a table with the given columns and provider-driven evolution
    /// disabled.
    pub async fn create_table_if_not_exists(
        &self,
        table_name: &str,
        column_defs: &str,
    ) -> Result<()> {
        let fqn = self.fully_qualified_name(table_name);
        let sql = format!(
            "CREATE TABLE IF NOT EXISTS {fqn} ({column_defs}) ENABLE_SCHEMA_EVOLUTION = FALSE"
        );
        self.execute_ddl(&sql).await
    }

    /// Validates the write schema and removes defaults from scalar JSON
    /// columns.
    ///
    /// Omitted VARIANT fields encode SQL NULL. Legacy destination defaults
    /// would replace that value, so they must be removed before channel open.
    /// The migration is idempotent and leaves existing row values unchanged.
    pub(crate) async fn prepare_table_schema(
        &self,
        table_name: &str,
        expected_column_names: &[&str],
        json_column_names: &[&str],
    ) -> Result<()> {
        let fqn = self.fully_qualified_name(table_name);
        let show_columns = format!("show columns in table {fqn}");
        let response = self.execute_statement(&show_columns).await?;
        let defaults = validate_table_response(
            &response,
            table_name,
            expected_column_names,
            json_column_names,
        )?;
        if defaults.is_empty() {
            return Ok(());
        }

        let clauses = defaults
            .iter()
            .map(|name| format!("column {} drop default", quote_identifier(name)))
            .collect::<Vec<_>>()
            .join(", ");
        self.execute_ddl(&format!("alter table {fqn} alter {clauses}")).await?;

        // Do not open the channel unless its omission contract is established.
        // A failed migration can safely be retried on the next preparation.
        let response = self.execute_statement(&show_columns).await?;
        if !validate_table_response(
            &response,
            table_name,
            expected_column_names,
            json_column_names,
        )?
        .is_empty()
        {
            return Err(Error::Config(format!(
                "Snowflake table '{table_name}' still has defaults on JSON columns after migration"
            )));
        }
        Ok(())
    }

    /// Checks existing JSON storage without changing defaults or table layout.
    pub(super) async fn validate_json_columns(
        &self,
        table_name: &str,
        column_names: &[&str],
    ) -> Result<()> {
        let fqn = self.fully_qualified_name(table_name);
        let response = self.execute_statement(&format!("show columns in table {fqn}")).await?;
        let names = parse_show_columns(&response)?;
        for &column_name in column_names {
            if !names.contains(&column_name) {
                return Err(Error::MissingTableColumn {
                    table_name: table_name.to_owned(),
                    column_name: column_name.to_owned(),
                });
            }
        }
        let columns = parse_table_columns(&response, names)?;
        json_columns_with_defaults(&response, &columns, column_names)?;
        Ok(())
    }

    /// Remove all rows from a table without dropping it.
    ///
    /// `request_id` must remain stable while one execution has an unknown
    /// outcome and must change for each later physical truncate attempt.
    pub async fn truncate_table(&self, table_name: &str, request_id: Uuid) -> Result<()> {
        let fqn = self.fully_qualified_name(table_name);
        self.execute_statement_with_request_id(&format!("TRUNCATE TABLE {fqn}"), request_id)
            .await?;
        Ok(())
    }

    /// Drop a table if it exists.
    pub async fn drop_table(&self, table_name: &str) -> Result<()> {
        let fqn = self.fully_qualified_name(table_name);
        self.execute_ddl(&format!("DROP TABLE IF EXISTS {fqn}")).await
    }

    /// Check whether a table exists in the configured database and schema.
    pub async fn table_exists(&self, table_name: &str) -> Result<bool> {
        let db = quote_identifier(&self.config.database);
        let schema = quote_identifier(&self.config.schema);
        let name_prefix = quote_string_literal(table_name);
        let sql = format!("SHOW TERSE TABLES IN SCHEMA {db}.{schema} STARTS WITH {name_prefix}");
        let resp = self.execute_statement(&sql).await?;
        let table_names = parse_show_table_names(&resp)?;
        Ok(table_names.contains(&table_name))
    }

    /// Lists exact object kinds and comments for companion-view ownership
    /// checks.
    pub(super) async fn objects_starting_with(
        &self,
        prefix: &str,
    ) -> Result<Vec<(String, String, String)>> {
        let response = self
            .execute_statement(&format!(
                "show objects in schema {}.{} starts with {}",
                quote_identifier(&self.config.database),
                quote_identifier(&self.config.schema),
                quote_string_literal(prefix),
            ))
            .await?;
        let names = parse_named_show_column(&response, "SHOW OBJECTS", "name")?;
        let kinds = parse_named_show_column(&response, "SHOW OBJECTS", "kind")?;
        let comments = parse_named_show_values(&response, "SHOW OBJECTS", "comment")?;
        names
            .into_iter()
            .zip(kinds)
            .zip(comments)
            .map(|((name, kind), comment)| {
                let comment = match comment {
                    serde_json::Value::Null => "",
                    serde_json::Value::String(value) => value,
                    _ => {
                        return Err(Error::Config(
                            "Snowflake object comment is not a string".to_owned(),
                        ));
                    }
                };
                Ok((name.to_owned(), kind.to_owned(), comment.to_owned()))
            })
            .collect()
    }

    /// Add a nullable column to an existing table.
    ///
    /// When `default_clause` is present, Snowflake populates existing rows with
    /// that default as part of the add-column operation.
    pub async fn add_column(
        &self,
        table_name: &str,
        column_name: &str,
        column_type: &str,
        default_clause: Option<&str>,
    ) -> Result<()> {
        let fqn = self.fully_qualified_name(table_name);
        let col = quote_identifier(column_name);
        let default_clause = default_clause.unwrap_or_default();
        self.execute_ddl(&format!(
            "ALTER TABLE {fqn} ADD COLUMN {col} {column_type}{default_clause}"
        ))
        .await
    }

    /// Remove a column from an existing table.
    pub async fn drop_column(&self, table_name: &str, column_name: &str) -> Result<()> {
        let fqn = self.fully_qualified_name(table_name);
        let col = quote_identifier(column_name);
        self.execute_ddl(&format!("ALTER TABLE {fqn} DROP COLUMN {col}")).await
    }

    /// Rename a column in an existing table.
    pub async fn rename_column(
        &self,
        table_name: &str,
        old_name: &str,
        new_name: &str,
    ) -> Result<()> {
        let fqn = self.fully_qualified_name(table_name);
        let old = quote_identifier(old_name);
        let new = quote_identifier(new_name);
        self.execute_ddl(&format!("ALTER TABLE {fqn} RENAME COLUMN {old} TO {new}")).await
    }

    pub(super) fn fully_qualified_name(&self, name: &str) -> String {
        format!(
            "{}.{}.{}",
            quote_identifier(&self.config.database),
            quote_identifier(&self.config.schema),
            quote_identifier(name),
        )
    }

    /// Submit a SQL statement and return a resolved response.
    ///
    /// Handles the full Snowflake SQL REST API contract:
    /// - HTTP 200: success, return parsed `StatementResponse`.
    /// - HTTP 202: async execution, poll until 200 or 422.
    /// - HTTP 422: SQL execution error, return `Error::Sql`.
    /// - HTTP 401: invalidate cached token, resend once.
    /// - HTTP 408/429/5xx: retriable via backoff.
    /// - Other 4xx: non-retriable `Error::HttpStatus`.
    pub(crate) async fn execute_statement(&self, sql: &str) -> Result<StatementResponse> {
        let url = format!("{}/api/v2/statements", self.config.account_url());
        self.execute_statement_at_url(sql, &url).await
    }

    /// Submit a retry-safe SQL statement with a caller-owned request ID.
    async fn execute_statement_with_request_id(
        &self,
        sql: &str,
        request_id: Uuid,
    ) -> Result<StatementResponse> {
        let url = self.statement_url_with_request_id(request_id);
        self.execute_statement_at_url(sql, &url).await
    }

    /// Build the retry-safe SQL statement URL for one logical request.
    fn statement_url_with_request_id(&self, request_id: Uuid) -> String {
        format!("{}/api/v2/statements?requestId={request_id}&retry=true", self.config.account_url())
    }

    /// Build the status URL of an asynchronously executing statement.
    fn statement_status_url(&self, statement_handle: &str) -> String {
        format!("{}/api/v2/statements/{statement_handle}", self.config.account_url())
    }

    /// Submit a SQL statement to a prebuilt URL and reuse it across retries.
    async fn execute_statement_at_url(&self, sql: &str, url: &str) -> Result<StatementResponse> {
        let body = StatementRequest {
            statement: sql,
            database: &self.config.database,
            schema: &self.config.schema,
            role: self.config.role.as_deref(),
        };

        retry_with_backoff(
            SQL_RETRY_POLICY,
            |_| false,
            |d| d,
            |attempt| {
                warn!(
                    retry = attempt.retry_index,
                    max = attempt.max_retries,
                    delay_ms = attempt.sleep_delay.as_millis(),
                    error = %attempt.error,
                    "retrying sql rest api request"
                );
            },
            || self.attempt_statement(url, &body),
        )
        .await
    }

    /// Submit a statement and interpret the HTTP response.
    ///
    /// On a 401, invalidates the cached token and resends once.
    async fn attempt_statement(
        &self,
        url: &str,
        body: &StatementRequest<'_>,
    ) -> Result<StatementResponse> {
        let http_resp = send_with_token_refresh(self.auth.as_ref(), |token| {
            self.http.post(url).bearer_auth(token).header("User-Agent", USER_AGENT).json(body)
        })
        .await?;
        let status = http_resp.status();

        match status {
            StatusCode::OK => http_resp.json().await.map_err(Error::HttpTransport),

            StatusCode::ACCEPTED => {
                let resp: StatementResponse =
                    http_resp.json().await.map_err(Error::HttpTransport)?;
                if let Some(handle) = &resp.statement_handle {
                    debug!(statement_handle = %handle, "statement executing asynchronously, polling");
                    self.poll_until_complete(&self.statement_status_url(handle), handle).await
                } else {
                    Err(Error::Sql {
                        statement_handle: None,
                        message: "received 202 without a statement handle".into(),
                    })
                }
            }

            StatusCode::UNPROCESSABLE_ENTITY => {
                let resp: StatementResponse =
                    http_resp.json().await.map_err(Error::HttpTransport)?;
                Err(Error::Sql {
                    statement_handle: resp.statement_handle,
                    message: "Snowflake rejected the SQL statement".to_owned(),
                })
            }

            _ => Err(Error::HttpStatus { status, body: String::new() }),
        }
    }

    /// Poll an async statement at `url` until Snowflake returns 200 (success)
    /// or 422 (failure).
    ///
    /// Each poll refreshes a rejected token once, so a token that expires
    /// during a long statement does not fail it.
    async fn poll_until_complete(
        &self,
        url: &str,
        statement_handle: &str,
    ) -> Result<StatementResponse> {
        let deadline = tokio::time::Instant::now() + POLL_TIMEOUT;
        let mut delay = POLL_INITIAL_DELAY;

        loop {
            if tokio::time::Instant::now() >= deadline {
                return Err(Error::Sql {
                    statement_handle: Some(statement_handle.to_owned()),
                    message: format!(
                        "statement did not complete within {}s",
                        POLL_TIMEOUT.as_secs()
                    ),
                });
            }

            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(POLL_MAX_DELAY);

            let http_resp = send_with_token_refresh(self.auth.as_ref(), |token| {
                self.http.get(url).bearer_auth(token).header("User-Agent", USER_AGENT)
            })
            .await?;

            match http_resp.status() {
                StatusCode::OK => return http_resp.json().await.map_err(Error::HttpTransport),
                StatusCode::ACCEPTED => {
                    debug!(statement_handle, "statement still running, continuing poll");
                    continue;
                }
                StatusCode::UNPROCESSABLE_ENTITY => {
                    let resp: StatementResponse =
                        http_resp.json().await.map_err(Error::HttpTransport)?;
                    return Err(Error::Sql {
                        statement_handle: resp.statement_handle,
                        message: "Snowflake rejected the SQL statement".to_owned(),
                    });
                }
                StatusCode::TOO_MANY_REQUESTS => {
                    debug!(statement_handle, "rate limited during poll, backing off");
                    continue;
                }
                other => {
                    return Err(Error::HttpStatus { status: other, body: String::new() });
                }
            }
        }
    }
}

/// Parse one named column from a complete `SHOW` response.
fn parse_named_show_values<'a>(
    response: &'a StatementResponse,
    command: &str,
    result_column: &str,
) -> Result<Vec<&'a serde_json::Value>> {
    fn malformed_show_response(response: &StatementResponse, message: String) -> Error {
        Error::Sql { statement_handle: response.statement_handle.clone(), message }
    }

    let metadata = response.result_set_meta_data.as_ref().ok_or_else(|| {
        malformed_show_response(response, format!("{command} omitted result metadata"))
    })?;
    let result_column_index = metadata
        .row_type
        .iter()
        .position(|column| column.name.eq_ignore_ascii_case(result_column))
        .ok_or_else(|| {
            malformed_show_response(
                response,
                format!("{command} result metadata omitted column '{result_column}'"),
            )
        })?;
    let num_rows = metadata.num_rows.ok_or_else(|| {
        malformed_show_response(response, format!("{command} result metadata omitted numRows"))
    })?;
    let rows = response.data.as_deref().ok_or_else(|| {
        malformed_show_response(response, format!("{command} omitted result data"))
    })?;
    let actual_rows = u64::try_from(rows.len()).map_err(|_| {
        malformed_show_response(response, format!("{command} result row count overflowed"))
    })?;

    // Exact validation must not treat the first result partition as the whole
    // table.
    if actual_rows != num_rows {
        return Err(malformed_show_response(
            response,
            format!(
                "{command} returned {actual_rows} rows, but metadata declared {num_rows} total \
                 rows"
            ),
        ));
    }

    let mut columns = Vec::with_capacity(rows.len());

    for (row_index, row) in rows.iter().enumerate() {
        let value = row.get(result_column_index).ok_or_else(|| {
            malformed_show_response(
                response,
                format!("{command} row {row_index} omitted {result_column}"),
            )
        })?;
        columns.push(value);
    }

    Ok(columns)
}

/// Parse one named string column from a complete `SHOW` response.
fn parse_named_show_column<'a>(
    response: &'a StatementResponse,
    command: &str,
    result_column: &str,
) -> Result<Vec<&'a str>> {
    parse_named_show_values(response, command, result_column)?
        .into_iter()
        .enumerate()
        .map(|(row_index, value)| {
            value.as_str().ok_or_else(|| Error::Sql {
                statement_handle: response.statement_handle.clone(),
                message: format!("{command} row {row_index} has no string {result_column}"),
            })
        })
        .collect()
}

/// Finds defaults that would override SQL NULL in replicated JSON columns.
///
/// Check the physical type before changing defaults so an incompatible table
/// is not silently adapted as if it had the expected JSON storage contract.
fn json_columns_with_defaults<'a>(
    response: &StatementResponse,
    columns: &[ShowColumn<'a>],
    json_column_names: &[&str],
) -> Result<Vec<&'a str>> {
    if json_column_names.is_empty() {
        return Ok(Vec::new());
    }
    let mut conflicts = Vec::new();
    for &ShowColumn { name, data_type, default } in columns {
        if !json_column_names.contains(&name) {
            continue;
        }
        let typ = serde_json::from_str::<serde_json::Value>(data_type).ok();
        let typ = typ
            .as_ref()
            .and_then(|typ| typ.get("type"))
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| Error::Sql {
                statement_handle: response.statement_handle.clone(),
                message: format!("SHOW COLUMNS has invalid data_type metadata for column '{name}'"),
            })?;
        if typ != "VARIANT" {
            return Err(Error::Config(format!(
                "Snowflake JSON column '{name}' must have physical type VARIANT. Resynchronize \
                 the table to restore its JSON storage layout."
            )));
        }
        match default {
            serde_json::Value::Null => {}
            serde_json::Value::String(expression) if expression.is_empty() => {}
            serde_json::Value::String(_) => conflicts.push(name),
            _ => {
                return Err(Error::Sql {
                    statement_handle: response.statement_handle.clone(),
                    message: format!(
                        "SHOW COLUMNS has invalid default metadata for column '{name}'"
                    ),
                });
            }
        }
    }
    Ok(conflicts)
}

/// Parse exact column identifiers from `SHOW COLUMNS`.
fn parse_show_columns(response: &StatementResponse) -> Result<Vec<&str>> {
    parse_named_show_column(response, "SHOW COLUMNS", "column_name")
}

/// Parse exact table identifiers from `SHOW TERSE TABLES`.
fn parse_show_table_names(response: &StatementResponse) -> Result<Vec<&str>> {
    parse_named_show_column(response, "SHOW TERSE TABLES", "name")
}

/// Validates the type, nullability, and default contracts of CDC columns.
fn validate_cdc_metadata(columns: &[ShowColumn<'_>]) -> Result<()> {
    use crate::snowflake::schema::{
        CDC_MISSING_COLUMNS_COLUMN, CDC_OPERATION_COLUMN, CDC_SEQUENCE_COLUMN,
    };

    for &ShowColumn { name, data_type, default } in columns {
        let expected = match name {
            CDC_OPERATION_COLUMN | CDC_SEQUENCE_COLUMN => "TEXT",
            CDC_MISSING_COLUMNS_COLUMN => "ARRAY",
            _ => continue,
        };
        let metadata: serde_json::Value = serde_json::from_str(data_type).map_err(|_| {
            Error::UnsupportedLayout(format!("Column '{name}' has malformed type metadata"))
        })?;
        if metadata.get("type").and_then(serde_json::Value::as_str) != Some(expected)
            || metadata.get("nullable").and_then(serde_json::Value::as_bool)
                != Some(name == CDC_MISSING_COLUMNS_COLUMN)
            || (name == CDC_MISSING_COLUMNS_COLUMN
                && !(default.is_null() || default.as_str() == Some("")))
        {
            return Err(Error::UnsupportedLayout(format!(
                "Column '{name}' does not match the CDC contract"
            )));
        }
    }
    Ok(())
}

/// Validates exact column names without relying on column order.
fn validate_column_names(
    table_name: &str,
    expected_column_names: &[&str],
    actual_column_names: &[&str],
) -> Result<()> {
    let expected_column_names = expected_column_names.iter().copied().collect::<BTreeSet<_>>();
    let actual_column_names = actual_column_names.iter().copied().collect::<BTreeSet<_>>();

    if let Some(column_name) = expected_column_names.difference(&actual_column_names).next() {
        return Err(Error::MissingTableColumn {
            table_name: table_name.to_owned(),
            column_name: (*column_name).to_owned(),
        });
    }

    if let Some(column_name) = actual_column_names.difference(&expected_column_names).next() {
        return Err(Error::UnexpectedTableColumn {
            table_name: table_name.to_owned(),
            column_name: (*column_name).to_owned(),
        });
    }

    Ok(())
}

/// Reads physical types and defaults for names parsed from the same response.
fn parse_table_columns<'a>(
    response: &'a StatementResponse,
    names: Vec<&'a str>,
) -> Result<Vec<ShowColumn<'a>>> {
    let types = parse_named_show_column(response, "SHOW COLUMNS", "data_type")?;
    let defaults = parse_named_show_values(response, "SHOW COLUMNS", "default")?;

    // Each parser reads every row of the same complete response in order.
    Ok(names
        .into_iter()
        .zip(types)
        .zip(defaults)
        .map(|((name, data_type), default)| ShowColumn { name, data_type, default })
        .collect())
}

/// Validates a table response and returns scalar JSON columns with defaults.
fn validate_table_response<'a>(
    response: &'a StatementResponse,
    table_name: &str,
    expected_column_names: &[&str],
    json_column_names: &[&str],
) -> Result<Vec<&'a str>> {
    let names = parse_show_columns(response)?;
    validate_column_names(table_name, expected_column_names, &names)?;
    let columns = parse_table_columns(response, names)?;
    validate_cdc_metadata(&columns)?;
    json_columns_with_defaults(response, &columns, json_column_names)
}

#[cfg(test)]
#[path = "sql_client_test.rs"]
mod tests;
