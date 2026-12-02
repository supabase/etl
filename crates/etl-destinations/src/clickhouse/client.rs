use std::{
    future::Future,
    iter::Peekable,
    mem,
    sync::Arc,
    time::{Duration, Instant},
    vec,
};

use bytes::Bytes;
use clickhouse::{Client, insert_formatted::InsertFormatted};
use etl::{
    destination::TableCopyBatchId,
    error::{ErrorKind, EtlError, EtlResult, Retryability},
    etl_error,
};
use futures::TryFutureExt;
use tokio::time::{Instant as TokioInstant, timeout_at};
use tracing::{debug, warn};
use url::Url;
use uuid::Uuid;

use crate::{
    clickhouse::{
        core::{ClickHouseClientConfig, ClickHouseOperationKind},
        encoding::{ClickHouseRow, ColumnEncoding, encode_row, rb_varint},
        metrics::{
            ETL_CLICKHOUSE_CONNECTIVITY_CHECK_DURATION_SECONDS,
            ETL_CLICKHOUSE_DDL_DURATION_SECONDS, ETL_CLICKHOUSE_DDL_ERRORS_TOTAL,
            ETL_CLICKHOUSE_INSERT_BYTES, ETL_CLICKHOUSE_INSERT_DURATION_SECONDS,
            ETL_CLICKHOUSE_INSERT_ENCODING_ERRORS_TOTAL, ETL_CLICKHOUSE_INSERT_ERRORS_TOTAL,
            ETL_CLICKHOUSE_INSERT_ROWS, ETL_CLICKHOUSE_SCHEMA_QUERY_DURATION_SECONDS,
            ETL_CLICKHOUSE_STATEMENTS_PER_BATCH, REPLICATION_PATH_LABEL,
        },
        network::new_public_client,
        schema::{clickhouse_column_type, clickhouse_default_clause},
        sql::quote_identifier,
    },
    retry::{ClassifiedError, classified_error_with_detail},
};

/// Server error statuses that HTTP proxies commonly report in their own error
/// body, as `(status, reason phrase, status line)`.
const PROXY_SERVER_ERRORS: [(u16, &str, &str); 4] = [
    (500, "Internal Server Error", "500 Internal Server Error"),
    (502, "Bad Gateway", "502 Bad Gateway"),
    (503, "Service Unavailable", "503 Service Unavailable"),
    (504, "Gateway Timeout", "504 Gateway Timeout"),
];

/// Returns the `outcome` label for an error returned by [`timeout_call`]:
/// `"timeout"` when the client-side deadline fired, `"failed"` otherwise.
fn outcome_label(err: &EtlError) -> &'static str {
    if err.kind() == ErrorKind::DestinationTimeout { "timeout" } else { "failed" }
}

/// Records the duration histogram for a DDL operation and, on failure,
/// increments the DDL error counter. Centralized so DDL paths that bypass
/// [`ClickHouseClient::execute_ddl`] (notably `truncate_table`, which carries
/// extra error context) record the same metric shape.
fn record_ddl_metrics(kind: DdlKind, start: Instant, err: Option<&EtlError>) {
    metrics::histogram!(
        ETL_CLICKHOUSE_DDL_DURATION_SECONDS,
        "kind" => kind.as_label(),
    )
    .record(start.elapsed().as_secs_f64());
    if let Some(err) = err {
        metrics::counter!(
            ETL_CLICKHOUSE_DDL_ERRORS_TOTAL,
            "kind" => kind.as_label(),
            "outcome" => outcome_label(err),
        )
        .increment(1);
    }
}

/// Formats a `Duration` as a whole-seconds string for ClickHouse
/// `.with_option(...)` settings, floored at `"1"`. ClickHouse interprets `"0"`
/// as "no timeout" for `http_*_timeout`, `max_execution_time`, and
/// `lock_acquire_timeout`; the floor prevents `Duration::ZERO` or any
/// sub-second value from accidentally disabling the bound.
fn floor_secs(d: Duration) -> String {
    d.as_secs().max(1).to_string()
}

/// Escapes `?` in SQL that is sent without bind arguments.
///
/// The `clickhouse` client reads `?` in query text as a bind placeholder and
/// `??` as a literal `?`. DDL embeds quoted names and default literals that
/// may contain `?`, so each one is doubled to reach the server unchanged.
fn escape_query_text(sql: &str) -> String {
    sql.replace('?', "??")
}

/// Removes response text that can quote source values, retaining classification
/// codes and HTTP statuses.
pub(super) fn redact_clickhouse_error(error: clickhouse::error::Error) -> clickhouse::error::Error {
    match error {
        clickhouse::error::Error::BadResponse(message) => {
            let message = if let Some(code) = clickhouse_error_code(&message) {
                format!("Code: {code}. Response body omitted")
            } else if let Some(status) = response_status(&message) {
                format!("{status} Response body omitted")
            } else {
                "Response body omitted".to_owned()
            };

            clickhouse::error::Error::BadResponse(message)
        }
        clickhouse::error::Error::Custom(_) => {
            clickhouse::error::Error::Custom("Encoded value omitted".to_owned())
        }
        error => error,
    }
}

/// Runs `fut` under `tokio::time::timeout` using the client-side timeout for
/// `op` from `config`. Inner ClickHouse errors map onto `op.failed_kind()` and
/// keep their own [`ClassifiedError::retryability`]; client-side deadlines map
/// onto [`ErrorKind::DestinationTimeout`], which is retryable. `context`, when
/// present, is appended to the error detail (e.g. `"table: foo"`) so
/// call-site-specific diagnostic info is preserved.
async fn timeout_call<T, F>(
    op: ClickHouseOperationKind,
    config: &ClickHouseClientConfig,
    context: Option<&str>,
    fut: F,
) -> EtlResult<T>
where
    F: Future<Output = Result<T, clickhouse::error::Error>>,
{
    let deadline = TokioInstant::now() + config.client_timeout_for(op);
    timeout_call_until(op, config, deadline, context, fut).await
}

/// Like [`timeout_call`], but stops at `deadline`, so several calls can share
/// one client-side budget.
async fn timeout_call_until<T, F>(
    op: ClickHouseOperationKind,
    config: &ClickHouseClientConfig,
    deadline: TokioInstant,
    context: Option<&str>,
    fut: F,
) -> EtlResult<T>
where
    F: Future<Output = Result<T, clickhouse::error::Error>>,
{
    fn detail(op: ClickHouseOperationKind, what: &str, context: Option<&str>) -> String {
        match context {
            Some(c) => format!("{op} {what}; {c}"),
            None => format!("{op} {what}"),
        }
    }

    match timeout_at(deadline, fut).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(err)) => Err(classified_error_with_detail(
            op.failed_kind(),
            "ClickHouse call failed",
            detail(op, "failed", context),
            redact_clickhouse_error(err),
        )),
        Err(_) => {
            let client_timeout = config.client_timeout_for(op);
            Err(etl_error!(
                ErrorKind::DestinationTimeout,
                "ClickHouse call timed out",
                detail(op, &format!("timed out after {client_timeout:?}"), context)
            ))
        }
    }
}

/// ClickHouse error codes for an insert whose column list or header no longer
/// matches the table: a listed column is missing (`NO_SUCH_COLUMN_IN_TABLE`)
/// or a header type differs from the column (`INCORRECT_DATA`).
const INSERT_LAYOUT_REJECTION_CODES: [u32; 2] = [16, 117];

/// Returns whether ClickHouse rejected an insert because its column list or
/// header no longer matches the table.
///
/// Network errors and timeouts return `false`: they say nothing about the
/// table's columns.
fn is_insert_layout_rejection(error: &clickhouse::error::Error) -> bool {
    let clickhouse::error::Error::BadResponse(message) = error else {
        return false;
    };
    clickhouse_error_code(message).is_some_and(|code| INSERT_LAYOUT_REJECTION_CODES.contains(&code))
}

/// Parses the code from a ClickHouse server message.
///
/// The server body reads `Code: 117. DB::Exception: ...`. When the body cannot
/// be read, the `clickhouse` crate falls back to the bare `Code: 117` from the
/// `X-ClickHouse-Exception-Code` header. The digits must end the message or be
/// followed by `.`.
fn clickhouse_error_code(message: &str) -> Option<u32> {
    let rest = message.trim_start().strip_prefix("Code: ")?;
    let end = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
    let (digits, tail) = rest.split_at(end);
    if !tail.is_empty() && !tail.starts_with('.') {
        return None;
    }
    digits.parse().ok()
}

/// Lost connections and server errors that mean "busy" or "temporarily
/// unavailable" may succeed when sent again. Errors that would repeat, such as
/// a rejected statement or a local encoding failure, are permanent.
impl ClassifiedError for clickhouse::error::Error {
    fn retryability(&self) -> Retryability {
        use clickhouse::error::Error;

        match self {
            // The public-address guard rejects private DNS answers at connect
            // time with `PermissionDenied`. That repeats on every attempt.
            Error::Network(source) if is_permission_denied(source.as_ref()) => {
                Retryability::Permanent
            }
            Error::Network(_) | Error::TimedOut => Retryability::Retryable,
            Error::BadResponse(message) => server_response_retryability(message),
            // The other variants are local request, encode, or decode errors.
            // Sending the same request again gives the same error.
            _ => Retryability::Permanent,
        }
    }
}

/// Returns whether an error chain contains a `PermissionDenied` I/O error.
///
/// Walks `source()` links and also the error inside each `io::Error`, because
/// `io::Error::source()` skips the error it wraps.
fn is_permission_denied(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(io_error) = error.downcast_ref::<std::io::Error>() {
            if io_error.kind() == std::io::ErrorKind::PermissionDenied {
                return true;
            }
            if let Some(inner) = io_error.get_ref() {
                current = Some(inner);
                continue;
            }
        }
        current = error.source();
    }
    false
}

/// Classifies a ClickHouse error response: temporary server conditions are
/// retryable.
fn server_response_retryability(message: &str) -> Retryability {
    match clickhouse_error_code(message) {
        // TIMEOUT_EXCEEDED, TOO_MANY_SIMULTANEOUS_QUERIES, SOCKET_TIMEOUT,
        // NETWORK_ERROR, MEMORY_LIMIT_EXCEEDED, TABLE_IS_READ_ONLY (replica
        // lost Keeper), TOO_MANY_PARTS, CANNOT_SCHEDULE_TASK, KEEPER_EXCEPTION.
        Some(159 | 202 | 209 | 210 | 241 | 242 | 252 | 439 | 999) => Retryability::Retryable,
        Some(_) => Retryability::Permanent,
        // No ClickHouse code: the response came from something else, for
        // example a proxy. Retry server-side (5xx) statuses only.
        None if response_status(message).is_some_and(|status| (500..600).contains(&status)) => {
            Retryability::Retryable
        }
        None => Retryability::Permanent,
    }
}

/// Parses a leading three-digit HTTP status, such as `503 Service Unavailable`.
fn http_status(message: &str) -> Option<u16> {
    let status = message.get(..3)?;
    let rest = message.get(3..)?;
    if !status.bytes().all(|byte| byte.is_ascii_digit())
        || !(rest.is_empty() || rest.starts_with(' '))
    {
        return None;
    }
    status.parse().ok()
}

/// Returns the HTTP status of a response that carries no ClickHouse code.
///
/// The `clickhouse` crate reports the status line, such as `503 Service
/// Unavailable`, only when the body is empty. Otherwise the body replaces it,
/// so a proxy's own error body is matched against common proxy server errors:
/// a bare reason phrase (`Bad Gateway`) or a status line inside an error page
/// (`<title>502 Bad Gateway</title>`).
fn response_status(message: &str) -> Option<u16> {
    http_status(message).or_else(|| {
        let body = message.trim();
        PROXY_SERVER_ERRORS.iter().find_map(|&(status, reason, status_line)| {
            (body.eq_ignore_ascii_case(reason) || body.contains(status_line)).then_some(status)
        })
    })
}

/// Failure of a [`ClickHouseClient::insert_rows`] call.
#[derive(Debug)]
pub(crate) struct InsertRowsError {
    /// Error reported to the caller.
    error: EtlError,
    /// Whether ClickHouse rejected the insert because its column list or
    /// header no longer matches the table.
    layout_rejected: bool,
}

impl InsertRowsError {
    /// Returns whether the insert's layout no longer matches the table, so the
    /// cached layout must be reloaded.
    pub(crate) fn is_layout_rejection(&self) -> bool {
        self.layout_rejected
    }
}

impl From<InsertRowsError> for EtlError {
    fn from(failure: InsertRowsError) -> Self {
        failure.error
    }
}

impl From<EtlError> for InsertRowsError {
    fn from(error: EtlError) -> Self {
        Self { error, layout_rejected: false }
    }
}

/// Size at which the body of an INSERT statement is sent as one chunk.
///
/// Chunks are sent while later rows are still being encoded, so a statement
/// holds about this much encoded data in memory, not `max_bytes_per_insert`.
/// With LZ4 enabled, each chunk is compressed on its own.
const INSERT_CHUNK_CAPACITY: usize = 256 * 1024;

/// Rows and row bytes written by one INSERT statement.
struct InsertStatementSummary {
    /// Rows encoded into the statement.
    rows: u64,
    /// Encoded row bytes, excluding the layout header.
    bytes: u64,
}

/// Sends one chunk of an INSERT body.
///
/// A failed send only reports that the request closed, so the statement is
/// ended to read ClickHouse's own error, such as a rejected layout.
async fn send_insert_chunk(
    mut insert: InsertFormatted,
    chunk: Vec<u8>,
) -> Result<InsertFormatted, clickhouse::error::Error> {
    match insert.send(Bytes::from(chunk)).await {
        Ok(()) => Ok(insert),
        Err(send_error) => Err(insert.end().await.err().unwrap_or(send_error)),
    }
}

/// Sends the last chunk of an INSERT body, if any, and waits for ClickHouse
/// to commit the statement.
async fn end_insert(
    insert: InsertFormatted,
    chunk: Vec<u8>,
) -> Result<(), clickhouse::error::Error> {
    let insert = if chunk.is_empty() { insert } else { send_insert_chunk(insert, chunk).await? };

    insert.end().await
}

/// A ClickHouse table column returned from `system.columns`.
#[derive(Debug, Clone, PartialEq, Eq, clickhouse::Row, serde::Deserialize)]
pub(crate) struct ClickHouseTableColumn {
    /// Column name.
    pub(crate) name: String,
    /// ClickHouse type string, for example `Int32` or `Nullable(String)`.
    pub(crate) type_name: String,
}

/// Server facts returned by [`ClickHouseClient::server_status`].
pub(crate) struct ClickHouseServerStatus {
    /// Full `version()` string, for example `25.8.1.8909`.
    pub(crate) version: String,
    /// Time since the server process started.
    pub(crate) uptime: Duration,
    /// Wall time of the request, including any connection setup.
    pub(crate) round_trip: Duration,
}

/// Column layout sent with every `RowBinaryWithNamesAndTypes` insert into one
/// table.
///
/// The explicit column list makes ClickHouse reject unknown column names, and
/// the header makes it reject any column whose type differs from the table.
/// A stale or externally altered table therefore fails the insert instead of
/// reinterpreting positional RowBinary bytes.
#[derive(Debug)]
pub(crate) struct RowBinaryLayout {
    /// Quoted, comma-separated column list for the `INSERT` statement.
    column_list: String,
    /// Encoded header: column count, column names, then column types.
    header: Vec<u8>,
    /// Per-column RowBinary encodings, including the trailing CDC columns.
    column_encodings: Box<[ColumnEncoding]>,
}

impl RowBinaryLayout {
    /// Builds the layout for `columns` in table position order.
    pub(crate) fn new(columns: &[ClickHouseTableColumn]) -> Self {
        let column_list =
            columns.iter().map(|column| quote_identifier(&column.name)).collect::<Vec<_>>();
        let mut header = Vec::new();
        rb_varint(columns.len(), &mut header);
        for value in columns
            .iter()
            .map(|column| &column.name)
            .chain(columns.iter().map(|column| &column.type_name))
        {
            rb_varint(value.len(), &mut header);
            header.extend_from_slice(value.as_bytes());
        }

        Self {
            column_list: column_list.join(", "),
            header,
            column_encodings: columns
                .iter()
                .map(|column| ColumnEncoding::from_type_name(&column.type_name))
                .collect(),
        }
    }

    /// Returns the per-column RowBinary encodings.
    #[cfg(test)]
    pub(crate) fn column_encodings(&self) -> &[ColumnEncoding] {
        &self.column_encodings
    }
}

/// Returns the placement clause for an `ADD COLUMN` statement.
///
/// `None` means the destination table has no user columns to anchor on, so the
/// new column goes at the front via `FIRST` (which still places it before the
/// trailing CDC columns).
fn add_column_placement_clause(after_column: Option<&str>) -> String {
    match after_column {
        Some(anchor) => format!("AFTER {}", quote_identifier(anchor)),
        None => "FIRST".to_owned(),
    }
}

/// Builds the SQL used to add a column to a ClickHouse table.
fn build_add_column_sql(
    table_name: &str,
    column: &etl::schema::ColumnSchema,
    after_column: Option<&str>,
    force_nullable: bool,
) -> String {
    let col_type = clickhouse_column_type(column, force_nullable);
    let default_clause = clickhouse_default_clause(column).unwrap_or_default();
    let table_name = quote_identifier(table_name);
    let column_name = quote_identifier(&column.name);
    let placement = add_column_placement_clause(after_column);

    format!(
        "ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS {column_name} \
         {col_type}{default_clause} {placement}"
    )
}

/// Builds the SQL used to drop a column from a ClickHouse table.
fn build_drop_column_sql(table_name: &str, column_name: &str) -> String {
    let table_name = quote_identifier(table_name);
    let column_name = quote_identifier(column_name);
    format!("ALTER TABLE {table_name} DROP COLUMN IF EXISTS {column_name}")
}

/// Builds the SQL used to rename a column in a ClickHouse table.
fn build_rename_column_sql(table_name: &str, old_name: &str, new_name: &str) -> String {
    let table_name = quote_identifier(table_name);
    let old_name = quote_identifier(old_name);
    let new_name = quote_identifier(new_name);
    format!("ALTER TABLE {table_name} RENAME COLUMN IF EXISTS {old_name} TO {new_name}")
}

/// Builds the SQL used to relax a scalar column to `Nullable`.
///
/// Returns `None` when there is nothing to do: the column is already
/// `Nullable(...)`, or it is an `Array(...)`. ClickHouse cannot wrap an array
/// in `Nullable`, and ETL already writes a NULL source array as an empty array.
fn build_drop_not_null_sql(
    table_name: &str,
    column_name: &str,
    physical_type: &str,
) -> Option<String> {
    if physical_type.starts_with("Nullable(") || physical_type.starts_with("Array(") {
        return None;
    }

    let table_name = quote_identifier(table_name);
    let column_name = quote_identifier(column_name);
    Some(format!(
        "ALTER TABLE {table_name} MODIFY COLUMN {column_name} Nullable({physical_type}) SETTINGS \
         mutations_sync = 2"
    ))
}

/// Builds the SQL used to truncate a ClickHouse table.
fn build_truncate_table_sql(table_name: &str) -> String {
    let table_name = quote_identifier(table_name);
    format!("TRUNCATE TABLE IF EXISTS {table_name}")
}

/// Builds the SQL used to drop a ClickHouse table.
fn build_drop_table_sql(table_name: &str) -> String {
    let table_name = quote_identifier(table_name);
    format!("DROP TABLE IF EXISTS {table_name}")
}

/// Builds the SQL used to insert `RowBinaryWithNamesAndTypes` rows into a
/// ClickHouse table.
fn build_insert_rows_sql(table_name: &str, layout: &RowBinaryLayout) -> String {
    let table_name = quote_identifier(table_name);
    format!("INSERT INTO {table_name} ({}) FORMAT RowBinaryWithNamesAndTypes", layout.column_list)
}

/// Kind of DDL being executed; surfaces as a `kind` label on the
/// `etl_clickhouse_ddl_duration_seconds` histogram so per-operation latencies
/// can be distinguished (one-shot CREATE vs. online ALTER, etc.).
#[derive(Copy, Clone)]
pub(crate) enum DdlKind {
    CreateTable,
    CreateView,
    DropTable,
    DropView,
    TruncateTable,
    AddColumn,
    DropColumn,
    RenameColumn,
    ModifyColumn,
}

impl DdlKind {
    fn as_label(self) -> &'static str {
        match self {
            DdlKind::CreateTable => "create_table",
            DdlKind::CreateView => "create_view",
            DdlKind::DropTable => "drop_table",
            DdlKind::DropView => "drop_view",
            DdlKind::TruncateTable => "truncate_table",
            DdlKind::AddColumn => "add_column",
            DdlKind::DropColumn => "drop_column",
            DdlKind::RenameColumn => "rename_column",
            DdlKind::ModifyColumn => "modify_column",
        }
    }
}

/// High-level ClickHouse client used by [`super::core::ClickHouseDestination`].
///
/// Wraps a [`clickhouse::Client`] and exposes typed methods for DDL,
/// truncation, and RowBinary bulk inserts.
#[derive(Clone)]
pub struct ClickHouseClient {
    inner: Arc<Client>,
    config: ClickHouseClientConfig,
}

impl ClickHouseClient {
    /// Creates a new [`ClickHouseClient`].
    ///
    /// When `url` starts with `https://`, TLS is handled automatically by the
    /// `rustls-tls` feature using webpki root certificates.
    pub fn new(
        url: Url,
        user: impl Into<String>,
        password: Option<String>,
        database: impl Into<String>,
        config: ClickHouseClientConfig,
    ) -> Self {
        Self::build(Client::default(), url, user, Some(database.into()), password, config)
    }

    /// Creates a client that requires HTTPS and connects only to public IP
    /// addresses.
    pub async fn new_public(
        url: Url,
        user: impl Into<String>,
        password: Option<String>,
        database: impl Into<String>,
        config: ClickHouseClientConfig,
    ) -> EtlResult<Self> {
        let client = new_public_client(&url, config.connectivity_check_timeout).await?;
        Ok(Self::build(client, url, user, Some(database.into()), password, config))
    }

    /// Variant of [`Self::new`] that does not pin the client to a target
    /// database. The server falls back to the user's profile default database
    /// for every query, which lets the validator probe connectivity / auth /
    /// database existence before the user-supplied database is known to exist.
    pub fn new_without_database(
        url: Url,
        user: impl Into<String>,
        password: Option<String>,
        config: ClickHouseClientConfig,
    ) -> Self {
        Self::build(Client::default(), url, user, None, password, config)
    }

    /// Creates an unscoped client that connects only to public HTTPS addresses.
    pub async fn new_public_without_database(
        url: Url,
        user: impl Into<String>,
        password: Option<String>,
        config: ClickHouseClientConfig,
    ) -> EtlResult<Self> {
        let client = new_public_client(&url, config.connectivity_check_timeout).await?;
        Ok(Self::build(client, url, user, None, password, config))
    }

    fn build(
        client: Client,
        url: Url,
        user: impl Into<String>,
        database: Option<String>,
        password: Option<String>,
        config: ClickHouseClientConfig,
    ) -> Self {
        Self {
            inner: Arc::new({
                let client = client.with_url(url.to_string()).with_user(user);
                let client = match &config.product_info {
                    Some(product_info) => {
                        client.with_product_info(product_info.name(), product_info.version())
                    }
                    None => client,
                };
                let client = match database {
                    Some(database) => client.with_database(database),
                    None => client,
                };
                let client = match password {
                    Some(password) => client.with_password(password),
                    None => client,
                };
                client
                    .with_option("connect_timeout", floor_secs(config.connectivity_check_timeout))
                    .with_option(
                        "http_connection_timeout",
                        floor_secs(config.connectivity_check_timeout),
                    )
                    .with_option("http_send_timeout", floor_secs(config.insert_timeout))
                    .with_option("http_receive_timeout", floor_secs(config.insert_timeout))
                    // Pin synchronous inserts. Since ClickHouse 26.2 the server queues inserts by
                    // default. When the wait for a queued flush times out, the server reports an
                    // error but keeps the rows queued, so they can land after ETL replays the
                    // batch, even after a replayed `TRUNCATE`. A synchronous
                    // insert writes its rows before it reports success, and a
                    // server-side failure leaves nothing queued.
                    .with_option("async_insert", "0")
            }),
            config,
        }
    }

    /// Verifies that the ClickHouse server is reachable.
    ///
    /// Issues a `SELECT 1` round-trip; cheaper than any DDL or metadata query
    /// and exercises the auth/transport path.
    pub async fn validate_connectivity(&self) -> EtlResult<()> {
        let query = self
            .inner
            .query("SELECT 1")
            .with_option("max_execution_time", floor_secs(self.config.connectivity_check_timeout));
        let start = Instant::now();
        let result = timeout_call(
            ClickHouseOperationKind::ConnectivityCheck,
            &self.config,
            None,
            query.fetch_one::<u8>(),
        )
        .await;
        metrics::histogram!(ETL_CLICKHOUSE_CONNECTIVITY_CHECK_DURATION_SECONDS)
            .record(start.elapsed().as_secs_f64());
        result?;
        Ok(())
    }

    /// Returns whether `database` exists on the ClickHouse server.
    ///
    /// Queries `system.databases` directly so the result is independent of the
    /// client's configured database. Pair with [`Self::new_without_database`]
    /// to probe existence of a database whose presence is unknown.
    pub async fn database_exists(&self, database: &str) -> EtlResult<bool> {
        let query = self
            .inner
            .query("SELECT count() FROM system.databases WHERE name = ?")
            .bind(database)
            .with_option("max_execution_time", floor_secs(self.config.connectivity_check_timeout));
        let start = Instant::now();
        let result = timeout_call(
            ClickHouseOperationKind::ConnectivityCheck,
            &self.config,
            Some(&format!("database: {database}")),
            query.fetch_one::<u64>(),
        )
        .await;
        metrics::histogram!(ETL_CLICKHOUSE_CONNECTIVITY_CHECK_DURATION_SECONDS)
            .record(start.elapsed().as_secs_f64());
        Ok(result? > 0)
    }

    /// Returns the major/minor version pair from `SELECT version()`.
    ///
    /// Trailing components (patch, build) are ignored. Used at destination
    /// construction to gate engine-specific feature requirements (e.g.
    /// ReplacingMergeTree needs >= 23.5).
    pub(crate) async fn server_version(&self) -> EtlResult<(u32, u32)> {
        let query = self
            .inner
            .query("SELECT version()")
            .with_option("max_execution_time", floor_secs(self.config.connectivity_check_timeout));
        let raw = timeout_call(
            ClickHouseOperationKind::ConnectivityCheck,
            &self.config,
            Some("server version"),
            query.fetch_one::<String>(),
        )
        .await?;

        let mut parts = raw.split('.');
        let major = parts.next().and_then(|s| s.parse::<u32>().ok());
        let minor = parts.next().and_then(|s| s.parse::<u32>().ok());

        match (major, minor) {
            (Some(major), Some(minor)) => Ok((major, minor)),
            _ => Err(etl_error!(
                ErrorKind::Unknown,
                "Unable to parse ClickHouse server version",
                format!("server returned '{raw}'")
            )),
        }
    }

    /// Returns the server version, uptime, and request round trip from one
    /// `select version(), uptime()` request.
    ///
    /// Both functions need no grants. Diagnostics only: the version gate uses
    /// [`Self::server_version`].
    pub(crate) async fn server_status(&self) -> EtlResult<ClickHouseServerStatus> {
        let query = self
            .inner
            .query("select version(), uptime()")
            .with_option("max_execution_time", floor_secs(self.config.connectivity_check_timeout));
        let start = Instant::now();
        let result = timeout_call(
            ClickHouseOperationKind::ConnectivityCheck,
            &self.config,
            Some("server status"),
            query.fetch_one::<(String, u32)>(),
        )
        .await;
        let round_trip = start.elapsed();
        metrics::histogram!(ETL_CLICKHOUSE_CONNECTIVITY_CHECK_DURATION_SECONDS)
            .record(round_trip.as_secs_f64());
        let (version, uptime_secs) = result?;

        Ok(ClickHouseServerStatus {
            version,
            uptime: Duration::from_secs(u64::from(uptime_secs)),
            round_trip,
        })
    }

    /// Returns the server's `cloud_mode` setting, or [`None`] when the server
    /// does not have that setting.
    ///
    /// Reading `system.settings` can need a grant the pipeline user lacks, so
    /// callers must treat an error as an unknown answer, not a failure.
    pub(crate) async fn cloud_mode(&self) -> EtlResult<Option<String>> {
        let query = self
            .inner
            .query("select value from system.settings where name = 'cloud_mode'")
            .with_option("max_execution_time", floor_secs(self.config.connectivity_check_timeout));
        timeout_call(
            ClickHouseOperationKind::ConnectivityCheck,
            &self.config,
            Some("cloud mode"),
            query.fetch_optional::<String>(),
        )
        .await
    }

    /// Executes a DDL statement (e.g. `CREATE TABLE IF NOT EXISTS …`) and
    /// records its duration in the `etl_clickhouse_ddl_duration_seconds`
    /// histogram labelled with the DDL `kind` and `table_name`.
    pub(crate) async fn execute_ddl(&self, kind: DdlKind, sql: &str) -> EtlResult<()> {
        let ddl_start = Instant::now();
        let ddl_secs = floor_secs(self.config.ddl_timeout);
        let query = self
            .inner
            .query(&escape_query_text(sql))
            .with_option("max_execution_time", &ddl_secs)
            .with_option("lock_acquire_timeout", &ddl_secs);
        let result =
            timeout_call(ClickHouseOperationKind::Ddl, &self.config, None, query.execute()).await;
        record_ddl_metrics(kind, ddl_start, result.as_ref().err());
        result
    }

    /// Returns the ClickHouse engine name for a table, or `None` if the table
    /// does not exist in the current database.
    pub(crate) async fn table_engine(&self, table_name: &str) -> EtlResult<Option<String>> {
        let query = self
            .inner
            .query(
                "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = ?",
            )
            .with_option("max_execution_time", floor_secs(self.config.schema_query_timeout))
            .bind(table_name);
        let rows = timeout_call(
            ClickHouseOperationKind::SchemaQuery,
            &self.config,
            Some(&format!("table: {table_name}")),
            query.fetch_all::<String>(),
        )
        .await?;

        Ok(rows.into_iter().next())
    }

    /// Returns the insertable ClickHouse columns for a table in position order.
    ///
    /// `MATERIALIZED`, `ALIAS`, and `EPHEMERAL` columns are excluded because an
    /// insert without a column list skips them. Users may add them to derive
    /// values from ETL columns, and RowBinary inserts never carry them.
    pub(crate) async fn table_columns(
        &self,
        table_name: &str,
    ) -> EtlResult<Vec<ClickHouseTableColumn>> {
        let schema_secs = floor_secs(self.config.schema_query_timeout);
        let query = self
            .inner
            .query(
                "SELECT name, type AS type_name FROM system.columns WHERE database = \
                 currentDatabase() AND table = ? AND default_kind IN ('', 'DEFAULT') ORDER BY \
                 position",
            )
            .with_option("max_execution_time", &schema_secs)
            .bind(table_name);
        let start = Instant::now();
        let result = timeout_call(
            ClickHouseOperationKind::SchemaQuery,
            &self.config,
            Some(&format!("table: {table_name}")),
            query.fetch_all::<ClickHouseTableColumn>(),
        )
        .await;
        metrics::histogram!(ETL_CLICKHOUSE_SCHEMA_QUERY_DURATION_SECONDS)
            .record(start.elapsed().as_secs_f64());
        result
    }

    /// Adds a column to an existing ClickHouse table.
    ///
    /// `after_column` controls placement: `Some(name)` inserts the new column
    /// immediately AFTER `name`, `None` inserts it FIRST (used when the table
    /// has no user columns yet). Either placement keeps it before the trailing
    /// CDC columns, which RowBinary encoding requires.
    pub(crate) async fn add_column(
        &self,
        table_name: &str,
        column: &etl::schema::ColumnSchema,
        after_column: Option<&str>,
        force_nullable: bool,
    ) -> EtlResult<()> {
        let sql = build_add_column_sql(table_name, column, after_column, force_nullable);
        self.execute_ddl(DdlKind::AddColumn, &sql).await
    }

    /// Drops a column from an existing ClickHouse table (idempotent).
    pub(crate) async fn drop_column(&self, table_name: &str, column_name: &str) -> EtlResult<()> {
        let sql = build_drop_column_sql(table_name, column_name);
        self.execute_ddl(DdlKind::DropColumn, &sql).await
    }

    /// Renames a column in an existing ClickHouse table (idempotent).
    ///
    /// `RENAME COLUMN IF EXISTS` makes the ALTER a server-side noop when the
    /// old column is already absent, so the check and the rename happen in one
    /// statement without a racy read-then-write.
    pub(crate) async fn rename_column(
        &self,
        table_name: &str,
        old_name: &str,
        new_name: &str,
    ) -> EtlResult<()> {
        let sql = build_rename_column_sql(table_name, old_name, new_name);
        self.execute_ddl(DdlKind::RenameColumn, &sql).await
    }

    /// Relaxes an existing scalar column to nullable when needed.
    pub(crate) async fn drop_column_not_null(
        &self,
        table_name: &str,
        column_name: &str,
    ) -> EtlResult<()> {
        let columns = self.table_columns(table_name).await?;
        let column = columns.iter().find(|column| column.name == column_name).ok_or_else(|| {
            etl_error!(
                ErrorKind::CorruptedTableSchema,
                "ClickHouse destination column for nullability change is missing",
                format!("Table '{table_name}', column '{column_name}'")
            )
        })?;
        let Some(sql) = build_drop_not_null_sql(table_name, column_name, &column.type_name) else {
            debug!(table_name, column_name, "clickhouse column needs no nullability change");
            return Ok(());
        };

        self.execute_ddl(DdlKind::ModifyColumn, &sql).await
    }

    /// Executes `TRUNCATE TABLE IF EXISTS` for the supplied table.
    pub(crate) async fn truncate_table(&self, table_name: &str) -> EtlResult<()> {
        let ddl_start = Instant::now();
        let ddl_secs = floor_secs(self.config.ddl_timeout);
        let query = self
            .inner
            .query(&escape_query_text(&build_truncate_table_sql(table_name)))
            .with_option("max_execution_time", &ddl_secs)
            .with_option("lock_acquire_timeout", &ddl_secs);
        let result = timeout_call(
            ClickHouseOperationKind::Ddl,
            &self.config,
            Some(&format!("table: {table_name}")),
            query.execute(),
        )
        .await;
        record_ddl_metrics(DdlKind::TruncateTable, ddl_start, result.as_ref().err());
        result
    }

    /// Executes `DROP TABLE IF EXISTS` for the supplied table.
    pub(crate) async fn drop_table(&self, table_name: &str) -> EtlResult<()> {
        let sql = build_drop_table_sql(table_name);
        self.execute_ddl(DdlKind::DropTable, &sql).await
    }

    /// Inserts `rows` into `table_name` using the `RowBinaryWithNamesAndTypes`
    /// format.
    ///
    /// Each element of `rows` is a complete row in `layout` column order (user
    /// columns + CDC columns), encoded as it is written. Every INSERT
    /// statement starts with the layout header, so
    /// ClickHouse checks column names and types before reading any row. The
    /// error reports whether ClickHouse rejected that layout.
    ///
    /// When the accumulated uncompressed byte count reaches
    /// `max_bytes_per_insert` the current INSERT statement is committed and a
    /// new one is opened. Within a statement, rows are sent in chunks of
    /// [`INSERT_CHUNK_CAPACITY`] as they are encoded. If a row fails to encode
    /// or a chunk fails to send, the statement is aborted and ClickHouse
    /// commits none of its rows; earlier statements stay committed.
    ///
    /// With `copy_batch_id`, statement `n` sends
    /// `insert_deduplication_token = "<batch id>-<n>"`. Without a token,
    /// ClickHouse compares block contents, so distinct copy batches with
    /// identical rows look like retries and all but one are dropped. A
    /// redelivered batch splits into the same statements and keeps its tokens,
    /// so it is still dropped as a retry. Without `copy_batch_id`, statements
    /// send no token and ClickHouse deduplicates by content, which only drops
    /// exact replays of change-stream blocks.
    ///
    /// Each statement sends a fresh random `query_id`. A failed statement logs
    /// it, so the statement can be found in the server's `system.query_log`,
    /// which shows whether a timed-out insert committed.
    ///
    /// The `replication_path` label (`"copy"` or `"cdc"`) is attached to the
    /// `etl_clickhouse_insert_duration_seconds` histogram recorded after each
    /// committed INSERT statement.
    pub(crate) async fn insert_rows(
        &self,
        table_name: &str,
        rows: Vec<ClickHouseRow>,
        layout: &RowBinaryLayout,
        max_bytes_per_insert: u64,
        copy_batch_id: Option<TableCopyBatchId>,
        replication_path: &'static str,
    ) -> Result<(), InsertRowsError> {
        let sql = build_insert_rows_sql(table_name, layout);
        let mut rows = rows.into_iter().peekable();
        // Formatted text of the current cell, reused for every row.
        let mut scratch = String::new();
        let mut statements = 0u64;

        while rows.peek().is_some() {
            #[cfg(feature = "test-utils")]
            pause_before_insert_statement_for_tests(statements).await;

            let mut insert = self
                .inner
                .insert_formatted_with(sql.clone())
                // A profile can disable the header type check, which would read
                // the row bytes as the table's types again.
                .with_option("input_format_with_types_use_header", "1");
            if let Some(batch_id) = copy_batch_id {
                insert = insert
                    .with_option("insert_deduplication_token", format!("{batch_id}-{statements}"));
            }
            let query_id = Uuid::new_v4();
            let insert = insert.with_option("query_id", query_id.to_string());
            let insert_start = Instant::now();

            let summary = self
                .write_insert_statement(
                    insert,
                    &mut rows,
                    layout,
                    max_bytes_per_insert,
                    &mut scratch,
                    table_name,
                    replication_path,
                    query_id,
                )
                .await?;

            metrics::histogram!(
                ETL_CLICKHOUSE_INSERT_DURATION_SECONDS,
                REPLICATION_PATH_LABEL => replication_path,
            )
            .record(insert_start.elapsed().as_secs_f64());
            metrics::histogram!(
                ETL_CLICKHOUSE_INSERT_ROWS,
                REPLICATION_PATH_LABEL => replication_path,
            )
            .record(summary.rows as f64);
            metrics::histogram!(
                ETL_CLICKHOUSE_INSERT_BYTES,
                REPLICATION_PATH_LABEL => replication_path,
            )
            .record(summary.bytes as f64);
            statements += 1;
        }

        if statements > 0 {
            metrics::histogram!(
                ETL_CLICKHOUSE_STATEMENTS_PER_BATCH,
                REPLICATION_PATH_LABEL => replication_path,
            )
            .record(statements as f64);
        }

        Ok(())
    }

    /// Encodes rows into one INSERT statement until its byte budget is spent,
    /// sending each full chunk as it fills, then commits the statement.
    ///
    /// The whole statement, from its first chunk through the commit, shares
    /// one client-side insert timeout. A timeout per network step would let a
    /// statement that keeps making slow progress run far past it.
    ///
    /// Only row bytes count toward the budget, so every statement carries at
    /// least one row even when the budget is tiny.
    #[expect(clippy::too_many_arguments, reason = "one statement of insert_rows")]
    async fn write_insert_statement(
        &self,
        mut insert: InsertFormatted,
        rows: &mut Peekable<vec::IntoIter<ClickHouseRow>>,
        layout: &RowBinaryLayout,
        max_bytes_per_insert: u64,
        scratch: &mut String,
        table_name: &str,
        replication_path: &'static str,
        query_id: Uuid,
    ) -> Result<InsertStatementSummary, InsertRowsError> {
        let deadline =
            TokioInstant::now() + self.config.client_timeout_for(ClickHouseOperationKind::Insert);
        let mut chunk = Vec::with_capacity(INSERT_CHUNK_CAPACITY);
        chunk.extend_from_slice(&layout.header);
        let mut summary = InsertStatementSummary { rows: 0, bytes: 0 };

        while summary.bytes < max_bytes_per_insert {
            let Some(row) = rows.next() else { break };
            let row_start = chunk.len();
            encode_row(&row, &layout.column_encodings, scratch, &mut chunk).inspect_err(|_| {
                metrics::counter!(
                    ETL_CLICKHOUSE_INSERT_ENCODING_ERRORS_TOTAL,
                    REPLICATION_PATH_LABEL => replication_path,
                )
                .increment(1);
            })?;
            summary.bytes += (chunk.len() - row_start) as u64;
            summary.rows += 1;

            if chunk.len() >= INSERT_CHUNK_CAPACITY {
                let full = mem::replace(&mut chunk, Vec::with_capacity(INSERT_CHUNK_CAPACITY));
                insert = self
                    .insert_network_step(
                        table_name,
                        replication_path,
                        query_id,
                        deadline,
                        send_insert_chunk(insert, full),
                    )
                    .await?;
            }
        }

        self.insert_network_step(
            table_name,
            replication_path,
            query_id,
            deadline,
            end_insert(insert, chunk),
        )
        .await?;

        Ok(summary)
    }

    /// Runs one network step of an INSERT statement until the statement's
    /// `deadline`.
    ///
    /// A failure increments the insert error counter, logs the statement's
    /// `query_id`, and records whether ClickHouse rejected the statement's
    /// layout.
    async fn insert_network_step<T>(
        &self,
        table_name: &str,
        replication_path: &'static str,
        query_id: Uuid,
        deadline: TokioInstant,
        step: impl Future<Output = Result<T, clickhouse::error::Error>>,
    ) -> Result<T, InsertRowsError> {
        let mut layout_rejected = false;
        let result = timeout_call_until(
            ClickHouseOperationKind::Insert,
            &self.config,
            deadline,
            Some(&format!("table: {table_name}")),
            step.inspect_err(|error| {
                layout_rejected = is_insert_layout_rejection(error);
            }),
        )
        .await;

        result.map_err(|error| {
            let outcome = outcome_label(&error);
            metrics::counter!(
                ETL_CLICKHOUSE_INSERT_ERRORS_TOTAL,
                REPLICATION_PATH_LABEL => replication_path,
                "outcome" => outcome,
            )
            .increment(1);
            warn!(
                table_name,
                replication_path,
                outcome,
                query_id = %query_id,
                "clickhouse insert statement failed"
            );

            InsertRowsError { error, layout_rejected }
        })
    }
}

/// One-shot pause armed before an INSERT statement inside
/// [`ClickHouseClient::insert_rows`].
#[cfg(feature = "test-utils")]
struct ArmedInsertStatementPause {
    /// Zero-based index of the statement to pause before.
    statement_index: u64,
    /// Signals that the paused call reached the armed statement boundary.
    reached: tokio::sync::oneshot::Sender<()>,
    /// Resumes the paused call when signalled or dropped.
    release: tokio::sync::oneshot::Receiver<()>,
}

/// Currently armed insert-statement pauses; each is consumed once.
#[cfg(feature = "test-utils")]
static INSERT_STATEMENT_PAUSES: parking_lot::Mutex<Vec<ArmedInsertStatementPause>> =
    parking_lot::Mutex::new(Vec::new());

/// Arms a one-shot pause before the zero-based `statement_index` INSERT
/// statement of a `ClickHouseClient::insert_rows` call.
///
/// Several pauses may be armed at once; each call crossing an armed
/// statement boundary consumes the earliest matching pause, so two
/// concurrent single-statement writes can both be parked by arming the same
/// index twice.
///
/// Returns the `reached` receiver, signalled at the armed statement boundary
/// after every earlier statement in the call was acknowledged, and the
/// `release` sender that resumes the paused call. Dropping the sender also
/// resumes it, so tests must hold the sender while the pause must stay in
/// force.
#[cfg(feature = "test-utils")]
pub fn arm_pause_before_insert_statement_for_tests(
    statement_index: u64,
) -> (tokio::sync::oneshot::Receiver<()>, tokio::sync::oneshot::Sender<()>) {
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    INSERT_STATEMENT_PAUSES.lock().push(ArmedInsertStatementPause {
        statement_index,
        reached: reached_tx,
        release: release_rx,
    });

    (reached_rx, release_tx)
}

/// Pauses at an armed statement boundary; no-op when no armed pause matches
/// the statement index.
#[cfg(feature = "test-utils")]
async fn pause_before_insert_statement_for_tests(statement_index: u64) {
    let armed = {
        let mut armed_pauses = INSERT_STATEMENT_PAUSES.lock();
        armed_pauses
            .iter()
            .position(|armed| armed.statement_index == statement_index)
            .map(|index| armed_pauses.remove(index))
    };
    let Some(armed) = armed else {
        return;
    };
    let _ = armed.reached.send(());
    // A test that aborts the paused task never sends; a dropped sender
    // resumes normally.
    let _ = armed.release.await;
}

#[cfg(test)]
#[path = "client_test.rs"]
mod tests;
