use std::{
    fs,
    io::{self, IsTerminal, Write},
    path::{self, Path, PathBuf},
    process::{Command, Output, Stdio},
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use pg_escape::{quote_identifier, quote_literal};
use reqwest::Url;
use serde_json::{Map, Number, Value};

const DEFAULT_DB_HOST: &str = "localhost";
const DEFAULT_DB_PORT: u16 = 5430;
const DEFAULT_DB_NAME: &str = "bench";
const DEFAULT_DB_USER: &str = "postgres";
const DEFAULT_DB_PASSWORD: &str = "postgres";
const DEFAULT_TPCC_TABLES: &str =
    "customer,district,item,new_order,order_line,orders,stock,warehouse";
const DEFAULT_STREAMING_DURATION_SECONDS: u64 = 60;
const DEFAULT_TPCC_THREADS_PER_WAREHOUSE: usize = 8;
const DEFAULT_TPCC_THREADS_PER_CPU: usize = 2;
const DEFAULT_TPCC_MIN_THREADS: usize = 8;
const DEFAULT_TPCC_MAX_THREADS: usize = 64;
const MEMORY_BACKPRESSURE_ACTIVATE_THRESHOLD: f32 = 0.85;
const MEMORY_BACKPRESSURE_RESUME_THRESHOLD: f32 = 0.75;
const BENCH_SNOWFLAKE_CONNECTION_ENV: &str = "BENCH_SNOWFLAKE_CONNECTION";

#[derive(Args)]
pub(crate) struct BenchmarkArgs {
    /// Postgres host.
    #[arg(long, env = "POSTGRES_HOST", default_value = DEFAULT_DB_HOST)]
    host: String,
    /// Postgres port.
    #[arg(long, env = "POSTGRES_PORT", default_value_t = DEFAULT_DB_PORT)]
    port: u16,
    /// Database name.
    #[arg(long, env = "POSTGRES_DB", default_value = DEFAULT_DB_NAME)]
    database: String,
    /// Postgres username.
    #[arg(long, env = "POSTGRES_USER", default_value = DEFAULT_DB_USER)]
    username: String,
    /// Postgres password.
    #[arg(long, env = "POSTGRES_PASSWORD", default_value = DEFAULT_DB_PASSWORD, hide_env_values = true)]
    password: String,
    /// Number of TPC-C warehouses to prepare.
    #[arg(long, env = "TPCC_WAREHOUSES", default_value_t = 1)]
    warehouses: u16,
    /// Override TPC-C preparation and streaming concurrency. Defaults scale
    /// with warehouses and CPUs, except DuckLake streams with one thread.
    #[arg(long, env = "TPCC_THREADS")]
    tpcc_threads: Option<u16>,
    /// Comma-separated TPC-C tables to copy.
    #[arg(long, value_delimiter = ',', default_value = DEFAULT_TPCC_TABLES)]
    tpcc_tables: Vec<String>,
    /// Drop and regenerate existing TPC-C tables.
    #[arg(long, default_value_t = false)]
    force_prepare: bool,
    /// Skip TPC-C preparation.
    #[arg(long, default_value_t = false)]
    skip_prepare: bool,
    /// Skip the table-copy benchmark.
    #[arg(long, default_value_t = false)]
    skip_table_copy: bool,
    /// Skip the table-streaming benchmark.
    #[arg(long, default_value_t = false)]
    skip_table_streaming: bool,
    /// Destination to benchmark.
    #[arg(long, value_enum, default_value = "null")]
    destination: Destination,
    /// Recover abandoned CI datasets or schemas after the first copy sample.
    #[arg(long, env = "BENCH_CLEANUP_STALE")]
    cleanup_stale: bool,
    /// BigQuery project ID.
    #[arg(long, env = "BENCH_BIGQUERY_PROJECT_ID")]
    bigquery_project_id: Option<String>,
    /// BigQuery service account key file.
    #[arg(long, env = "BENCH_BIGQUERY_SA_KEY_FILE")]
    bigquery_sa_key_file: Option<PathBuf>,
    /// ClickHouse HTTP URL (for example, `http://localhost:8123`).
    #[arg(long, env = "BENCH_CLICKHOUSE_URL", hide_env_values = true)]
    clickhouse_url: Option<String>,
    /// ClickHouse username.
    #[arg(long, env = "BENCH_CLICKHOUSE_USER")]
    clickhouse_user: Option<String>,
    /// ClickHouse password.
    #[arg(long, env = "BENCH_CLICKHOUSE_PASSWORD", hide_env_values = true)]
    clickhouse_password: Option<String>,
    /// ClickHouse database prefix. Each run creates and drops its own
    /// `<prefix>_etl_benchmarks_<uuid>` database.
    #[arg(long, env = "BENCH_CLICKHOUSE_DATABASE")]
    clickhouse_database: Option<String>,
    /// Run the TPC-C generator for this many seconds (DuckLake 2, others 60).
    #[arg(long)]
    streaming_duration_seconds: Option<u64>,
    /// Quiet period with no CDC events before TPC-C streaming is considered
    /// drained.
    #[arg(long, default_value_t = 2_000)]
    streaming_drain_quiet_ms: u64,
    /// Maximum batch fill time in milliseconds.
    #[arg(long, default_value_t = 1_000)]
    batch_max_fill_ms: u64,
    /// Maximum ratio of detected memory targeted for decoded batches.
    #[arg(long, default_value_t = 0.2)]
    memory_budget_ratio: f32,
    /// Maximum table sync workers.
    #[arg(long, default_value_t = 4)]
    max_table_sync_workers: u16,
    /// Maximum worker connections per table during initial copy.
    #[arg(long, default_value_t = 2)]
    max_copy_connections_per_table: u16,
    /// Enable ETL memory backpressure. Benchmark orchestration disables it by
    /// default.
    #[arg(long, default_value_t = false)]
    enable_memory_backpressure: bool,
    /// Number of measured samples to run for each selected benchmark.
    #[arg(long, default_value_t = 1)]
    samples: u16,
    /// Number of warmup samples to run before measured samples. Warmups are
    /// discarded from the aggregate report.
    #[arg(long, default_value_t = 0)]
    warmup_samples: u16,
    /// Directory where JSON benchmark reports are written.
    #[arg(long, default_value = "target/bench-results")]
    output_dir: PathBuf,
    /// Another checkout of this repository to benchmark as a baseline on the
    /// same machine.
    ///
    /// Every sample runs both checkouts back to back, alternating which goes
    /// first, so machine speed and drift affect both sides equally. Baseline
    /// reports are written to `<output-dir>/baseline`. The baseline checkout
    /// must accept the same benchmark binary arguments as this one.
    #[arg(long)]
    baseline_dir: Option<PathBuf>,
}

#[derive(ValueEnum, Clone, Copy, Debug)]
enum Destination {
    Null,
    #[value(name = "bigquery")]
    BigQuery,
    #[value(name = "clickhouse")]
    ClickHouse,
    #[value(name = "ducklake")]
    DuckLake,
    #[value(name = "snowflake")]
    Snowflake,
}

/// The two workloads share sample ordering, source tables and destination
/// setup.
#[derive(Clone, Copy)]
enum Workload {
    Copy { expected_rows: u64 },
    Streaming { threads: u16, duration_seconds: u64 },
}

/// Which checkout a benchmark sample runs from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Checkout {
    /// The checkout this task runner was started from.
    Candidate,
    /// The checkout given by `--baseline-dir`.
    Baseline,
}

/// Measured sample reports of one benchmark, by checkout.
#[derive(Default)]
struct SampleReports {
    /// Reports from the candidate checkout.
    candidate: Vec<Value>,
    /// Reports from the baseline checkout.
    baseline: Vec<Value>,
}

impl SampleReports {
    /// Records one measured sample.
    fn push(&mut self, checkout: Checkout, report: Value) {
        match checkout {
            Checkout::Candidate => self.candidate.push(report),
            Checkout::Baseline => self.baseline.push(report),
        }
    }
}

impl BenchmarkArgs {
    pub(crate) fn run(mut self) -> Result<()> {
        self.validate()?;

        // Baseline samples run from another directory, so no path passed to a
        // benchmark binary may depend on the current one.
        self.output_dir =
            path::absolute(&self.output_dir).context("failed to resolve benchmark output dir")?;
        if let Some(baseline_dir) = self.baseline_dir.take() {
            self.baseline_dir = Some(
                path::absolute(&baseline_dir)
                    .context("failed to resolve benchmark baseline dir")?,
            );
        }
        if let Some(sa_key_file) = self.bigquery_sa_key_file.take() {
            self.bigquery_sa_key_file =
                Some(path::absolute(&sa_key_file).context("failed to resolve BigQuery key file")?);
        }

        check_command("psql")?;
        let runs_tpcc_streaming = self.runs_tpcc_streaming();
        let needs_tpcc_tables = self.needs_tpcc_tables();
        if (!self.skip_prepare && needs_tpcc_tables) || runs_tpcc_streaming {
            check_command("go-tpc")?;
        }

        fs::create_dir_all(self.report_dir(Checkout::Baseline))
            .context("failed to create benchmark output dir")?;

        let tpcc_threads =
            self.tpcc_threads.unwrap_or_else(|| recommended_threads(self.warehouses));
        let (threads, duration_seconds) = self.streaming_load(tpcc_threads);
        let pipeline_id_base = benchmark_pipeline_id_base()?;

        print_configuration(&[
            ("Database", format!("{}@{}:{}", self.database, self.host, self.port)),
            ("Warehouses", self.warehouses.to_string()),
            ("TPC-C preparation threads", tpcc_threads.to_string()),
            ("TPC-C streaming threads", threads.to_string()),
            ("TPC-C generator duration", format!("{duration_seconds}s")),
            ("Measured samples", self.samples.to_string()),
            ("Warmup samples", self.warmup_samples.to_string()),
            ("Pipeline id base", pipeline_id_base.to_string()),
            ("Destination", self.destination.as_arg().to_owned()),
            ("Memory backpressure", memory_backpressure_label(self.enable_memory_backpressure)),
            ("Memory budget ratio", format_decimal(f64::from(self.memory_budget_ratio), 2)),
            ("Output dir", self.output_dir.display().to_string()),
            (
                "Baseline dir",
                self.baseline_dir
                    .as_ref()
                    .map_or_else(|| "none".to_owned(), |dir| dir.display().to_string()),
            ),
        ]);

        print_phase("Benchmark database", "ensuring it exists");
        self.ensure_database()?;
        print_done("Benchmark database", "ready");

        if needs_tpcc_tables && !self.skip_prepare {
            print_phase("TPC-C data", "preparing or reusing tables");
            self.prepare_tpcc(tpcc_threads)?;
            print_done("TPC-C data", "ready");
        } else if needs_tpcc_tables {
            print_phase("TPC-C data", "checking existing tables");
            self.ensure_tpcc_tables_exist()?;
            print_done("TPC-C data", "existing tables are ready");
        } else {
            print_skip("TPC-C data", "selected benchmarks do not need it");
        }

        let selected_tables = self.validated_tpcc_tables()?;
        let table_ids = self.fetch_table_ids(&selected_tables)?;
        let mut table_copy_report = None;
        let mut table_streaming_report = None;

        if !self.skip_table_copy {
            print_phase("Table copy", "preparing publication and row counts");
            let expected_row_count = self.fetch_expected_row_count(&selected_tables)?;
            print_phase(
                "Table copy",
                &format!(
                    "copying {} rows from {} TPC-C tables",
                    format_integer(expected_row_count),
                    selected_tables.len()
                ),
            );

            table_copy_report = Some(self.run_samples(
                Workload::Copy { expected_rows: expected_row_count },
                &selected_tables,
                &table_ids,
                pipeline_id_base,
            )?);
            print_done("Table copy", "finished");
        } else {
            print_skip("Table copy", "disabled by flag");
        }

        if !self.skip_table_streaming {
            let warehouses =
                self.psql_query(&self.database, "select count(*) from public.warehouse")?;
            if warehouses.trim().parse::<u64>()? != u64::from(self.warehouses) {
                bail!(
                    "TPC-C warehouse count differs from --warehouses; use matching prepared data \
                     or --force-prepare"
                );
            }
            print_phase("Table streaming", "preparing benchmark");
            table_streaming_report = Some(self.run_samples(
                Workload::Streaming { threads, duration_seconds },
                &selected_tables,
                &table_ids,
                pipeline_id_base,
            )?);
            print_done("Table streaming", "finished");
        } else {
            print_skip("Table streaming", "disabled by flag");
        }

        print_combined_summary(table_copy_report.as_ref(), table_streaming_report.as_ref());

        if self.baseline_dir.is_some() {
            print_done(
                "Baseline",
                &format!(
                    "compare with `cargo x benchmark-compare --previous-dir {} --current-dir {}`",
                    self.report_dir(Checkout::Baseline).display(),
                    self.output_dir.display()
                ),
            );
        }

        Ok(())
    }

    fn validate(&self) -> Result<()> {
        if self.tpcc_threads == Some(0) {
            bail!("--tpcc-threads must be greater than 0");
        }

        if self.warehouses == 0 {
            bail!("--warehouses must be greater than 0");
        }

        if self.skip_table_copy && self.skip_table_streaming {
            bail!("at least one benchmark must run");
        }

        if self.samples == 0 {
            bail!("--samples must be greater than 0");
        }

        if self.baseline_dir.is_some() && !self.samples.is_multiple_of(2) {
            bail!(
                "--samples must be even with --baseline-dir, so each checkout runs first equally \
                 often"
            );
        }

        if let Some(baseline_dir) = &self.baseline_dir {
            if !baseline_dir.join("Cargo.toml").is_file() {
                bail!(
                    "--baseline-dir must be a checkout of this repository: {}",
                    baseline_dir.display()
                );
            }
            let manifest =
                fs::read_to_string(baseline_dir.join("crates/etl-benchmarks/Cargo.toml"))
                    .context("failed to read the baseline benchmark manifest")?;
            self.destination.validate_baseline(&manifest)?;
        }

        if self.streaming_drain_quiet_ms == 0 {
            bail!("--streaming-drain-quiet-ms must be greater than 0");
        }

        if let Some(duration_seconds) = self.streaming_duration_seconds
            && duration_seconds == 0
        {
            bail!("--streaming-duration-seconds must be greater than 0");
        }

        if matches!(self.destination, Destination::BigQuery) {
            if self
                .bigquery_project_id
                .as_deref()
                .is_none_or(|project_id| project_id.trim().is_empty())
            {
                bail!("--bigquery-project-id is required for --destination bigquery");
            }

            let Some(sa_key_file) = &self.bigquery_sa_key_file else {
                bail!("--bigquery-sa-key-file is required for --destination bigquery");
            };

            if !sa_key_file.is_file() {
                bail!(
                    "BigQuery service account key file does not exist: {}",
                    sa_key_file.display()
                );
            }
        }

        if matches!(self.destination, Destination::ClickHouse) {
            if self.clickhouse_url.as_deref().is_none_or(|u| u.trim().is_empty()) {
                bail!("--clickhouse-url is required for --destination clickhouse");
            }

            if self.clickhouse_user.as_deref().is_none_or(|u| u.trim().is_empty()) {
                bail!("--clickhouse-user is required for --destination clickhouse");
            }

            if self.clickhouse_database.as_deref().is_none_or(|d| d.trim().is_empty()) {
                bail!("--clickhouse-database is required for --destination clickhouse");
            }
        }

        if matches!(self.destination, Destination::Snowflake) {
            let connection = std::env::var(BENCH_SNOWFLAKE_CONNECTION_ENV).ok();
            if connection.as_deref().is_none_or(|connection| connection.trim().is_empty()) {
                bail!("{BENCH_SNOWFLAKE_CONNECTION_ENV} is required for --destination snowflake");
            }
        }

        Ok(())
    }

    fn ensure_database(&self) -> Result<()> {
        let exists = self.psql_query(
            "postgres",
            &format!("select 1 from pg_database where datname = {}", quote_literal(&self.database)),
        )?;

        if exists.trim() == "1" {
            return Ok(());
        }

        self.psql_status(
            "postgres",
            &format!("create database {}", quote_identifier(&self.database)),
        )
        .context("failed to create benchmark database")
    }

    fn prepare_tpcc(&self, threads: u16) -> Result<()> {
        if self.force_prepare {
            self.drop_tpcc_tables()?;
        }

        if self.tpcc_tables_exist()? {
            print_skip("TPC-C data", "tables already exist");
            return Ok(());
        }

        print_phase(
            "TPC-C data",
            &format!("loading {} warehouses with {threads} threads", self.warehouses),
        );

        let output = Command::new("go-tpc")
            .args(["tpcc", "--warehouses", &self.warehouses.to_string(), "prepare"])
            .args(["-d", "postgres"])
            .args(["-U", &self.username])
            .args(["-p", &self.password])
            .args(["-D", &self.database])
            .args(["-H", &self.host])
            .args(["-P", &self.port.to_string()])
            .args(["--conn-params", "sslmode=disable"])
            .args(["-T", &threads.to_string()])
            .arg("--no-check")
            .output()
            .context("failed to run go-tpc")?;

        if !output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            if !stdout.trim().is_empty() {
                eprintln!("go-tpc prepare stdout:");
                eprint!("{stdout}");
            }
            if !stderr.trim().is_empty() {
                eprintln!("go-tpc prepare stderr:");
                eprint!("{stderr}");
            }
            bail!("go-tpc prepare failed");
        }

        Ok(())
    }

    fn drop_tpcc_tables(&self) -> Result<()> {
        self.psql_status(
            &self.database,
            "drop table if exists customer, district, history, item, new_order, order_line, \
             orders, stock, warehouse cascade",
        )
        .context("failed to drop existing TPC-C tables")
    }

    fn tpcc_tables_exist(&self) -> Result<bool> {
        let tables = self.validated_tpcc_tables()?;
        self.tpcc_tables_exist_for(&tables)
    }

    fn tpcc_tables_exist_for(&self, tables: &[String]) -> Result<bool> {
        let names = tables.iter().map(|table| quote_literal(table)).collect::<Vec<_>>().join(",");
        let count = self.psql_query(
            &self.database,
            &format!(
                "select count(*) from pg_catalog.pg_tables where schemaname = 'public' and \
                 tablename in ({names})"
            ),
        )?;
        Ok(count.trim().parse::<usize>()? == tables.len())
    }

    fn ensure_tpcc_tables_exist(&self) -> Result<()> {
        let tables = self.validated_tpcc_tables()?;
        if self.tpcc_tables_exist_for(&tables)? {
            return Ok(());
        }

        bail!(
            "TPC-C tables are missing in database '{}'; rerun without --skip-prepare or pass \
             --force-prepare",
            self.database
        )
    }

    fn validated_tpcc_tables(&self) -> Result<Vec<String>> {
        let mut tables = Vec::with_capacity(self.tpcc_tables.len());
        for table in &self.tpcc_tables {
            if tables.contains(table) {
                bail!("duplicate TPC-C table '{table}'");
            }
            match table.as_str() {
                "customer" | "district" | "item" | "new_order" | "order_line" | "orders"
                | "stock" | "warehouse" => tables.push(table.clone()),
                _ => bail!(
                    "unsupported TPC-C table '{table}'; supported tables are {DEFAULT_TPCC_TABLES}"
                ),
            }
        }

        Ok(tables)
    }

    fn fetch_table_ids(&self, tables: &[String]) -> Result<String> {
        let names = tables.iter().map(|table| quote_literal(table)).collect::<Vec<_>>().join(",");
        let table_ids = self.psql_query(
            &self.database,
            &format!(
                "select string_agg(c.oid::text, ',' order by c.relname) from pg_class c join \
                 pg_namespace n on n.oid = c.relnamespace where n.nspname = 'public' and \
                 c.relname in ({names}) and c.relkind = 'r'"
            ),
        )?;
        let table_ids = table_ids.trim().to_owned();
        if table_ids.is_empty() || table_ids.split(',').count() != tables.len() {
            bail!("could not resolve all selected TPC-C table IDs");
        }

        Ok(table_ids)
    }

    fn fetch_expected_row_count(&self, tables: &[String]) -> Result<u64> {
        let query = tables
            .iter()
            .map(|table| format!("(select count(*) from {})", quote_identifier(table)))
            .collect::<Vec<_>>()
            .join(" + ");
        let count = self.psql_query(&self.database, &format!("select {query}"))?;

        Ok(count.trim().parse()?)
    }

    /// All samples use the same source schema, tuning and ordering. Streaming
    /// mutates TPC-C, so each streaming sample runs against its own clone.
    fn run_samples(
        &self,
        workload: Workload,
        tables: &[String],
        table_ids: &str,
        pipeline_id_base: u64,
    ) -> Result<Value> {
        let (binary, offset) = match workload {
            Workload::Copy { .. } => ("table_copy", 0),
            Workload::Streaming { .. } => ("table_streaming", 1),
        };
        let table_list = tables
            .iter()
            .map(|name| quote_identifier(name).into_owned())
            .collect::<Vec<_>>()
            .join(", ");
        let mut measured = SampleReports::default();
        for index in 0..self.total_sample_count() {
            for &checkout in self.sample_checkouts(index) {
                let pipeline_id = sample_pipeline_id(
                    pipeline_id_base,
                    offset,
                    self.sample_run_index(checkout, index),
                )?;
                let publication = format!("bench_pub_{pipeline_id}");
                let report_path = self.sample_report_path(binary, checkout, index + 1);
                let label = self.sample_label(checkout, index);
                print_phase(binary, &format!("{label} running"));

                let run = |database: &str| {
                    let mut args =
                        vec!["--log-target".to_owned(), "terminal".to_owned(), "run".to_owned()];
                    self.push_common_benchmark_args(database, &mut args);
                    self.push_tuning_args(&mut args);
                    args.extend([
                        "--report-path".to_owned(),
                        report_path.display().to_string(),
                        "--pipeline-id".to_owned(),
                        pipeline_id.clone(),
                        "--publication-name".to_owned(),
                        publication.clone(),
                        "--table-ids".to_owned(),
                        table_ids.to_owned(),
                    ]);
                    self.push_workload_args(&mut args, workload, index, checkout);

                    let name = quote_identifier(&publication);
                    self.psql_status(
                        database,
                        &format!("create publication {name} for table {table_list}"),
                    )
                    .context("failed to create benchmark publication")?;
                    let result =
                        self.run_sample(binary, checkout, &pipeline_id, args, &report_path);
                    // The temporary streaming database owns its publication.
                    if matches!(workload, Workload::Copy { .. })
                        && self
                            .psql_status(database, &format!("drop publication if exists {name}"))
                            .is_err()
                    {
                        eprintln!("warning: failed to remove benchmark publication");
                    }
                    result
                };

                let report = match workload {
                    Workload::Copy { .. } => run(&self.database)?,
                    Workload::Streaming { .. } => self.with_sample_database(
                        &format!("bench_streaming_{pipeline_id}"),
                        Some(&self.database),
                        run,
                    )?,
                };
                remove_sample_report(&report_path)?;
                print_sample_result(binary, &label, &report);
                if self.is_warmup_sample(index) {
                    print_skip(binary, &format!("{label} discarded as warmup"));
                } else {
                    measured.push(checkout, report);
                }
            }
        }
        self.write_aggregate_reports(binary, &measured)
    }

    /// PostgreSQL clones preserve the table OIDs used by ETL. Create-only
    /// setup ensures cleanup cannot drop a pre-existing database on collision.
    fn with_sample_database(
        &self,
        database: &str,
        template: Option<&str>,
        run: impl FnOnce(&str) -> Result<Value>,
    ) -> Result<Value> {
        let name = quote_identifier(database);
        let source =
            template.map(|db| format!(" template {}", quote_identifier(db))).unwrap_or_default();
        let control = if template == Some("postgres") { "template1" } else { "postgres" };
        self.psql_status(control, &format!("create database {name}{source}")).context(
            "failed to create sample database; close other connections to the TPC-C template",
        )?;
        let result = run(database);
        if self.psql_status(control, &format!("drop database {name}")).is_err() {
            eprintln!("warning: failed to remove sample database {database}");
        }
        result
    }

    fn total_sample_count(&self) -> usize {
        usize::from(self.samples) + usize::from(self.warmup_samples)
    }

    fn is_warmup_sample(&self, sample_idx: usize) -> bool {
        sample_idx < usize::from(self.warmup_samples)
    }

    fn sample_label(&self, checkout: Checkout, sample_idx: usize) -> String {
        let prefix = match checkout {
            Checkout::Candidate => "",
            Checkout::Baseline => "baseline ",
        };
        let warmups = usize::from(self.warmup_samples);
        if sample_idx < warmups {
            format!("{prefix}warmup {}/{}", sample_idx + 1, warmups)
        } else {
            format!("{prefix}sample {}/{}", sample_idx + 1 - warmups, self.samples)
        }
    }

    fn sample_report_path(
        &self,
        benchmark: &str,
        checkout: Checkout,
        sample_number: usize,
    ) -> PathBuf {
        self.report_dir(checkout).join(format!(".{benchmark}_sample_{sample_number}.json"))
    }

    /// Returns the checkouts one sample runs, in order.
    ///
    /// With a baseline, the order alternates between samples so that neither
    /// checkout always runs first on warmer caches or larger tables. Measured
    /// samples alternate from their own start, so with an even sample count
    /// each checkout runs first equally often whatever the warmup count.
    fn sample_checkouts(&self, sample_idx: usize) -> &'static [Checkout] {
        let warmups = usize::from(self.warmup_samples);
        let position = sample_idx.checked_sub(warmups).unwrap_or(sample_idx);

        if self.baseline_dir.is_none() {
            &[Checkout::Candidate]
        } else if position.is_multiple_of(2) {
            &[Checkout::Baseline, Checkout::Candidate]
        } else {
            &[Checkout::Candidate, Checkout::Baseline]
        }
    }

    /// Returns an index unique to one checkout's run of one sample, used to
    /// derive its pipeline ID.
    fn sample_run_index(&self, checkout: Checkout, sample_idx: usize) -> usize {
        match checkout {
            Checkout::Candidate => sample_idx,
            Checkout::Baseline => sample_idx + self.total_sample_count(),
        }
    }

    /// Returns the directory a checkout's benchmark binaries run from, or
    /// `None` for the current directory.
    fn checkout_dir(&self, checkout: Checkout) -> Option<&Path> {
        match checkout {
            Checkout::Candidate => None,
            Checkout::Baseline => self.baseline_dir.as_deref(),
        }
    }

    /// Returns the directory a checkout's reports are written to.
    fn report_dir(&self, checkout: Checkout) -> PathBuf {
        match checkout {
            Checkout::Candidate => self.output_dir.clone(),
            Checkout::Baseline if self.baseline_dir.is_some() => self.output_dir.join("baseline"),
            Checkout::Baseline => self.output_dir.clone(),
        }
    }

    /// Aggregates and writes the measured samples of one benchmark, and
    /// returns the candidate's aggregate.
    fn write_aggregate_reports(&self, benchmark: &str, reports: &SampleReports) -> Result<Value> {
        let sample_count = usize::from(self.samples);
        let warmup_sample_count = usize::from(self.warmup_samples);

        if self.baseline_dir.is_some() {
            let baseline =
                aggregate_reports(benchmark, sample_count, warmup_sample_count, &reports.baseline)?;
            let report_path = self.report_dir(Checkout::Baseline).join(format!("{benchmark}.json"));
            write_json_report(&baseline, &report_path)?;
            print_done("Report", &format!("wrote baseline {}", report_path.display()));
        }

        let aggregate =
            aggregate_reports(benchmark, sample_count, warmup_sample_count, &reports.candidate)?;
        let report_path = self.report_dir(Checkout::Candidate).join(format!("{benchmark}.json"));
        write_json_report(&aggregate, &report_path)?;
        print_benchmark_report(benchmark, &aggregate);
        print_done("Report", &format!("wrote {}", report_path.display()));

        Ok(aggregate)
    }

    /// DuckLake commits small batches of mixed mutations to the catalog. Bound
    /// the backlog without slowing down preparation or changing ETL batching.
    fn streaming_load(&self, prepare_threads: u16) -> (u16, u64) {
        let (threads, seconds) = match self.destination {
            Destination::DuckLake => (1, 2),
            _ => (prepare_threads, DEFAULT_STREAMING_DURATION_SECONDS),
        };
        (self.tpcc_threads.unwrap_or(threads), self.streaming_duration_seconds.unwrap_or(seconds))
    }

    fn push_workload_args(
        &self,
        args: &mut Vec<String>,
        workload: Workload,
        index: usize,
        checkout: Checkout,
    ) {
        match workload {
            Workload::Copy { expected_rows } => {
                args.extend(["--expected-row-count".to_owned(), expected_rows.to_string()]);
                if matches!(self.destination, Destination::BigQuery | Destination::Snowflake)
                    && self.cleanup_stale
                    && index == 0
                    && checkout == Checkout::Candidate
                {
                    args.push("--cleanup-stale".to_owned());
                }
            }
            Workload::Streaming { threads, duration_seconds } => args.extend([
                "--tpcc-warehouses".to_owned(),
                self.warehouses.to_string(),
                "--tpcc-threads".to_owned(),
                threads.to_string(),
                "--drain-quiet-ms".to_owned(),
                self.streaming_drain_quiet_ms.to_string(),
                "--duration-seconds".to_owned(),
                duration_seconds.to_string(),
            ]),
        }
    }

    fn push_common_benchmark_args(&self, database: &str, args: &mut Vec<String>) {
        args.extend([
            "--host".to_owned(),
            self.host.clone(),
            "--port".to_owned(),
            self.port.to_string(),
            "--database".to_owned(),
            database.to_owned(),
            "--username".to_owned(),
            self.username.clone(),
            "--password".to_owned(),
            self.password.clone(),
        ]);
    }

    fn push_tuning_args(&self, args: &mut Vec<String>) {
        args.extend([
            "--batch-max-fill-ms".to_owned(),
            self.batch_max_fill_ms.to_string(),
            "--memory-budget-ratio".to_owned(),
            self.memory_budget_ratio.to_string(),
            "--max-table-sync-workers".to_owned(),
            self.max_table_sync_workers.to_string(),
            "--max-copy-connections-per-table".to_owned(),
            self.max_copy_connections_per_table.to_string(),
        ]);

        if !self.enable_memory_backpressure {
            args.push("--disable-memory-backpressure".to_owned());
        }
    }

    fn run_sample(
        &self,
        binary: &str,
        checkout: Checkout,
        pipeline_id: &str,
        mut args: Vec<String>,
        report_path: &Path,
    ) -> Result<Value> {
        self.push_destination_args(&mut args);
        let run = |args: &[String]| {
            run_benchmark_binary(
                binary,
                self.destination,
                args,
                report_path,
                self.checkout_dir(checkout),
            )
        };
        if !matches!(self.destination, Destination::DuckLake) {
            return run(&args);
        }

        // A catalog remembers its data path and replay state. Isolate warmups,
        // measured samples and baselines, even when they share the source
        // server.
        let catalog = format!("bench_ducklake_{pipeline_id}");
        let data = tempfile::tempdir().context("failed to create DuckLake data directory")?;
        let data_url = Url::from_directory_path(data.path())
            .map_err(|()| anyhow::anyhow!("invalid DuckLake data directory"))?;
        args.extend([
            "--ducklake-catalog-url".to_owned(),
            self.ducklake_catalog_url(&catalog)?.into(),
            "--ducklake-data-path".to_owned(),
            data_url.into(),
        ]);

        let result = self.with_sample_database(&catalog, None, |_| run(&args));
        if data.close().is_err() {
            eprintln!("warning: failed to remove DuckLake data directory");
        }
        result
    }

    fn ducklake_catalog_url(&self, catalog: &str) -> Result<Url> {
        let mut url = Url::parse("postgres://localhost")?;
        url.set_host(Some(&self.host)).context("invalid catalog host")?;
        url.set_port(Some(self.port)).map_err(|()| anyhow::anyhow!("invalid catalog port"))?;
        url.set_username(&self.username).map_err(|()| anyhow::anyhow!("invalid catalog user"))?;
        url.set_password(Some(&self.password))
            .map_err(|()| anyhow::anyhow!("invalid catalog password"))?;
        url.set_path(catalog);
        Ok(url)
    }

    /// Appends command-line arguments for the selected benchmark destination.
    fn push_destination_args(&self, args: &mut Vec<String>) {
        args.extend(["--destination".to_owned(), self.destination.as_arg().to_owned()]);

        match self.destination {
            Destination::BigQuery => {
                if let Some(project_id) = &self.bigquery_project_id {
                    args.extend(["--bigquery-project-id".to_owned(), project_id.clone()]);
                }

                if let Some(sa_key_file) = &self.bigquery_sa_key_file {
                    args.extend([
                        "--bigquery-sa-key-file".to_owned(),
                        sa_key_file.display().to_string(),
                    ]);
                }
            }
            Destination::ClickHouse => {
                if let Some(url) = &self.clickhouse_url {
                    args.extend(["--clickhouse-url".to_owned(), url.clone()]);
                }

                if let Some(user) = &self.clickhouse_user {
                    args.extend(["--clickhouse-user".to_owned(), user.clone()]);
                }

                if let Some(password) = &self.clickhouse_password {
                    args.extend(["--clickhouse-password".to_owned(), password.clone()]);
                }

                if let Some(database) = &self.clickhouse_database {
                    args.extend(["--clickhouse-database".to_owned(), database.clone()]);
                }
            }
            Destination::DuckLake | Destination::Snowflake | Destination::Null => {}
        }
    }

    fn psql_query(&self, database: &str, sql: &str) -> Result<String> {
        let output = self.psql_output(database, sql)?;
        if !output.status.success() {
            bail!("psql query failed: {}", String::from_utf8_lossy(&output.stderr).trim());
        }

        Ok(String::from_utf8(output.stdout)?)
    }

    fn psql_status(&self, database: &str, sql: &str) -> Result<()> {
        let output = self.psql_output(database, sql)?;
        if !output.status.success() {
            bail!("psql command failed: {}", String::from_utf8_lossy(&output.stderr).trim());
        }

        Ok(())
    }

    fn psql_output(&self, database: &str, sql: &str) -> Result<Output> {
        let mut command = Command::new("psql");
        command
            .arg("-X")
            .args(["-v", "ON_ERROR_STOP=1"])
            .args(["-h", &self.host])
            .args(["-U", &self.username])
            .args(["-p", &self.port.to_string()])
            .args(["-d", database])
            .args(["-tAc", sql])
            .env("PGPASSWORD", &self.password);

        command.output().context("failed to run psql")
    }

    fn runs_tpcc_streaming(&self) -> bool {
        !self.skip_table_streaming
    }

    fn needs_tpcc_tables(&self) -> bool {
        !self.skip_table_copy || self.runs_tpcc_streaming()
    }
}

impl Destination {
    /// Earlier revisions support only the original CI matrix. In particular,
    /// their BigQuery CLI requires a caller-owned dataset.
    fn validate_baseline(self, manifest: &str) -> Result<()> {
        let manifest: toml::Table =
            manifest.parse().context("invalid baseline benchmark manifest")?;
        let destinations = manifest
            .get("package")
            .and_then(|package| package.get("metadata"))
            .and_then(|metadata| metadata.get("ci-destinations"))
            .and_then(toml::Value::as_array);
        let supported = match destinations {
            Some(names) => names.iter().any(|name| name.as_str() == Some(self.as_arg())),
            None => matches!(self, Self::Null | Self::ClickHouse | Self::Snowflake),
        };
        if !supported {
            bail!(
                "The baseline does not support the current {} benchmark CLI. Choose a newer \
                 revision for --baseline-dir.",
                self.as_arg()
            );
        }
        Ok(())
    }

    fn as_arg(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::BigQuery => "bigquery",
            Self::ClickHouse => "clickhouse",
            Self::DuckLake => "ducklake",
            Self::Snowflake => "snowflake",
        }
    }
}

fn recommended_threads(warehouses: u16) -> u16 {
    let warehouse_threads =
        usize::from(warehouses).saturating_mul(DEFAULT_TPCC_THREADS_PER_WAREHOUSE);
    let cpu_threads = std::thread::available_parallelism()
        .map_or(DEFAULT_TPCC_MIN_THREADS, |parallelism| {
            parallelism.get().saturating_mul(DEFAULT_TPCC_THREADS_PER_CPU)
        });
    warehouse_threads.max(cpu_threads).clamp(DEFAULT_TPCC_MIN_THREADS, DEFAULT_TPCC_MAX_THREADS)
        as u16
}

fn memory_backpressure_label(enabled: bool) -> String {
    if enabled {
        format!(
            "enabled (activate {:.0}%, resume {:.0}%)",
            MEMORY_BACKPRESSURE_ACTIVATE_THRESHOLD * 100.0,
            MEMORY_BACKPRESSURE_RESUME_THRESHOLD * 100.0
        )
    } else {
        "disabled".to_owned()
    }
}

fn benchmark_pipeline_id_base() -> Result<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system clock is before Unix epoch")?
        .as_micros()
        .try_into()
        .context("current timestamp does not fit in a pipeline id")
}

fn check_command(command: &str) -> Result<()> {
    let mut cmd = Command::new(command);
    if command == "go-tpc" {
        cmd.arg("version");
    } else {
        cmd.arg("--version");
    }

    let status = cmd.stdout(Stdio::null()).stderr(Stdio::null()).status();

    if status.is_ok_and(|status| status.success()) {
        return Ok(());
    }

    bail!("required command '{command}' was not found")
}

fn sample_pipeline_id(base: u64, benchmark_offset: u64, sample_idx: usize) -> Result<String> {
    let sample_offset = u64::try_from(sample_idx)
        .context("benchmark sample index does not fit in pipeline id")?
        .checked_mul(2)
        .context("benchmark sample pipeline id overflow")?;
    base.checked_add(sample_offset)
        .and_then(|id| id.checked_add(benchmark_offset))
        .map(|id| id.to_string())
        .context("benchmark pipeline id overflow")
}

fn remove_sample_report(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("failed to remove {}", path.display())),
    }
}

fn write_json_report(report: &Value, path: &Path) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create report directory {}", parent.display()))?;
    }

    let json = serde_json::to_string_pretty(report)?;
    fs::write(path, format!("{json}\n"))
        .with_context(|| format!("failed to write benchmark report to {}", path.display()))
}

fn aggregate_reports(
    benchmark: &str,
    sample_count: usize,
    warmup_sample_count: usize,
    reports: &[Value],
) -> Result<Value> {
    if reports.is_empty() || reports.len() != sample_count {
        bail!("expected {sample_count} measured samples for {benchmark}, got {}", reports.len());
    }
    for key in super::benchmark_compare::CONFIG_KEYS {
        if reports.iter().any(|report| report.get(*key) != reports[0].get(*key)) {
            bail!("inconsistent {key} across {benchmark} samples");
        }
    }

    let primary_metric = primary_metric_key(benchmark);
    if let Some(key) = primary_metric
        && reports
            .iter()
            .any(|report| !report[key].as_f64().is_some_and(|rate| rate.is_finite() && rate > 0.0))
    {
        bail!("missing or invalid {key} in a measured {benchmark} sample");
    }
    let base_report = primary_metric
        .and_then(|key| median_report_by_metric(reports, key))
        .unwrap_or(&reports[reports.len() / 2]);
    let mut aggregate = aggregate_value(base_report, reports);
    let Some(object) = aggregate.as_object_mut() else {
        bail!("benchmark report is not a JSON object");
    };

    object.insert("sample_count".to_owned(), Value::Number(Number::from(sample_count as u64)));
    object.insert(
        "warmup_sample_count".to_owned(),
        Value::Number(Number::from(warmup_sample_count as u64)),
    );
    object.insert("aggregation".to_owned(), Value::String("median".to_owned()));
    object.insert("sample_summary".to_owned(), sample_summary(reports));
    Ok(aggregate)
}

fn aggregate_value(base: &Value, reports: &[Value]) -> Value {
    match base {
        Value::Object(base_object) => {
            let mut object = Map::new();
            for (key, value) in base_object {
                let values = reports
                    .iter()
                    .filter_map(|report| report.as_object()?.get(key))
                    .collect::<Vec<_>>();
                if values.len() == reports.len() {
                    object.insert(key.clone(), aggregate_field(value, &values));
                }
            }
            Value::Object(object)
        }
        value => value.clone(),
    }
}

fn aggregate_field(base: &Value, values: &[&Value]) -> Value {
    if let Some(numbers) = numeric_values(values) {
        return json_number(median(numbers));
    }

    // Never present a single sample's optional measurement as the median.
    if values.iter().any(|value| value.is_null()) {
        return Value::Null;
    }
    if matches!(base, Value::Object(_)) && values.iter().all(|value| value.is_object()) {
        let owned_values = values.iter().map(|value| (*value).clone()).collect::<Vec<_>>();
        return aggregate_value(base, &owned_values);
    }

    base.clone()
}

fn sample_summary(reports: &[Value]) -> Value {
    let mut summary = Map::new();
    let Some(base_object) = reports.first().and_then(Value::as_object) else {
        return Value::Object(summary);
    };

    for key in base_object.keys() {
        let values =
            reports.iter().filter_map(|report| report.as_object()?.get(key)).collect::<Vec<_>>();
        if values.len() != reports.len() {
            continue;
        }
        let Some(numbers) = numeric_values(&values) else {
            continue;
        };
        if numbers.is_empty() {
            continue;
        }

        let min = numbers.iter().copied().fold(f64::INFINITY, f64::min);
        let max = numbers.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let values = numbers.iter().copied().map(json_number).collect();
        let median = median(numbers);
        let spread_pct = if min > 0.0 { ((max - min) / min) * 100.0 } else { 0.0 };
        summary.insert(
            key.clone(),
            Value::Object(Map::from_iter([
                ("min".to_owned(), json_number(min)),
                ("median".to_owned(), json_number(median)),
                ("max".to_owned(), json_number(max)),
                ("spread_pct".to_owned(), json_number(spread_pct)),
                // In sample order, so two reports from one comparison can be
                // paired sample by sample.
                ("values".to_owned(), Value::Array(values)),
            ])),
        );
    }

    Value::Object(summary)
}

fn numeric_values(values: &[&Value]) -> Option<Vec<f64>> {
    values.iter().map(|value| value.as_f64()).collect()
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    if values.len().is_multiple_of(2) { (values[mid - 1] + values[mid]) / 2.0 } else { values[mid] }
}

fn median_report_by_metric<'a>(reports: &'a [Value], key: &str) -> Option<&'a Value> {
    let mut indexed_values = reports
        .iter()
        .enumerate()
        .filter_map(|(idx, report)| Some((idx, report.get(key)?.as_f64()?)))
        .collect::<Vec<_>>();
    if indexed_values.len() != reports.len() {
        return None;
    }

    indexed_values.sort_by(|(_, left), (_, right)| left.total_cmp(right));
    Some(&reports[indexed_values[indexed_values.len() / 2].0])
}

fn json_number(value: f64) -> Value {
    if value.is_finite() && value.fract() == 0.0 && value >= 0.0 && value <= u64::MAX as f64 {
        Value::Number(Number::from(value as u64))
    } else {
        Value::Number(Number::from_f64(value).unwrap_or_else(|| Number::from(0)))
    }
}

fn primary_metric_key(benchmark: &str) -> Option<&'static str> {
    match benchmark {
        "table_copy" => Some("rows_per_second"),
        "table_streaming" => Some("end_to_end_with_shutdown_events_per_second"),
        _ => None,
    }
}

fn print_sample_result(benchmark: &str, sample_label: &str, report: &Value) {
    match benchmark {
        "table_copy" => {
            let throughput = report_number(report, "rows_per_second").map_or_else(
                || "-".to_owned(),
                |value| format!("{} rows/s", format_decimal(value, 2)),
            );
            let total = report_number(report, "total_ms")
                .map_or_else(|| "-".to_owned(), format_milliseconds);
            print_done("Table copy", &format!("{sample_label} {throughput}, total {total}"));
        }
        "table_streaming" => {
            let throughput = report_number(report, "end_to_end_with_shutdown_events_per_second")
                .map_or_else(
                    || "-".to_owned(),
                    |value| format!("{} events/s", format_decimal(value, 2)),
                );
            let produced = report_number(report, "produced_events").map_or_else(
                || "-".to_owned(),
                |value| format!("{} events", format_integer(value as u64)),
            );
            let total = report_number(report, "total_ms")
                .map_or_else(|| "-".to_owned(), format_milliseconds);
            print_done(
                "Table streaming",
                &format!("{sample_label} {throughput}, {produced}, total {total}"),
            );
        }
        _ => {}
    }
}

fn print_configuration(rows: &[(&str, String)]) {
    print_stderr_table("Benchmark configuration", "Setting", "Value", rows);
    eprintln!();
}

fn print_phase(name: &str, message: &str) {
    let color = stderr_color_enabled();
    eprintln!(
        "{} {} {}",
        paint(color, "36;1", "[run]"),
        paint(color, "1", name),
        paint(color, "2", message)
    );
}

fn print_done(name: &str, message: &str) {
    let color = stderr_color_enabled();
    eprintln!("{} {} {}", paint(color, "32;1", "[ok] "), paint(color, "1", name), message);
}

fn print_skip(name: &str, message: &str) {
    let color = stderr_color_enabled();
    eprintln!("{} {} {}", paint(color, "33;1", "[skip]"), paint(color, "1", name), message);
}

fn print_stderr_table(title: &str, left_header: &str, right_header: &str, rows: &[(&str, String)]) {
    let color = stderr_color_enabled();
    eprintln!("{}", paint(color, "36;1", title));
    for line in table_lines(left_header, right_header, rows) {
        eprintln!("{line}");
    }
}

fn print_stdout_table(title: &str, left_header: &str, right_header: &str, rows: &[(&str, String)]) {
    let color = stdout_color_enabled();
    println!();
    println!("{}", paint(color, "36;1", title));
    for line in table_lines(left_header, right_header, rows) {
        println!("{line}");
    }
    println!();
}

fn table_lines(left_header: &str, right_header: &str, rows: &[(&str, String)]) -> Vec<String> {
    let left_width = rows
        .iter()
        .map(|(label, _)| label.len())
        .chain(std::iter::once(left_header.len()))
        .max()
        .unwrap_or(left_header.len());
    let right_width = rows
        .iter()
        .map(|(_, value)| value.len())
        .chain(std::iter::once(right_header.len()))
        .max()
        .unwrap_or(right_header.len());
    let border = format!(
        "+-{:-<left_width$}-+-{:-<right_width$}-+",
        "",
        "",
        left_width = left_width,
        right_width = right_width
    );

    let mut lines = Vec::with_capacity(rows.len() + 4);
    lines.push(border.clone());
    lines.push(format!("| {left_header:<left_width$} | {right_header:<right_width$} |"));
    lines.push(border.clone());
    for (label, value) in rows {
        lines.push(format!("| {label:<left_width$} | {value:<right_width$} |"));
    }
    lines.push(border);
    lines
}

fn stdout_color_enabled() -> bool {
    io::stdout().is_terminal() && color_allowed()
}

fn stderr_color_enabled() -> bool {
    io::stderr().is_terminal() && color_allowed()
}

fn color_allowed() -> bool {
    std::env::var_os("NO_COLOR").is_none()
        && std::env::var("TERM").map_or(true, |term| term != "dumb")
}

fn paint(enabled: bool, code: &str, text: &str) -> String {
    if enabled { format!("\x1b[{code}m{text}\x1b[0m") } else { text.to_owned() }
}

fn run_benchmark_binary(
    binary_name: &str,
    destination: Destination,
    binary_args: &[String],
    report_path: &Path,
    workspace_dir: Option<&Path>,
) -> Result<Value> {
    let mut command = Command::new("cargo");
    if let Some(workspace_dir) = workspace_dir {
        command.current_dir(workspace_dir);
    }
    command.args(["run", "--locked", "--quiet", "-p", "etl-benchmarks", "--release"]);
    if !matches!(destination, Destination::Null) {
        command.args(["--features", destination.as_arg()]);
    }
    command.args(["--bin", binary_name, "--"]).args(binary_args);

    print_phase(
        "Runner",
        &format!("{binary_name} benchmark running; detailed replicator logs are hidden"),
    );
    let output =
        command.output().with_context(|| format!("failed to run benchmark {binary_name}"))?;

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    if !output.status.success() {
        if !stdout.trim().is_empty() {
            eprintln!("{binary_name} stdout:");
            eprint!("{stdout}");
        }
        if !stderr.trim().is_empty() {
            eprintln!("{binary_name} stderr:");
            eprint!("{stderr}");
        }
        io::stderr().flush().context("failed to flush benchmark failure output")?;
        bail!("benchmark {binary_name} failed");
    }

    // Successful samples suppress replicator logs. Surface only the fixed
    // cleanup warning, never raw provider diagnostics.
    if stderr.lines().any(|line| line == "warning: benchmark cleanup failed") {
        eprintln!("warning: benchmark cleanup failed for {binary_name}");
    }
    let report = read_report(report_path)
        .with_context(|| format!("benchmark {binary_name} did not write a valid report"))?;
    Ok(report)
}

fn read_report(path: &Path) -> Result<Value> {
    let json = fs::read_to_string(path)
        .with_context(|| format!("failed to read benchmark report {}", path.display()))?;
    serde_json::from_str(&json)
        .with_context(|| format!("failed to parse benchmark report {}", path.display()))
}

fn print_benchmark_report(binary_name: &str, report: &Value) {
    match binary_name {
        "table_copy" => {
            print_stdout_table(
                "Table copy results",
                "Metric",
                "Value",
                &report_rows(
                    report,
                    &[
                        ("Rows copied", "copied_rows"),
                        ("Rows/s", "rows_per_second"),
                        ("Decoded MiB", "estimated_copied_mib"),
                        ("Decoded MiB/s", "estimated_mib_per_second"),
                        ("CPU µs/row", "copy_cpu_micros_per_row"),
                        ("Copy wait ms", "copy_wait_ms"),
                        ("Total ms", "total_ms"),
                    ],
                ),
            );
        }
        "table_streaming" => {
            print_stdout_table(
                "Table streaming results",
                "Metric",
                "Value",
                &report_rows(
                    report,
                    &[
                        ("Workload", "workload"),
                        ("Produced events", "produced_events"),
                        ("Observed CDC events", "observed_cdc_events"),
                        ("Events/s", "end_to_end_with_shutdown_events_per_second"),
                        ("Decoded MiB/s", "end_to_end_with_shutdown_estimated_mib_per_second"),
                        ("CPU µs/event", "end_to_end_cpu_micros_per_event"),
                        ("Total ms", "total_ms"),
                    ],
                ),
            );
        }
        _ => {}
    }
}

fn report_rows(
    report: &Value,
    metrics: &[(&'static str, &'static str)],
) -> Vec<(&'static str, String)> {
    metrics
        .iter()
        .filter_map(|(label, key)| {
            report.get(*key).map(|value| (*label, format_report_value(value)))
        })
        .collect()
}

fn print_combined_summary(table_copy: Option<&Value>, table_streaming: Option<&Value>) {
    let mut rows = Vec::new();
    if let Some(report) = table_copy {
        rows.push([
            "Table copy".to_owned(),
            report_number(report, "rows_per_second").map_or_else(
                || "-".to_owned(),
                |value| format!("{} rows/s", format_decimal(value, 2)),
            ),
            report_number(report, "estimated_mib_per_second").map_or_else(
                || "-".to_owned(),
                |value| format!("{} MiB/s", format_decimal(value, 2)),
            ),
            report_number(report, "total_ms").map_or_else(|| "-".to_owned(), format_milliseconds),
        ]);
    }
    if let Some(report) = table_streaming {
        rows.push([
            "Table streaming".to_owned(),
            report_number(report, "end_to_end_with_shutdown_events_per_second").map_or_else(
                || "-".to_owned(),
                |value| format!("{} events/s", format_decimal(value, 2)),
            ),
            report_number(report, "end_to_end_with_shutdown_estimated_mib_per_second").map_or_else(
                || "-".to_owned(),
                |value| format!("{} MiB/s", format_decimal(value, 2)),
            ),
            report_number(report, "total_ms").map_or_else(|| "-".to_owned(), format_milliseconds),
        ]);
    }

    if rows.is_empty() {
        return;
    }

    print_summary_table(&rows);
}

fn print_summary_table(rows: &[[String; 4]]) {
    let headers = ["Benchmark", "Throughput", "Data rate", "Total"];
    let mut widths = headers.map(str::len);
    for row in rows {
        for (idx, value) in row.iter().enumerate() {
            widths[idx] = widths[idx].max(value.len());
        }
    }

    let border = format!(
        "+-{:-<w0$}-+-{:-<w1$}-+-{:-<w2$}-+-{:-<w3$}-+",
        "",
        "",
        "",
        "",
        w0 = widths[0],
        w1 = widths[1],
        w2 = widths[2],
        w3 = widths[3]
    );
    println!();
    println!("{}", paint(stdout_color_enabled(), "36;1", "Benchmark summary"));
    println!("{border}");
    println!(
        "| {:<w0$} | {:<w1$} | {:<w2$} | {:<w3$} |",
        headers[0],
        headers[1],
        headers[2],
        headers[3],
        w0 = widths[0],
        w1 = widths[1],
        w2 = widths[2],
        w3 = widths[3]
    );
    println!("{border}");
    for row in rows {
        println!(
            "| {:<w0$} | {:<w1$} | {:<w2$} | {:<w3$} |",
            row[0],
            row[1],
            row[2],
            row[3],
            w0 = widths[0],
            w1 = widths[1],
            w2 = widths[2],
            w3 = widths[3]
        );
    }
    println!("{border}");
    println!();
}

fn format_report_value(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => match value.as_f64() {
            Some(value) if value.fract() == 0.0 && value >= 0.0 => format_integer(value as u64),
            Some(value) => format!("{value:.2}"),
            None => value.to_string(),
        },
        Value::String(value) => value.clone(),
        value => value.to_string(),
    }
}

fn report_number(report: &Value, key: &str) -> Option<f64> {
    report.get(key)?.as_f64()
}

fn format_milliseconds(value: f64) -> String {
    if value >= 1_000.0 {
        format!("{} s", format_decimal(value / 1_000.0, 2))
    } else {
        format!("{} ms", format_decimal(value, 0))
    }
}

fn format_decimal(value: f64, digits: usize) -> String {
    let raw = format!("{value:.digits$}");
    let Some((integer, fraction)) = raw.split_once('.') else {
        return format_integer_str(&raw);
    };
    format!("{}.{}", format_integer_str(integer), fraction)
}

fn format_integer_str(value: &str) -> String {
    let Some(unsigned) = value.strip_prefix('-') else {
        return format_integer(value.parse::<u64>().unwrap_or(0));
    };
    format!("-{}", format_integer(unsigned.parse::<u64>().unwrap_or(0)))
}

fn format_integer(value: u64) -> String {
    let value = value.to_string();
    let mut formatted = String::with_capacity(value.len() + value.len() / 3);
    let first_group_len = value.len() % 3;

    for (idx, ch) in value.chars().enumerate() {
        if idx > 0
            && (idx == first_group_len
                || (idx > first_group_len && (idx - first_group_len).is_multiple_of(3)))
        {
            formatted.push(',');
        }
        formatted.push(ch);
    }

    formatted
}

#[cfg(test)]
mod tests {
    use clap::{Parser, ValueEnum};
    use serde_json::json;

    use crate::commands::benchmark::{
        BenchmarkArgs, Checkout, Destination, Workload, aggregate_reports,
    };

    /// Parses benchmark arguments as the task runner would.
    #[derive(Parser)]
    struct TestCli {
        #[command(flatten)]
        args: BenchmarkArgs,
    }

    #[test]
    fn baseline_support_tracks_the_benchmark_cli_for_each_revision() {
        let current = include_str!("../../../etl-benchmarks/Cargo.toml");
        let legacy = "[package]\nname = 'etl-benchmarks'";

        for destination in Destination::value_variants() {
            destination.validate_baseline(current).unwrap();
            assert_eq!(
                destination.validate_baseline(legacy).is_ok(),
                matches!(
                    destination,
                    Destination::Null | Destination::ClickHouse | Destination::Snowflake
                )
            );
        }
    }

    #[test]
    fn bigquery_forwards_the_full_destination_name_to_both_benchmarks() {
        let args = TestCli::parse_from([
            "benchmark",
            "--destination",
            "bigquery",
            "--bigquery-project-id",
            "test-project",
            "--bigquery-sa-key-file",
            "test-key.json",
        ])
        .args;

        let mut forwarded = Vec::new();
        args.push_destination_args(&mut forwarded);

        assert_eq!(
            forwarded,
            [
                "--destination",
                "bigquery",
                "--bigquery-project-id",
                "test-project",
                "--bigquery-sa-key-file",
                "test-key.json",
            ]
        );
    }

    #[test]
    fn ducklake_limits_the_default_streaming_load_and_respects_overrides() {
        for destination in Destination::value_variants() {
            let mut args =
                TestCli::parse_from(["benchmark", "--destination", destination.as_arg()]).args;
            args.tpcc_threads = None;
            let expected =
                if matches!(destination, Destination::DuckLake) { (1, 2) } else { (16, 60) };
            assert_eq!(args.streaming_load(16), expected);

            args.tpcc_threads = Some(3);
            args.streaming_duration_seconds = Some(12);
            assert_eq!(args.streaming_load(3), (3, 12));
        }
    }

    #[test]
    fn recovery_runs_only_on_the_first_candidate_copy() {
        for destination in Destination::value_variants() {
            let args = TestCli::parse_from([
                "benchmark",
                "--destination",
                destination.as_arg(),
                "--cleanup-stale",
            ])
            .args;
            for checkout in [Checkout::Candidate, Checkout::Baseline] {
                for index in 0..3 {
                    for workload in [
                        Workload::Copy { expected_rows: 10 },
                        Workload::Streaming { threads: 2, duration_seconds: 10 },
                    ] {
                        let mut flags = Vec::new();
                        args.push_workload_args(&mut flags, workload, index, checkout);
                        assert_eq!(
                            flags.iter().any(|flag| flag == "--cleanup-stale"),
                            matches!(destination, Destination::BigQuery | Destination::Snowflake)
                                && checkout == Checkout::Candidate
                                && index == 0
                                && matches!(workload, Workload::Copy { .. })
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn ducklake_uses_the_source_server_with_an_isolated_catalog() {
        let args = TestCli::parse_from([
            "benchmark",
            "--destination",
            "ducklake",
            "--host",
            "127.0.0.1",
            "--port",
            "5544",
            "--username",
            "test@user",
            "--password",
            "test:/?#",
        ])
        .args;
        assert_eq!(args.destination.as_arg(), "ducklake");
        let url = args.ducklake_catalog_url("bench_ducklake_42").unwrap();
        assert_eq!(url.host_str(), Some("127.0.0.1"));
        assert_eq!(url.port(), Some(5544));
        assert_eq!(url.path(), "/bench_ducklake_42");
        assert_eq!(url.username(), "test%40user");
        assert_eq!(url.password(), Some("test%3A%2F%3F%23"));
    }

    #[test]
    fn baseline_comparison_gives_each_checkout_the_first_slot_equally_often() {
        for warmups in 0..4_usize {
            for samples in [2_usize, 4, 6] {
                let cli = TestCli::parse_from([
                    "benchmark",
                    "--baseline-dir",
                    "baseline",
                    "--samples",
                    &samples.to_string(),
                    "--warmup-samples",
                    &warmups.to_string(),
                ]);

                let baseline_first = (warmups..warmups + samples)
                    .filter(|sample_idx| {
                        cli.args.sample_checkouts(*sample_idx).first() == Some(&Checkout::Baseline)
                    })
                    .count();

                assert_eq!(baseline_first * 2, samples, "warmups {warmups}, samples {samples}");
            }
        }
    }

    #[test]
    fn baseline_comparison_requires_an_even_sample_count() {
        let validate = |samples: &str| {
            TestCli::parse_from([
                "benchmark",
                "--baseline-dir",
                concat!(env!("CARGO_MANIFEST_DIR"), "/../.."),
                "--samples",
                samples,
            ])
            .args
            .validate()
        };

        validate("4").unwrap();
        validate("3").unwrap_err();
    }

    #[test]
    fn aggregation_rejects_mixed_workloads_and_missing_samples() {
        let reports = [
            json!({"tpcc_threads": 2, "end_to_end_with_shutdown_events_per_second": 10}),
            json!({"tpcc_threads": 4, "end_to_end_with_shutdown_events_per_second": 10}),
        ];
        assert!(aggregate_reports("table_streaming", 2, 1, &reports).is_err());
        assert!(aggregate_reports("table_streaming", 2, 1, &reports[..1]).is_err());
    }

    #[test]
    fn incomplete_metrics_are_never_reported_as_medians() {
        let mut reports = [
            json!({"rows_per_second": 5, "copy_cpu_ms": 8}),
            json!({"rows_per_second": 10, "copy_cpu_ms": null}),
            json!({"rows_per_second": 15, "copy_cpu_ms": 9}),
        ];
        let result = aggregate_reports("table_copy", 3, 1, &reports).unwrap();
        assert!(result["copy_cpu_ms"].is_null());
        assert!(result["sample_summary"].get("copy_cpu_ms").is_none());
        reports[1]["rows_per_second"] = json!(null);
        assert!(aggregate_reports("table_copy", 3, 1, &reports).is_err());
    }

    #[test]
    fn aggregate_reports_uses_medians_and_records_spread() {
        let reports = vec![
            json!({
                "benchmark": "table_streaming",
                "destination": "null",
                "end_to_end_with_shutdown_events_per_second": 100.0,
                "end_to_end_with_shutdown_estimated_mib_per_second": 10.0,
                "total_ms": 1_000,
                "destination_stats": {
                    "inserts": 10,
                    "updates": 20
                }
            }),
            json!({
                "benchmark": "table_streaming",
                "destination": "null",
                "end_to_end_with_shutdown_events_per_second": 80.0,
                "end_to_end_with_shutdown_estimated_mib_per_second": 8.0,
                "total_ms": 1_200,
                "destination_stats": {
                    "inserts": 8,
                    "updates": 16
                }
            }),
            json!({
                "benchmark": "table_streaming",
                "destination": "null",
                "end_to_end_with_shutdown_events_per_second": 120.0,
                "end_to_end_with_shutdown_estimated_mib_per_second": 12.0,
                "total_ms": 900,
                "destination_stats": {
                    "inserts": 12,
                    "updates": 24
                }
            }),
        ];

        let aggregate = aggregate_reports("table_streaming", 3, 1, &reports).unwrap();

        assert_eq!(aggregate["aggregation"], "median");
        assert_eq!(aggregate["sample_count"], 3);
        assert_eq!(aggregate["warmup_sample_count"], 1);
        assert_eq!(aggregate["end_to_end_with_shutdown_events_per_second"], 100);
        assert_eq!(aggregate["end_to_end_with_shutdown_estimated_mib_per_second"], 10);
        assert_eq!(aggregate["total_ms"], 1000);
        assert_eq!(aggregate["destination_stats"]["inserts"], 10);
        let events_per_second =
            &aggregate["sample_summary"]["end_to_end_with_shutdown_events_per_second"];
        assert_eq!(events_per_second["spread_pct"], 50);
        // Measured samples stay in run order so two reports can be paired.
        assert_eq!(events_per_second["values"], json!([100, 80, 120]));
    }
}
