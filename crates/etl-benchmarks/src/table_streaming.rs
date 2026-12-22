use std::{
    num::NonZeroU16,
    path::PathBuf,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use etl::{
    pipeline::Pipeline,
    schema::PgLsn,
    store::{StateStore, WorkerType},
    test_utils::store::TestStore,
};
use etl_config::shared::{TableSyncCopyConfig, Validate};
use etl_telemetry::metrics::init_metrics_handle;
use serde::Serialize;
use tracing::info;

use crate::common::{
    BenchDestination, DEFAULT_STREAMING_PIPELINE_ID, DestinationArgs, DestinationStatsSnapshot,
    DestinationType, LogTarget, PgConnectionArgs, PipelineTuningArgs, TableWait, bytes_to_mib,
    cleanup_sample, destination_label, duration_millis, finish_run, format_decimal,
    format_duration_ms, format_integer, mib_per_second, micros_per_unit, per_second, pg_pool,
    pipeline_config, process_cpu_time, process_cpu_time_since, run_etl_migrations, wait_for_tables,
    write_report,
};

/// Command-line arguments for the table-streaming benchmark.
#[derive(Parser)]
#[command(author, version, about, long_about = None)]
pub struct Args {
    /// Where to send log output.
    #[arg(long = "log-target", value_enum, default_value = "terminal", global = true)]
    log_target: LogTarget,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run the table-streaming benchmark.
    Run(RunArgs),
}

/// Table-streaming benchmark options.
#[derive(clap::Args)]
pub struct RunArgs {
    /// Postgres connection options.
    #[command(flatten)]
    pg: PgConnectionArgs,
    /// Pipeline tuning options.
    #[command(flatten)]
    tuning: PipelineTuningArgs,
    /// Destination options.
    #[command(flatten)]
    destination: DestinationArgs,
    /// Pipeline ID used by this benchmark.
    #[arg(long = "pipeline-id", default_value = DEFAULT_STREAMING_PIPELINE_ID)]
    pipeline_id: String,
    /// Publication name.
    #[arg(long, default_value = "bench_streaming_pub")]
    publication_name: String,
    /// Source table IDs to stream.
    #[arg(long, value_delimiter = ',')]
    table_ids: Vec<u32>,
    /// Run the TPC-C workload for this many seconds.
    #[arg(long)]
    duration_seconds: Option<u64>,
    /// Number of TPC-C warehouses used by the workload.
    #[arg(long, default_value_t = 1)]
    tpcc_warehouses: u16,
    /// TPC-C workload thread concurrency.
    #[arg(long, default_value_t = 1)]
    tpcc_threads: u16,
    /// Time with no new CDC events before the TPC-C stream is considered
    /// drained.
    #[arg(long, default_value_t = 2_000)]
    drain_quiet_ms: u64,
    /// Poll interval used while waiting for TPC-C CDC events to drain.
    #[arg(long, default_value_t = 250)]
    drain_poll_ms: u64,
    /// Write a machine-readable JSON report to this path.
    #[arg(long)]
    report_path: Option<PathBuf>,
    /// Keep the initialized destination idle before starting the pipeline.
    #[arg(long, default_value_t = 0)]
    destination_settle_ms: u64,
}

/// Machine-readable table-streaming benchmark report.
#[derive(Debug, Serialize)]
struct TableStreamingReport {
    benchmark: &'static str,
    workload: &'static str,
    destination: DestinationType,
    #[serde(rename = "pipeline_id")]
    pipeline_id: String,
    publication_name: String,
    table_ids: Vec<u32>,
    table_count: usize,
    duration_seconds: u64,
    produced_events: u64,
    produced_events_source: &'static str,
    throughput_events: u64,
    observed_cdc_events: u64,
    estimated_cdc_payload_bytes: u64,
    estimated_cdc_payload_mib: f64,
    estimated_total_event_bytes: u64,
    estimated_total_event_mib: f64,
    tpcc_warehouses: u16,
    tpcc_threads: u16,
    drain_quiet_ms: u64,
    drain_poll_ms: u64,
    wait_for_checkpoint: bool,
    destination_init_ms: u128,
    destination_settle_ms: u64,
    pipeline_start_ms: u128,
    ready_wait_ms: u128,
    producer_ms: u128,
    drain_ms: u128,
    end_to_end_ms: u128,
    shutdown_ms: u128,
    end_to_end_with_shutdown_ms: u128,
    total_ms: u128,
    producer_events_per_second: f64,
    end_to_end_events_per_second: f64,
    end_to_end_with_shutdown_events_per_second: f64,
    drain_events_per_second: f64,
    end_to_end_estimated_mib_per_second: f64,
    end_to_end_with_shutdown_estimated_mib_per_second: f64,
    drain_estimated_mib_per_second: f64,
    /// CPU time of this process from workload start until drain finished.
    #[serde(skip_serializing_if = "Option::is_none")]
    end_to_end_cpu_ms: Option<u128>,
    /// That CPU time per CDC event, in microseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    end_to_end_cpu_micros_per_event: Option<f64>,
    max_table_sync_workers: NonZeroU16,
    max_copy_connections_per_table: NonZeroU16,
    batch_max_fill_ms: u64,
    memory_budget_ratio: f32,
    memory_backpressure_enabled: bool,
    destination_stats: DestinationStatsSnapshot,
}

/// Timings measured while the streaming pipeline runs.
struct StreamingPhaseTimings {
    /// Time to start the pipeline.
    pipeline_start_ms: u128,
    /// Time until every table finished syncing.
    ready_wait_ms: u128,
    /// Time the TPC-C workload ran.
    producer_duration: Duration,
    /// Time until CDC events stopped arriving.
    drain_duration: Duration,
    /// Workload start until drain finished.
    end_to_end_duration: Duration,
    /// CPU time of this process from workload start until drain finished.
    end_to_end_cpu: Option<Duration>,
    /// Time to shut down the pipeline.
    shutdown_duration: Duration,
    /// Workload start until shutdown finished.
    end_to_end_with_shutdown_duration: Duration,
}

/// Runs the table-streaming benchmark binary.
pub async fn main() -> Result<()> {
    let args = Args::parse();
    let _log_flusher = crate::common::init_benchmark_tracing(args.log_target, "table_streaming")?;
    // Metric calls pay the registry cost they pay in the replicator.
    init_metrics_handle()?;

    match args.command {
        Commands::Run(args) => run(args).await,
    }
}

async fn run(args: RunArgs) -> Result<()> {
    validate_args(&args)?;
    info!("starting table-streaming benchmark");

    let total_started = Instant::now();
    run_etl_migrations(&args.pg).await?;
    let table_ids = args.table_ids.clone();
    let store = TestStore::new();
    let destination_started = Instant::now();
    let destination =
        BenchDestination::new(&args.destination, &args.pipeline_id, store.clone()).await?;
    let destination_init_ms = duration_millis(destination_started.elapsed());
    if args.destination_settle_ms > 0 {
        tokio::time::sleep(Duration::from_millis(args.destination_settle_ms)).await;
    }

    // Everything after destination setup runs in one block so slot and
    // destination cleanup happen whether it succeeds or fails.
    let run_result: Result<StreamingPhaseTimings> = async {
        let notifications = TableWait::Sync.register(&store, &table_ids).await;

        let config = pipeline_config(
            &args.pipeline_id,
            args.publication_name.clone(),
            &args.pg,
            &args.tuning,
            TableSyncCopyConfig::SkipAllTables,
        );
        config.validate().context("invalid pipeline config")?;

        let mut pipeline = Pipeline::new(config, store.clone(), destination.clone());

        let start_started = Instant::now();
        let start_result = pipeline.start().await.context("failed to start pipeline");
        let pipeline_start_ms = duration_millis(start_started.elapsed());

        // Shut down even when start or a phase fails, so the apply worker
        // releases its slot and the destination stops writing before cleanup
        // drops them.
        let phase_result: Result<(u128, Duration, Duration, Duration, Instant, Option<Duration>)> =
            async {
                start_result?;

                let ready_started = Instant::now();
                wait_for_tables(notifications).await?;
                let ready_wait_ms = duration_millis(ready_started.elapsed());

                destination.reset_cdc_stats();

                let cpu_started = process_cpu_time();
                let end_to_end_started = Instant::now();
                let producer_started = Instant::now();
                run_tpcc_workload(&args).await?;
                let producer_duration = producer_started.elapsed();

                let drain_started = Instant::now();
                tokio::time::timeout(
                    Duration::from_secs(15 * 60),
                    wait_for_cdc_drain(&args, &store, &destination),
                )
                .await
                .context("CDC did not reach the final workload checkpoint within 15 minutes")??;
                let drain_duration = drain_started.elapsed();
                let end_to_end_duration = end_to_end_started.elapsed();
                let end_to_end_cpu = process_cpu_time_since(cpu_started);

                Ok((
                    ready_wait_ms,
                    producer_duration,
                    drain_duration,
                    end_to_end_duration,
                    end_to_end_started,
                    end_to_end_cpu,
                ))
            }
            .await;

        let shutdown_started = Instant::now();
        let shutdown_result =
            pipeline.shutdown_and_wait().await.context("failed to shut down pipeline");
        let shutdown_duration = shutdown_started.elapsed();

        let (
            ready_wait_ms,
            producer_duration,
            drain_duration,
            end_to_end_duration,
            end_to_end_started,
            end_to_end_cpu,
        ) = finish_run(phase_result, [shutdown_result])?;
        let end_to_end_with_shutdown_duration = end_to_end_started.elapsed();

        Ok(StreamingPhaseTimings {
            pipeline_start_ms,
            ready_wait_ms,
            producer_duration,
            drain_duration,
            end_to_end_duration,
            end_to_end_cpu,
            shutdown_duration,
            end_to_end_with_shutdown_duration,
        })
    }
    .await;

    // Stop every timer before remote cleanup and diagnostic queries.
    let total_ms = duration_millis(total_started.elapsed());
    cleanup_sample(&destination, &args.destination, &args.pg, &args.pipeline_id, &args.table_ids)
        .await;
    let StreamingPhaseTimings {
        pipeline_start_ms,
        ready_wait_ms,
        producer_duration,
        drain_duration,
        end_to_end_duration,
        end_to_end_cpu,
        shutdown_duration,
        end_to_end_with_shutdown_duration,
    } = run_result?;

    let destination_stats = destination.stats();
    if destination_stats.cdc_data_events == 0 {
        bail!("TPC-C streaming workload completed without observed CDC row events");
    }

    let produced_events = destination_stats.cdc_data_events;
    let throughput_events = produced_events;
    let duration_seconds = args.duration_seconds.context("TPC-C duration was not configured")?;

    let report = TableStreamingReport {
        benchmark: "table_streaming",
        workload: "tpcc",
        destination: args.destination.destination,
        pipeline_id: args.pipeline_id,
        publication_name: args.publication_name,
        table_count: table_ids.len(),
        table_ids,
        duration_seconds,
        produced_events,
        produced_events_source: "destination_observed",
        throughput_events,
        observed_cdc_events: destination_stats.cdc_data_events,
        estimated_cdc_payload_bytes: destination_stats.cdc_data_event_bytes,
        estimated_cdc_payload_mib: bytes_to_mib(destination_stats.cdc_data_event_bytes),
        estimated_total_event_bytes: destination_stats.total_event_bytes,
        estimated_total_event_mib: bytes_to_mib(destination_stats.total_event_bytes),
        tpcc_warehouses: args.tpcc_warehouses,
        tpcc_threads: args.tpcc_threads,
        drain_quiet_ms: args.drain_quiet_ms,
        drain_poll_ms: args.drain_poll_ms,
        wait_for_checkpoint: true,
        destination_init_ms,
        destination_settle_ms: args.destination_settle_ms,
        pipeline_start_ms,
        ready_wait_ms,
        producer_ms: duration_millis(producer_duration),
        drain_ms: duration_millis(drain_duration),
        end_to_end_ms: duration_millis(end_to_end_duration),
        shutdown_ms: duration_millis(shutdown_duration),
        end_to_end_with_shutdown_ms: duration_millis(end_to_end_with_shutdown_duration),
        total_ms,
        producer_events_per_second: per_second(throughput_events, producer_duration),
        end_to_end_events_per_second: per_second(throughput_events, end_to_end_duration),
        end_to_end_with_shutdown_events_per_second: per_second(
            throughput_events,
            end_to_end_with_shutdown_duration,
        ),
        drain_events_per_second: per_second(throughput_events, drain_duration),
        end_to_end_estimated_mib_per_second: mib_per_second(
            destination_stats.cdc_data_event_bytes,
            end_to_end_duration,
        ),
        end_to_end_with_shutdown_estimated_mib_per_second: mib_per_second(
            destination_stats.cdc_data_event_bytes,
            end_to_end_with_shutdown_duration,
        ),
        drain_estimated_mib_per_second: mib_per_second(
            destination_stats.cdc_data_event_bytes,
            drain_duration,
        ),
        end_to_end_cpu_ms: end_to_end_cpu.map(duration_millis),
        end_to_end_cpu_micros_per_event: end_to_end_cpu
            .map(|cpu| micros_per_unit(cpu, throughput_events)),
        max_table_sync_workers: args.tuning.max_table_sync_workers,
        max_copy_connections_per_table: args.tuning.max_copy_connections_per_table,
        batch_max_fill_ms: args.tuning.batch_max_fill_ms,
        memory_budget_ratio: args.tuning.memory_budget_ratio,
        memory_backpressure_enabled: !args.tuning.disable_memory_backpressure,
        destination_stats,
    };

    print_summary(&report);
    if let Some(report_path) = &args.report_path {
        write_report(&report, report_path)?;
        println!("Report written to {}", report_path.display());
    }
    Ok(())
}

fn print_summary(report: &TableStreamingReport) {
    println!();
    println!("Table streaming benchmark");
    println!("  Destination   {}", destination_label(report.destination));
    println!("  Workload      {}", report.workload);
    println!("  Publication   {}", report.publication_name);
    println!("  Source tables  {} TPC-C tables", format_integer(report.table_count as u128));
    println!();
    println!("  CDC");
    println!("    Produced       inferred from observed CDC");
    println!(
        "    Observed       {} events",
        format_integer(u128::from(report.observed_cdc_events))
    );
    println!("    Decoded estimate  {} MiB", format_decimal(report.estimated_cdc_payload_mib, 2));
    println!(
        "    Total events   {}",
        format_integer(u128::from(report.destination_stats.total_events))
    );
    println!(
        "    Mix            {} inserts, {} updates, {} deletes, {} relations, {} tx",
        format_integer(u128::from(report.destination_stats.inserts)),
        format_integer(u128::from(report.destination_stats.updates)),
        format_integer(u128::from(report.destination_stats.deletes)),
        format_integer(u128::from(report.destination_stats.relations)),
        format_integer(u128::from(report.destination_stats.transaction_events))
    );
    println!();
    println!("  Throughput");
    println!(
        "    Events/s             {}",
        format_decimal(report.end_to_end_with_shutdown_events_per_second, 2)
    );
    println!(
        "    Est. decoded MiB/s   {}",
        format_decimal(report.end_to_end_with_shutdown_estimated_mib_per_second, 2)
    );
    if let Some(cpu_micros_per_event) = report.end_to_end_cpu_micros_per_event {
        println!("    CPU µs/event         {}", format_decimal(cpu_micros_per_event, 3));
    }
    println!("    Elapsed              {}", format_duration_ms(report.end_to_end_with_shutdown_ms));
    println!();
    println!("  Batches");
    println!(
        "    Event batches  {}",
        format_integer(u128::from(report.destination_stats.event_batches))
    );
    println!(
        "    Max batch      {} events",
        format_integer(u128::from(report.destination_stats.max_event_batch_size))
    );
    println!();
}

fn validate_args(args: &RunArgs) -> Result<()> {
    if args.tpcc_warehouses == 0 {
        bail!("--tpcc-warehouses must be greater than 0");
    }

    if args.tpcc_threads == 0 {
        bail!("--tpcc-threads must be greater than 0");
    }

    if args.drain_quiet_ms == 0 {
        bail!("--drain-quiet-ms must be greater than 0");
    }

    if args.drain_poll_ms == 0 {
        bail!("--drain-poll-ms must be greater than 0");
    }

    if let Some(duration_seconds) = args.duration_seconds
        && duration_seconds == 0
    {
        bail!("--duration-seconds must be greater than 0");
    }

    if args.duration_seconds.is_none() {
        bail!("--duration-seconds is required");
    }

    if args.table_ids.is_empty() {
        bail!("--table-ids is required");
    }

    Ok(())
}

async fn run_tpcc_workload(args: &RunArgs) -> Result<()> {
    let duration_seconds = args.duration_seconds.context("TPC-C duration was not configured")?;
    let password = args.pg.password.clone().unwrap_or_default();
    let warehouses = args.tpcc_warehouses.to_string();
    let port = args.pg.port.to_string();
    let threads = args.tpcc_threads.to_string();
    let duration = format!("{duration_seconds}s");
    let username = args.pg.username.clone();
    let database = args.pg.database.clone();
    let host = args.pg.host.clone();
    let output = tokio::task::spawn_blocking(move || {
        Command::new("go-tpc")
            .args(["tpcc", "--warehouses", &warehouses, "run"])
            .args(["-d", "postgres"])
            .args(["-U", &username])
            .args(["-p", &password])
            .args(["-D", &database])
            .args(["-H", &host])
            .args(["-P", &port])
            .args(["--conn-params", "sslmode=disable"])
            .args(["-T", &threads])
            .args(["--time", &duration])
            .args(["--output", "plain"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output()
    })
    .await
    .context("go-tpc workload task panicked")?
    .context("failed to run go-tpc TPC-C workload")?;

    if !output.status.success() {
        bail!("go-tpc TPC-C workload failed: {}", String::from_utf8_lossy(&output.stderr).trim());
    }

    Ok(())
}

/// A quiet destination may still be blocked on a slow write. A transactional
/// logical message produces an ordered commit after the producer exits without
/// adding any row events. Require the apply worker's durable checkpoint to
/// cross that marker before allowing shutdown to stop intake.
async fn wait_for_cdc_drain(
    args: &RunArgs,
    store: &TestStore,
    destination: &BenchDestination,
) -> Result<()> {
    let pool = pg_pool(&args.pg).await?;
    let marker: PgLsn = sqlx::query_scalar::<_, String>(
        "select pg_catalog.pg_logical_emit_message(true, 'etl_benchmark_end', ''::text)::text",
    )
    .fetch_one(&pool)
    .await
    .context("failed to emit CDC completion marker")?
    .parse()
    .map_err(|_| anyhow::anyhow!("invalid CDC completion LSN"))?;
    pool.close().await;

    wait_for_checkpoint(
        store,
        destination,
        marker,
        Duration::from_millis(args.drain_quiet_ms),
        Duration::from_millis(args.drain_poll_ms),
    )
    .await
}

async fn wait_for_checkpoint(
    store: &TestStore,
    destination: &BenchDestination,
    marker: PgLsn,
    quiet_duration: Duration,
    poll_interval: Duration,
) -> Result<()> {
    let mut last_events = destination.stats().cdc_data_events;
    let mut quiet_started = Instant::now();
    loop {
        tokio::time::sleep(poll_interval).await;
        let current_events = destination.stats().cdc_data_events;
        if current_events == last_events {
            if quiet_started.elapsed() >= quiet_duration
                && store
                    .get_replication_checkpoint(WorkerType::Apply)
                    .await?
                    .is_some_and(|lsn| lsn >= marker)
            {
                return Ok(());
            }
        } else {
            last_events = current_events;
            quiet_started = Instant::now();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::{CountingDestination, NullDestination};

    #[tokio::test]
    async fn quiet_cdc_needs_the_apply_checkpoint_after_the_workload() {
        let store = TestStore::new();
        let destination = BenchDestination::Null(CountingDestination::new(NullDestination));
        let marker = PgLsn::from(20);
        let poll = Duration::from_millis(1);
        store.upsert_replication_checkpoint(WorkerType::Apply, PgLsn::from(19)).await.unwrap();
        let wait = wait_for_checkpoint(&store, &destination, marker, poll, poll);
        tokio::pin!(wait);
        assert!(tokio::time::timeout(Duration::from_millis(20), &mut wait).await.is_err());
        store.upsert_replication_checkpoint(WorkerType::Apply, PgLsn::from(21)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), wait).await.unwrap().unwrap();
    }
}
