use std::{collections::BTreeMap, ffi::OsStr, path::Path};

use clap::Parser;

use crate::commands::nextest::{
    DEFAULT_PROFILE, JUNIT_FILE_NAME, Lane, Mode, NextestArgs, PG_SHARDED_PROFILE, PgClusters,
    PgEnv, SHARED_PG_FILTER, check_forwarded_args, lane_command, nextest_command,
};

/// Standalone parser for testing task-runner options and passthrough.
#[derive(Parser)]
struct Cli {
    /// Sharded test options.
    #[command(flatten)]
    args: NextestArgs,
}

/// Archive and lane options must be consumed before nextest passthrough.
#[test]
fn archive_options_preserve_passthrough() {
    let cli = Cli::try_parse_from([
        "nextest",
        "run",
        "--archive-file",
        "tests.tar.zst",
        "--shards",
        "2",
        "--",
        "--test-threads",
        "1",
    ])
    .unwrap();
    assert!(matches!(cli.args.mode, Mode::Run));
    assert_eq!(cli.args.archive_file.as_deref(), Some(Path::new("tests.tar.zst")));
    assert_eq!(cli.args.shards, 2);
    assert_eq!(cli.args.extra, ["--test-threads", "1"]);
}

/// Forwarded thread counts up to the shard count leave every test a
/// cluster; higher or non-numeric counts and other profiles are rejected.
#[test]
fn forwarded_args_keep_postgres_lane_sharded() {
    let accepted: &[&[&str]] = &[
        &[],
        &["--test-threads", "1"],
        &["-j4"],
        &["-j=4"],
        &["--jobs=2"],
        &["--build-jobs", "16"],
        &["-E", "test(foo)", "--no-capture"],
        &["--", "-j", "99", "--profile", "x"],
    ];
    for args in accepted {
        let args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
        assert!(check_forwarded_args(&args, 4).is_ok(), "{args:?}");
    }

    let rejected: &[&[&str]] = &[
        &["-j", "5"],
        &["--test-threads=8"],
        &["-j8"],
        &["-j=0"],
        &["--jobs", "num-cpus"],
        &["-j", "-1"],
        &["-P", "ci"],
        &["-Pci"],
        &["--profile", "default"],
        &["--profile=default"],
        &["--no-capture", "--test-threads", "16", "--", "filter"],
    ];
    for args in rejected {
        let args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
        assert!(check_forwarded_args(&args, 4).is_err(), "{args:?}");
    }
}

/// An ordinary archive cannot silently produce an uninstrumented coverage
/// run.
#[test]
fn coverage_rejects_archive_before_running_commands() {
    let cli =
        Cli::try_parse_from(["nextest", "llvm-cov", "--archive-file", "missing.tar.zst"]).unwrap();
    assert_eq!(
        cli.args.run().unwrap_err().to_string(),
        "Archive reuse requires run mode; coverage must use instrumented builds"
    );
}

/// Reusing a build must not override its package or feature selection.
#[test]
fn archive_execution_preserves_build_selection() {
    let command = nextest_command(Mode::Run, Some(Path::new("target/archive/target")));
    let args: Vec<_> = command.get_args().collect();
    for build_arg in ["--locked", "--workspace", "--all-features", "--no-run"] {
        assert!(!args.contains(&std::ffi::OsStr::new(build_arg)));
    }
    assert!(args.contains(&std::ffi::OsStr::new("--cargo-metadata")));
    assert!(args.contains(&std::ffi::OsStr::new("--binaries-metadata")));
    assert!(args.contains(&std::ffi::OsStr::new("--workspace-remap")));
    assert!(args.contains(&std::ffi::OsStr::new("--target-dir-remap")));
}

/// Build-only invocations must not receive execution-only flags.
#[test]
fn prebuild_omits_execution_options() {
    let command = nextest_command(Mode::Run, None);
    let args: Vec<_> = command.get_args().collect();
    assert!(args.contains(&std::ffi::OsStr::new("--locked")));
    assert!(args.contains(&std::ffi::OsStr::new("--workspace")));
    assert!(args.contains(&std::ffi::OsStr::new("--all-features")));
    assert!(!args.contains(&std::ffi::OsStr::new("--no-fail-fast")));
}

/// Ordinary, archive, and coverage execution give every running Postgres
/// test its own cluster and leave other tests unbound.
#[test]
fn lane_commands_bind_postgres_tests_to_cluster_pool() {
    let pg_env = PgEnv {
        host: "127.0.0.1".to_owned(),
        replica_host: "localhost".to_owned(),
        username: "postgres".to_owned(),
        password: "postgres".to_owned(),
    };
    let pg_lane = Lane {
        name: "pg".to_owned(),
        profile: PG_SHARDED_PROFILE,
        filter: SHARED_PG_FILTER.to_owned(),
        pg_clusters: Some(PgClusters { first_port: 5430, count: 4 }),
    };
    let non_pg_lane = Lane {
        name: "non-pg".to_owned(),
        profile: DEFAULT_PROFILE,
        filter: format!("not ({SHARED_PG_FILTER})"),
        pg_clusters: None,
    };
    for (mode, archive) in [
        (Mode::Run, None),
        (Mode::Run, Some(Path::new("target/archive/target"))),
        (Mode::LlvmCov, None),
    ] {
        let command = lane_command(&pg_lane, mode, &[], &pg_env, archive);
        let env: BTreeMap<_, _> = command.get_envs().collect();
        for (key, value) in [
            ("NEXTEST_PROFILE", PG_SHARDED_PROFILE),
            ("NEXTEST_TEST_THREADS", "4"),
            ("TESTS_DATABASE_SHARDS", "4"),
            ("TESTS_DATABASE_HOST", "127.0.0.1"),
            ("TESTS_DATABASE_REPLICA_HOST", "localhost"),
            ("TESTS_DATABASE_PORT", "5430"),
            ("TESTS_DATABASE_REPLICA_PORT", "6430"),
        ] {
            assert_eq!(env[OsStr::new(key)], Some(OsStr::new(value)));
        }
        let args: Vec<_> = command.get_args().collect();
        assert!(args.windows(2).any(|pair| pair == ["-E", SHARED_PG_FILTER]));
        assert!(args.contains(&OsStr::new("--no-fail-fast")));

        let command = lane_command(&non_pg_lane, mode, &[], &pg_env, archive);
        assert_eq!(command.get_envs().count(), 0);
    }
}

/// The sharded profile must take Postgres tests out of the serial group,
/// or the cluster pool would run one test at a time.
#[test]
fn sharded_profile_releases_serial_group() {
    let config: toml::Table = include_str!("../../../../.config/nextest.toml").parse().unwrap();
    let overrides = config["profile"][PG_SHARDED_PROFILE]["overrides"].as_array().unwrap();
    assert!(overrides.iter().any(|entry| {
        entry["filter"].as_str() == Some("all()")
            && entry.get("test-group").and_then(|group| group.as_str()) == Some("@global")
    }));
}

/// Sharding and in-process serialization must classify the same tests.
#[test]
fn postgres_filter_matches_nextest_group() {
    let config: toml::Table = include_str!("../../../../.config/nextest.toml").parse().unwrap();
    let group = config["profile"]["default"]["overrides"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["test-group"].as_str() == Some("shared-pg"))
        .unwrap();
    assert_eq!(
        SHARED_PG_FILTER.split_whitespace().collect::<String>(),
        group["filter"].as_str().unwrap().split_whitespace().collect::<String>()
    );
}

/// Both lanes' profiles must write the JUnit reports the test manifest
/// is built from, without failure output that would bloat them.
#[test]
fn lane_profiles_write_junit_reports() {
    let config: toml::Table = include_str!("../../../../.config/nextest.toml").parse().unwrap();
    for profile in [DEFAULT_PROFILE, PG_SHARDED_PROFILE] {
        let junit = &config["profile"][profile]["junit"];
        assert_eq!(junit["path"].as_str(), Some(JUNIT_FILE_NAME), "{profile}");
        assert_eq!(junit["store-failure-output"].as_bool(), Some(false), "{profile}");
    }
}

/// Remote-only BigQuery tests have their own bounded concurrency group.
#[test]
fn bigquery_destination_group_is_separate_and_bounded() {
    let config: toml::Table = include_str!("../../../../.config/nextest.toml").parse().unwrap();
    assert_eq!(config["test-groups"]["shared-pg"]["max-threads"].as_integer(), Some(1));
    assert_eq!(config["test-groups"]["bigquery-destination"]["max-threads"].as_integer(), Some(1));
    let group = config["profile"]["default"]["overrides"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["test-group"].as_str() == Some("bigquery-destination"))
        .unwrap();
    assert_eq!(
        group["filter"].as_str().unwrap(),
        "binary_id(etl-destinations::main) & test(/^bigquery::destination::/)"
    );
    assert!(group["priority"].as_integer().unwrap() > 0);
}
