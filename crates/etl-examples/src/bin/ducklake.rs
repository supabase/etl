//! Writes a Postgres publication to DuckLake on disk or in S3.
//!
//! See the [example setup](https://github.com/supabase/etl/tree/main/crates/etl-examples#ducklake)
//! for prerequisites and a seeded publication. Run with `--help` for flags.

mod support;

use std::{error::Error, ffi::OsStr, num::NonZeroU16};

use clap::{
    Parser,
    builder::TypedValueParser,
    error::{ContextKind, ContextValue},
};
use etl::{
    config::{ParseDucklakeUrlError, parse_ducklake_s3_data_path, parse_ducklake_url},
    pipeline::Pipeline,
    store::PostgresStore,
};
use etl_destinations::ducklake::{DuckLakeDestination, S3Config};
use url::Url;

use crate::support::SourceArgs;

/// Keeps credential-bearing URLs out of Clap's rejected-value diagnostics.
#[derive(Clone)]
struct RedactedUrlParser(
    /// The existing catalog or storage URL parser.
    fn(&str) -> Result<Url, ParseDucklakeUrlError>,
);

impl TypedValueParser for RedactedUrlParser {
    type Value = Url;

    fn parse_ref(
        &self,
        command: &clap::Command,
        argument: Option<&clap::Arg>,
        value: &OsStr,
    ) -> Result<Self::Value, clap::Error> {
        self.0.parse_ref(command, argument, value).map_err(|mut error| {
            if error.get(ContextKind::InvalidValue).is_some() {
                error.insert(
                    ContextKind::InvalidValue,
                    ContextValue::String("[redacted]".to_owned()),
                );
            }
            error
        })
    }
}

#[derive(Parser)]
#[command(
    version,
    about = "Write Postgres tables to local Parquet files or S3 with a DuckLake catalog."
)]
struct AppArgs {
    #[command(flatten)]
    source: SourceArgs,
    /// PostgreSQL URL for the DuckLake catalog.
    #[arg(
        long,
        env = "DUCKLAKE_CATALOG_URL",
        hide_env_values = true,
        value_parser = RedactedUrlParser(parse_ducklake_url)
    )]
    catalog_url: Url,
    /// S3 data URL. Omit to write local Parquet files under target/ducklake.
    #[arg(long, value_parser = RedactedUrlParser(parse_ducklake_s3_data_path),
        requires_all = ["s3_access_key_id", "s3_secret_access_key"])]
    data_path: Option<Url>,
    /// DuckDB connection pool size.
    #[arg(long, default_value = "4")]
    pool_size: NonZeroU16,
    /// S3 access key ID.
    #[arg(long, env = "DUCKLAKE_S3_ACCESS_KEY_ID", hide_env_values = true)]
    s3_access_key_id: Option<String>,
    /// S3 secret access key.
    #[arg(long, env = "DUCKLAKE_S3_SECRET_ACCESS_KEY", hide_env_values = true)]
    s3_secret_access_key: Option<String>,
    /// S3 region.
    #[arg(long, default_value = "us-east-1")]
    s3_region: String,
    /// S3-compatible endpoint, for example localhost:9000.
    #[arg(long)]
    s3_endpoint: Option<String>,
    /// S3 addressing style (path or vhost).
    #[arg(long, default_value = "path")]
    s3_url_style: String,
    /// Enable TLS for S3. Use this for remote storage.
    #[arg(long)]
    s3_use_ssl: bool,
    /// Catalog schema for DuckLake metadata, for example `ducklake`.
    #[arg(long)]
    metadata_schema: Option<String>,

    // Older commands may pass these together. They never enabled DuckDB logging.
    #[arg(long, hide = true, requires = "duckdb_log_dump_path")]
    duckdb_log_storage_path: Option<String>,
    #[arg(long, hide = true, requires = "duckdb_log_storage_path")]
    duckdb_log_dump_path: Option<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = AppArgs::parse();
    support::init();

    let mut config = args.source.into_config();
    config.memory_backpressure = None;
    let store = PostgresStore::new(&config.id, config.store_pg_connection().clone()).await?;

    let s3 = match (&args.data_path, args.s3_access_key_id, args.s3_secret_access_key) {
        (Some(_), Some(access_key_id), Some(secret_access_key)) => Some(S3Config {
            access_key_id,
            secret_access_key,
            region: args.s3_region,
            endpoint: args.s3_endpoint,
            url_style: args.s3_url_style,
            use_ssl: args.s3_use_ssl,
        }),
        _ => None,
    };
    let data_path = match args.data_path {
        Some(url) => url,
        None => parse_ducklake_url("target/ducklake/")?,
    };

    let destination =
        DuckLakeDestination::builder(args.catalog_url, data_path, args.pool_size, store.clone())
            .s3(s3)
            .metadata_schema(args.metadata_schema)
            .build()
            .await?;

    support::run(Pipeline::new(config, store, destination)).await
}

#[cfg(test)]
mod tests {
    //! Local and S3 setup, including redaction of rejected URLs.

    use clap::{CommandFactory, FromArgMatches, error::ErrorKind};

    use crate::AppArgs;

    // Keep local credentials out of parser tests.
    fn parse<'a>(args: impl IntoIterator<Item = &'a str>) -> Result<AppArgs, clap::Error> {
        let matches =
            AppArgs::command().mut_args(|arg| arg.env(None)).try_get_matches_from(args)?;
        AppArgs::from_arg_matches(&matches)
    }

    #[test]
    fn only_s3_storage_requires_both_credentials() {
        let local = ["ducklake", "--catalog-url", "postgres://localhost/catalog"];
        let key = ["--s3-access-key-id", "placeholder-id"];
        let secret = ["--s3-secret-access-key", "placeholder-secret"];

        for credentials in [&[][..], &key, &secret] {
            let args = local.into_iter().chain(credentials.iter().copied());
            assert!(parse(args.clone()).unwrap().data_path.is_none());

            let s3 = args.chain(["--data-path", "s3://example-bucket/data"]);
            let error = parse(s3).err().unwrap();
            assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
        }

        let args = local.into_iter().chain(key).chain(secret);
        assert!(parse(args).unwrap().data_path.is_none());
    }

    /// URL validation retains the flag and reason without echoing credentials.
    #[test]
    fn rejected_urls_do_not_print_credentials() {
        for (flag, value, reason) in [
            (
                "--catalog-url",
                "postgres://example:placeholder-password@[invalid/db",
                "invalid IPv6 address",
            ),
            (
                "--data-path",
                "postgres://example:placeholder-password@127.0.0.1/db",
                "DuckLake data path must use the s3:// scheme",
            ),
        ] {
            let error = parse(["ducklake", flag, value]).err().unwrap();
            assert_eq!(error.kind(), ErrorKind::ValueValidation);
            let message = error.to_string();
            assert!(!message.contains("placeholder-password"));
            assert!(message.contains("[redacted]"));
            assert!(message.contains(flag));
            assert!(message.contains(reason));
        }
    }

    /// Redaction does not change accepted catalog or storage URLs.
    #[test]
    fn accepted_urls_preserve_credentials() {
        let args = parse([
            "ducklake",
            "--db-host",
            "127.0.0.1",
            "--db-name",
            "example",
            "--db-username",
            "postgres",
            "--publication",
            "example_publication",
            "--catalog-url",
            "postgres://example:placeholder-password@127.0.0.1/db",
            "--data-path",
            "s3://example-bucket/data",
            "--s3-access-key-id",
            "placeholder-key-id",
            "--s3-secret-access-key",
            "placeholder-secret-key",
        ])
        .unwrap();

        assert!(args.catalog_url.password() == Some("placeholder-password"));
        assert_eq!(args.data_path.unwrap().as_str(), "s3://example-bucket/data");
    }
}
