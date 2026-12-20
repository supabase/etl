//! SQLx handshake and checkpoint persistence checks in the isolated TLS lab.

use std::{env, error::Error, net::IpAddr};

use etl::{
    schema::PgLsn,
    store::{PostgresStore, StateStore, WorkerType},
    test_utils::{database::spawn_source_database, pipeline::random_pipeline_id},
};
use etl_config::shared::IntoConnectOptions;
use rustls::{CertificateError, Error as RustlsError, crypto::aws_lc_rs::default_provider};
use sqlx::{Connection, Error as SqlxError, PgConnection, query_as};

/// Persists and reloads a checkpoint through the pinned, hostname-verified
/// endpoint.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the isolated SQLx TLS fixture"]
async fn checkpoint_round_trip() -> Result<(), Box<dyn Error + Send + Sync>> {
    let group = env::var("NETWORK_TLS_GROUP")?;
    let pin = env::var("NETWORK_TLS_PIN")?.parse()?;
    let _ = default_provider().install_default();

    let database = spawn_source_database().await;
    let mut config = database.config.clone();
    config.host = "admin.test".to_owned();
    config.hostaddr = Some(pin);

    let mut connection = PgConnection::connect_with(&config.with_db(None)).await?;
    let (version, groups, address): (String, String, String) = query_as(
        "select version, current_setting('ssl_groups'), host(inet_server_addr())
         from pg_stat_ssl where pid = pg_backend_pid()",
    )
    .fetch_one(&mut connection)
    .await?;

    assert_eq!(version, "TLSv1.3");
    assert_eq!(groups, group);
    assert_eq!(address.parse::<IpAddr>()?, pin);

    connection.close().await?;

    let id = random_pipeline_id();
    let checkpoint = PgLsn::from(42);

    let store = PostgresStore::new(&id, config.clone()).await?;
    store.upsert_replication_checkpoint(WorkerType::Apply, checkpoint).await?;
    drop(store);

    let reopened = PostgresStore::new(&id, config.clone()).await?;
    let reloaded = reopened.get_replication_checkpoint(WorkerType::Apply).await?;

    assert_eq!(reloaded, Some(checkpoint));

    config.host = "wrong.test".to_owned();
    let error = PgConnection::connect_with(&config.with_db(None)).await.unwrap_err();

    assert!(
        matches!(
            error,
            SqlxError::Io(ref io) if matches!(
                io.get_ref().and_then(|e| e.downcast_ref::<RustlsError>()),
                Some(RustlsError::InvalidCertificate(CertificateError::NotValidForNameContext { .. }))
            )
        ),
        "expected a certificate hostname mismatch, got {error:?}"
    );

    println!("SQLx {version} group={groups} checkpoint reloaded, wrong hostname rejected");

    Ok(())
}
