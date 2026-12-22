//! SQLx handshake and checkpoint persistence checks in the isolated TLS lab.

use std::{env, error::Error, io, net::IpAddr};

use etl::{
    error::ErrorKind,
    postgres::client::PgReplicationClient,
    schema::PgLsn,
    store::{PostgresStore, StateStore, WorkerType},
    test_utils::{
        database::{local_pg_connection_config, spawn_source_database},
        pipeline::random_pipeline_id,
    },
};
use etl_config::shared::{IntoConnectOptions, PgConnectionConfig};
use etl_postgres::tls;
use rustls::{CertificateError, Error as RustlsError, crypto::aws_lc_rs::default_provider};
use sqlx::{
    Connection, Error as SqlxError, PgConnection,
    postgres::{PgTlsKeyExchangeMismatch, TlsNamedGroup, TlsProtocolVersion},
    query_as,
};

/// A wrong password would produce an authentication failure if either driver
/// sent a startup packet on the classical connection.
async fn assert_classical_rejected(mut config: PgConnectionConfig) {
    config.password = Some("wrong-password".into());
    let result = PostgresStore::new(random_pipeline_id(), config.clone()).await;
    let error = result.expect_err("store migration must reject classical TLS");
    let Some(SqlxError::Tls(source)) = error.source().and_then(|e| e.downcast_ref::<SqlxError>())
    else {
        panic!("expected TLS rejection before store migration");
    };
    let mismatch = source.downcast_ref::<PgTlsKeyExchangeMismatch>().unwrap();
    assert_eq!(mismatch.negotiated.unwrap().named_group, Some(TlsNamedGroup(29)));

    let error = PgReplicationClient::connect(config.clone()).await.unwrap_err();
    let cause = error.source().and_then(Error::source).and_then(|e| e.downcast_ref::<io::Error>());
    let rejection = cause.and_then(io::Error::get_ref).expect("pre-login TLS rejection");
    assert!(rejection.is::<tls::HybridTlsRequired>());

    config.tls.enabled = false;
    let options = tls::sqlx_options(config.with_db(None));
    let error = PgConnection::connect_with(&options).await.unwrap_err();
    assert!(matches!(error, SqlxError::Configuration(_)));

    let error = PgReplicationClient::connect(config).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ConfigError);
}

/// Always end the capture with the same pinned wrong-host probe.
async fn assert_wrong_hostname(mut config: PgConnectionConfig) {
    config.host = "wrong.test".to_owned();
    let options = tls::sqlx_options(config.with_db(None));
    let error = PgConnection::connect_with(&options).await.unwrap_err();

    assert!(
        matches!(
            error,
            SqlxError::Io(ref io) if matches!(
                io.get_ref().and_then(|e| e.downcast_ref::<RustlsError>()),
                Some(RustlsError::InvalidCertificate(CertificateError::NotValidForNameContext { .. }))
            )
        ),
        "expected a certificate hostname mismatch"
    );

    println!("SQLx wrong hostname rejected");
}

/// Persists and reloads a checkpoint through the pinned, hostname-verified
/// endpoint.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the isolated SQLx TLS fixture"]
async fn checkpoint_round_trip() -> Result<(), Box<dyn Error + Send + Sync>> {
    let group = env::var("NETWORK_TLS_GROUP")?;
    let pin = env::var("NETWORK_TLS_PIN")?.parse()?;
    let _ = default_provider().install_default();

    tls::init_from_env()?;
    let policy = env::var("ETL_POSTGRES_TLS_POLICY")?;
    assert_eq!(tls::requires_hybrid(), policy == "strict");

    let classical = group == "X25519";
    if classical && tls::requires_hybrid() {
        // Even creating a disposable database would require a classical login.
        let mut config = local_pg_connection_config();
        config.host = "admin.test".to_owned();
        config.hostaddr = Some(pin);
        assert_classical_rejected(config.clone()).await;
        println!("strict rejected classical SQLx and replication before login");
        assert_wrong_hostname(config).await;
        return Ok(());
    }

    let database = spawn_source_database().await;
    let mut config = database.config.clone();
    config.host = "admin.test".to_owned();
    config.hostaddr = Some(pin);

    let options = tls::sqlx_options(config.with_db(None));
    let mut connection = PgConnection::connect_with(&options).await?;
    let negotiated = connection.tls_negotiation().expect("rustls negotiation");
    assert_eq!(negotiated.protocol_version, TlsProtocolVersion(0x0304));
    assert_eq!(negotiated.named_group, Some(TlsNamedGroup(if classical { 29 } else { 0x11ec })));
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
    println!("SQLx {policy} {version} group={group} checkpoint reloaded");
    assert_wrong_hostname(config).await;

    Ok(())
}
