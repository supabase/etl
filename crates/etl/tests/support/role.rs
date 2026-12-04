use std::panic::{AssertUnwindSafe, resume_unwind};

use etl_postgres::tokio::test_utils::PgDatabase;
use futures::FutureExt;
use pg_escape::quote_identifier;
use tokio_postgres::Client;

/// Runs a test with a cluster-wide role and removes its database before the
/// role.
pub(crate) async fn with_test_role(
    database: PgDatabase<Client>,
    role_name: &str,
    test: impl AsyncFnOnce(&PgDatabase<Client>, &str),
) {
    let mut admin_config = database.config.clone();
    admin_config.name = "postgres".to_owned();
    let admin = PgDatabase::try_connect(admin_config).await.unwrap();
    let quoted_role = quote_identifier(role_name);
    admin
        .run_sql(&format!("create role {quoted_role} nologin nosuperuser"))
        .await
        .expect("Failed to create test role");

    let outcome = AssertUnwindSafe(test(&database, &quoted_role)).catch_unwind().await;

    drop(database);
    let cleanup = admin.run_sql(&format!("drop role {quoted_role}")).await;
    if let Err(panic) = outcome {
        if let Err(error) = cleanup {
            eprintln!("warning: failed to drop test role: {error}");
        }
        resume_unwind(panic);
    }
    cleanup.expect("Failed to drop test role");
}
