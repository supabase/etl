//! Database ownership for source test fixtures.
//!
//! A duplicate session shares the fixture while the creating handle retains
//! responsibility for dropping the disposable database.

use etl::test_utils::database::spawn_source_database;
use etl_postgres::tokio::test_utils::PgDatabase;

#[tokio::test(flavor = "multi_thread")]
async fn duplicate_source_connection_leaves_database_cleanup_to_creator() {
    let database = spawn_source_database().await;
    let database_name = database.config.name.clone();
    let mut admin_config = database.config.clone();
    admin_config.name = "postgres".to_owned();
    let admin = PgDatabase::try_connect(admin_config).await.unwrap();

    drop(database.duplicate().await);

    database.run_sql("select 1").await.expect("Duplicate closed the creator's connection");

    drop(database);

    let row = admin
        .client
        .as_ref()
        .unwrap()
        .query_one(
            "select exists (select 1 from pg_database where datname = $1)",
            &[&database_name],
        )
        .await
        .unwrap();

    assert!(!row.get::<_, bool>(0), "Creator left the test database behind");
}
