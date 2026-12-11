//! Defaults and missing values in captured schemas.
//!
//! DDL payloads must preserve PostgreSQL's rendered defaults without evaluating
//! them and retain the add-time value needed to reconstruct existing rows.

use etl::{
    postgres::client::PgReplicationClient,
    schema::TableName,
    test_utils::{
        database::{spawn_source_database, test_table_name},
        pipeline::test_slot_name,
    },
};
use etl_telemetry::tracing::init_test_tracing;

use crate::replication::messages::{
    collect_ddl_messages, collect_queued_ddl_messages, column_schemas_from_ddl_message,
};

/// DDL capture reports defaults exactly as PostgreSQL deparses them for the
/// table, including object references, without evaluating any default.
#[tokio::test(flavor = "multi_thread")]
async fn schema_change_capture_default_deparsing_matches_postgres() {
    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    client
        .batch_execute(
            "create type test.default_choice as enum ('first', 'second');
             create domain test.default_domain as integer check (value > 0);
             create function test.default_function() returns integer language plpgsql volatile as \
             $$begin raise exception 'Default evaluated during capture'; end$$;
             create table test.default_expressions (
                 id serial primary key,
                 literal text default E'quoted '' value\\n旧',
                 arithmetic integer default (2 + 3),
                 expression integer default coalesce(null::integer, 7),
                 chosen test.default_choice default 'first',
                 constrained test.default_domain default 1,
                 function_call integer default test.default_function(),
                 clock timestamptz default current_timestamp,
                 object regclass default 'test.default_expressions_id_seq'::regclass,
                 array_value integer[] default array[1, 2],
                 document jsonb default jsonb_build_object('key', 1),
                 generated integer generated always as (arithmetic + 1) stored
             )",
        )
        .await
        .unwrap();
    database
        .create_publication(
            "default_expressions_pub",
            &[TableName::new("test".to_owned(), "default_expressions".to_owned())],
        )
        .await
        .unwrap();
    let mut replication = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("default_deparsing");
    let slot = replication.create_slot(&slot_name, &Default::default()).await.unwrap();

    // Trigger capture without changing any default expression.
    client
        .batch_execute("alter table test.default_expressions alter column literal set not null")
        .await
        .unwrap();

    let expected = client
        .query(
            "select a.attname::text, pg_catalog.pg_get_expr(ad.adbin, ad.adrelid)
             from pg_catalog.pg_attribute a
             left join pg_catalog.pg_attrdef ad on ad.adrelid = a.attrelid and ad.adnum = a.attnum
             where a.attrelid = 'test.default_expressions'::regclass and a.attnum > 0
               and not a.attisdropped and a.attgenerated = ''
             order by a.attnum",
            &[],
        )
        .await
        .unwrap()
        .into_iter()
        .map(|row| (row.get::<_, String>(0), row.get::<_, Option<String>>(1)))
        .collect::<Vec<_>>();
    assert_eq!(expected.len(), 11);

    let (stream, _) = replication
        .start_logical_replication(
            "default_expressions_pub",
            &slot_name,
            slot.consistent_point,
            None,
        )
        .await
        .unwrap();
    let messages = collect_ddl_messages(stream, 1).await;
    let mut captured = messages[0]["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|column| {
            (
                column["attnum"].as_i64().unwrap(),
                column["attname"].as_str().unwrap().to_owned(),
                column["default_expression"].as_str().map(ToOwned::to_owned),
            )
        })
        .collect::<Vec<_>>();
    captured.sort();
    let captured =
        captured.into_iter().map(|(_, name, default)| (name, default)).collect::<Vec<_>>();
    assert_eq!(captured, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_change_messages_emit_and_decode_set_and_drop_default() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("ddl_default_payload");
    let quoted_table_name = table_name.as_quoted_identifier();
    let table_id = database
        .create_table(table_name.clone(), true, &[("status", "text not null default 'pending'")])
        .await
        .unwrap();

    let publication_name = "ddl_default_payload_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("ddl_default_payload_slot");
    let slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();

    database
        .run_sql(&format!(
            "alter table {quoted_table_name} alter column status set default lower('QUEUED'::text)"
        ))
        .await
        .unwrap();

    database
        .run_sql(&format!("alter table {quoted_table_name} alter column status drop default"))
        .await
        .unwrap();

    let messages = collect_queued_ddl_messages(
        &mut client,
        publication_name,
        &slot_name,
        slot.consistent_point,
        2,
    )
    .await;
    let set_default_message = &messages[0];
    let drop_default_message = &messages[1];

    let set_columns =
        set_default_message["columns"].as_array().expect("columns should be an array");
    let set_status_column =
        set_columns.iter().find(|column| column["attname"] == "status").unwrap();
    let set_default_expression = set_status_column["default_expression"]
        .as_str()
        .expect("set default expression should be present");
    assert!(
        set_default_expression.contains("lower")
            && set_default_expression.contains("QUEUED")
            && set_default_expression.contains("text"),
        "set default expression should include the pg_get_expr output: {set_default_expression}"
    );

    let set_column_schemas = column_schemas_from_ddl_message(set_default_message);
    let set_status_schema =
        set_column_schemas.iter().find(|column| column.name == "status").unwrap();
    assert_eq!(set_status_schema.default_expression.as_deref(), Some(set_default_expression));

    let drop_columns =
        drop_default_message["columns"].as_array().expect("columns should be an array");
    let drop_status_column =
        drop_columns.iter().find(|column| column["attname"] == "status").unwrap();
    assert_eq!(drop_status_column["default_expression"], serde_json::Value::Null);

    let drop_column_schemas = column_schemas_from_ddl_message(drop_default_message);
    let drop_status_schema =
        drop_column_schemas.iter().find(|column| column.name == "status").unwrap();
    assert_eq!(drop_status_schema.default_expression, None);

    let mut introspection_client =
        PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let (transaction, _) = introspection_client
        .create_table_copy_slot(
            &test_slot_name("ddl_default_payload_read"),
            table_id,
            &Default::default(),
        )
        .await
        .unwrap();
    let (table_schema, _) = transaction.get_table_schema_with_identity(table_id).await.unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(drop_column_schemas, table_schema.column_schemas);
}

/// Captured fast-add values survive a different final default and use the same
/// column representation during initial copy.
#[tokio::test(flavor = "multi_thread")]
async fn schema_change_messages_capture_missing_values_separately_from_defaults() {
    // Use non-default display settings to exercise portable snapshot values.
    let database = spawn_source_database().await;
    let table_name = test_table_name("ddl_missing_values");
    let table = table_name.as_quoted_identifier();
    let table_id =
        database.create_table(table_name.clone(), true, &[("value", "integer")]).await.unwrap();
    database.run_sql(&format!("insert into {table} default values")).await.unwrap();
    let publication = "ddl_missing_values_pub";
    database.create_publication(publication, std::slice::from_ref(&table_name)).await.unwrap();
    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("ddl_missing_values_slot");
    let slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();
    database
        .client
        .as_ref()
        .unwrap()
        .batch_execute(
            "set extra_float_digits = -15; set datestyle = 'SQL, DMY';
             set intervalstyle = 'sql_standard'; set timezone = 'Asia/Kolkata';
             set bytea_output = 'escape'",
        )
        .await
        .unwrap();

    database
        .run_sql(&format!(
            "alter table {table}
             add column score integer default 1, alter column score set default 2,
             add column object_id oid default 1, alter column object_id set default 2,
             add column exact_float double precision default 1.23456789012345,
             alter column exact_float set default 3.456789012345,
             add column exact_real real default 1.234567,
             alter column exact_real set default 3.456789,
             add column negative_zero double precision default '-0'::double precision,
             alter column negative_zero set default 1,
             add column flag boolean default true, alter column flag set default false,
             add column label text default 'old''quoted\\path', alter column label set default \
             'new',
             add column day date default '2020-01-01', alter column day set default '2030-01-01',
             add column moment timestamptz default '2020-01-01 12:00:00+05:30',
             alter column moment set default '2030-01-01 12:00:00+05:30',
             add column span interval default '1 year 2 days 03:04:05',
             alter column span set default '2 years 3 days 04:05:06',
             add column binary_value bytea default '\\x6162',
             alter column binary_value set default '\\x6364',
             add column document jsonb default '{{\"key\": \"a\\\"b\"}}',
             alter column document set default '{{\"key\": 2}}',
             add column json_null jsonb default 'null',
             alter column json_null set default 'true',
             add column json_string json default '\"old\"',
             alter column json_string set default '\"new\"',
             add column items integer[] default array[1, 2],
             alter column items set default array[3]"
        ))
        .await
        .unwrap();

    let messages =
        collect_queued_ddl_messages(&mut client, publication, &slot_name, slot.consistent_point, 1)
            .await;
    let columns = column_schemas_from_ddl_message(&messages[0]);
    for (name, typ, current_default) in
        [("exact_float", "double precision", "3.456789012345"), ("exact_real", "real", "3.456789")]
    {
        let column = columns.iter().find(|column| column.name == name).unwrap();
        let missing = column.missing_value_expression.as_ref().unwrap();
        let default = column.default_expression.as_ref().unwrap();
        let row = database
            .client
            .as_ref()
            .unwrap()
            .query_one(
                &format!(
                    "select ({missing})::{typ} = {name}, ({default})::{typ} = \
                     ({current_default})::{typ}, current_setting('extra_float_digits') from \
                     {table}"
                ),
                &[],
            )
            .await
            .unwrap();
        assert!(row.get::<_, bool>(0));
        assert!(row.get::<_, bool>(1));
        assert_eq!(row.get::<_, String>(2), "-15");
    }
    let negative_zero = columns.iter().find(|column| column.name == "negative_zero").unwrap();
    let literal = negative_zero.missing_value_expression.as_ref().unwrap();
    let matches: bool = database
        .client
        .as_ref()
        .unwrap()
        .query_one(
            &format!(
                "select pg_catalog.float8send(({literal})::double precision) = \
                 pg_catalog.float8send(negative_zero) from {table}"
            ),
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(matches);
    for (name, typ) in [
        ("score", "integer"),
        ("object_id", "oid"),
        ("flag", "boolean"),
        ("label", "text"),
        ("day", "date"),
        ("moment", "timestamptz"),
        ("span", "interval"),
        ("document", "jsonb"),
        ("json_null", "jsonb"),
        ("json_string", "json"),
    ] {
        let column = columns.iter().find(|column| column.name == name).unwrap();
        let literal = column.missing_value_expression.as_ref().unwrap();
        let row = database
            .client
            .as_ref()
            .unwrap()
            .query_one(&format!("select ({literal})::{typ}::text, {name}::text from {table}"), &[])
            .await
            .unwrap();
        assert_eq!(row.get::<_, Option<String>>(0), row.get::<_, Option<String>>(1));
    }
    // A JSON array is not a PostgreSQL array literal; retain the established
    // portability fallback rather than inventing an incorrectly typed scalar.
    assert!(
        columns
            .iter()
            .find(|column| column.name == "items")
            .unwrap()
            .missing_value_expression
            .is_none()
    );

    // Bytea defaults render in canonical hex regardless of session
    // bytea_output, and retain the unsupported-missing-value fallback.
    let binary_column = columns.iter().find(|column| column.name == "binary_value").unwrap();
    assert_eq!(binary_column.default_expression.as_deref(), Some("'\\x6364'::bytea"));
    assert_eq!(binary_column.missing_value_expression, None);

    let mut copy_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let (transaction, _) = copy_client
        .create_table_copy_slot(
            &test_slot_name("ddl_missing_values_copy"),
            table_id,
            &Default::default(),
        )
        .await
        .unwrap();
    let (schema, _) = transaction.get_table_schema_with_identity(table_id).await.unwrap();
    transaction.commit().await.unwrap();
    assert_eq!(columns, schema.column_schemas);
    let settings = database
        .client
        .as_ref()
        .unwrap()
        .query_one(
            "select current_setting('datestyle'), current_setting('intervalstyle'), \
             current_setting('timezone'), current_setting('bytea_output')",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(settings.get::<_, String>(0), "SQL, DMY");
    assert_eq!(settings.get::<_, String>(1), "sql_standard");
    assert_eq!(settings.get::<_, String>(2), "Asia/Kolkata");
    assert_eq!(settings.get::<_, String>(3), "escape");
}

/// A heap rewrite in the adding statement stores the default in existing rows,
/// so the captured add-time default must still denote that stored value.
#[tokio::test(flavor = "multi_thread")]
async fn schema_change_messages_keep_backfill_default_after_heap_rewrite() {
    let database = spawn_source_database().await;
    let table_name = test_table_name("ddl_rewrite_backfill");
    let table = table_name.as_quoted_identifier();
    database.create_table(table_name.clone(), true, &[("marker", "integer")]).await.unwrap();
    database.run_sql(&format!("insert into {table} (marker) values (1)")).await.unwrap();
    let publication = "ddl_rewrite_backfill_pub";
    database.create_publication(publication, std::slice::from_ref(&table_name)).await.unwrap();
    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("ddl_rewrite_backfill");
    let slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();

    // Combine the new default with a table rewrite to exercise the fallback for
    // the rewritten row.
    database
        .run_sql(&format!(
            "alter table {table} add column score integer not null default 15,
             alter column marker type integer using marker + 0"
        ))
        .await
        .unwrap();

    let messages =
        collect_queued_ddl_messages(&mut client, publication, &slot_name, slot.consistent_point, 1)
            .await;
    let columns = column_schemas_from_ddl_message(&messages[0]);
    let score = columns.iter().find(|column| column.name == "score").unwrap();
    let initial_default = score.initial_default_expression().unwrap();
    let matches: bool = database
        .client
        .as_ref()
        .unwrap()
        .query_one(&format!("select ({initial_default})::integer = score from {table}"), &[])
        .await
        .unwrap()
        .get(0);
    assert!(matches);
}

/// Capture never runs user-defined JSON casts as the trigger owner, and still
/// emits the snapshot for columns whose missing values it cannot render.
#[tokio::test(flavor = "multi_thread")]
async fn schema_change_messages_do_not_evaluate_custom_missing_value_casts() {
    // This cast raises if capture evaluates it.
    let database = spawn_source_database().await;
    let table_name = test_table_name("ddl_custom_cast");
    database.create_table(table_name.clone(), true, &[("value", "integer")]).await.unwrap();
    database
        .run_sql(&format!("insert into {} default values", table_name.as_quoted_identifier()))
        .await
        .unwrap();
    database
        .create_publication("ddl_custom_cast_pub", std::slice::from_ref(&table_name))
        .await
        .unwrap();
    database
        .client
        .as_ref()
        .unwrap()
        .batch_execute(
            "create type public.ddl_custom as enum ('safe');
         create function public.ddl_custom_json(public.ddl_custom) returns json
         language plpgsql as $$ begin raise exception 'untrusted JSON cast executed'; end $$;
         create cast (public.ddl_custom as json) with function \
             public.ddl_custom_json(public.ddl_custom)",
        )
        .await
        .unwrap();
    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("ddl_custom_cast");
    let slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();

    database
        .run_sql(&format!(
            "alter table {} add column custom public.ddl_custom default 'safe',
         add column custom_array public.ddl_custom[] default array['safe'::public.ddl_custom]",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // The explicit conversion confirms that the fixture triggers the cast.
    let conversion = database
        .client
        .as_ref()
        .unwrap()
        .query_one(
            "select pg_catalog.array_to_json(attmissingval) from pg_catalog.pg_attribute
         where attrelid = $1::text::regclass and attname = 'custom'",
            &[&table_name.as_quoted_identifier()],
        )
        .await;
    assert_eq!(conversion.unwrap_err().as_db_error().unwrap().code().code(), "P0001");

    let (stream, _) = client
        .start_logical_replication("ddl_custom_cast_pub", &slot_name, slot.consistent_point, None)
        .await
        .unwrap();
    let messages = collect_ddl_messages(stream, 1).await;
    let columns = column_schemas_from_ddl_message(&messages[0]);
    for name in ["custom", "custom_array"] {
        let column = columns.iter().find(|column| column.name == name).unwrap();
        assert_eq!(column.missing_value_expression, None);
    }
}
