//! Logical message readers shared by the replication tests.
//!
//! Counting messages and reading DDL payloads directly lets these cases check
//! what PostgreSQL emits before the pipeline applies it.

use std::{collections::HashMap, time::Duration};

use etl::{
    postgres::{ReplicationMessageStream, client::PgReplicationClient},
    schema::ColumnSchema,
};
use etl_postgres::type_utils::convert_type_oid_to_type;
use futures::StreamExt;
use postgres_replication::protocol::{LogicalReplicationMessage, ReplicationMessage};
use serde_json::Value as JsonValue;
use tokio::{pin, time::timeout};
use tokio_postgres::types::PgLsn;

use crate::replication::MessageCounts;

/// Builds the column schemas described by a captured DDL payload.
pub(super) fn column_schemas_from_ddl_message(message: &JsonValue) -> Vec<ColumnSchema> {
    let primary_key_positions: HashMap<i32, i32> = message["identity"]["primary_key_attnums"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(index, attnum)| (attnum.as_i64().unwrap() as i32, i32::try_from(index + 1).unwrap()))
        .collect();

    let mut columns = message["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|column| {
            ColumnSchema::new(
                column["attname"].as_str().unwrap().to_owned(),
                convert_type_oid_to_type(column["atttypid"].as_u64().unwrap() as u32),
                column["atttypmod"].as_i64().unwrap() as i32,
                column["attnum"].as_i64().unwrap() as i32,
                !column["attnotnull"].as_bool().unwrap(),
            )
            .with_primary_key_ordinal_position(
                primary_key_positions.get(&(column["attnum"].as_i64().unwrap() as i32)).copied(),
            )
            .with_default_expression_option(
                column["default_expression"].as_str().map(ToOwned::to_owned),
            )
            .with_missing_value_expression(
                column["missing_value_expression"].as_str().map(ToOwned::to_owned),
            )
        })
        .collect::<Vec<_>>();
    columns.sort_by_key(|column| column.ordinal_position);

    columns
}

/// Counts each message kind until the caller's condition holds or the stream
/// ends.
pub(super) async fn count_replication_messages<F>(
    stream: ReplicationMessageStream,
    mut should_stop: F,
) -> MessageCounts
where
    F: FnMut(&MessageCounts) -> bool,
{
    let mut counts = MessageCounts::default();

    pin!(stream);
    while let Some(event) = stream.next().await {
        if let Ok(event) = event {
            match event {
                ReplicationMessage::XLogData(event) => match event.data() {
                    LogicalReplicationMessage::Begin(_) => counts.begin_count += 1,
                    LogicalReplicationMessage::Commit(_) => counts.commit_count += 1,
                    LogicalReplicationMessage::Origin(_) => counts.origin_count += 1,
                    LogicalReplicationMessage::Message(message) => {
                        counts.message_count += 1;
                        if message.prefix().is_ok_and(|prefix| prefix == "supabase_etl_ddl") {
                            counts.ddl_message_count += 1;
                        }
                    }
                    LogicalReplicationMessage::Relation(_) => counts.relation_count += 1,
                    LogicalReplicationMessage::Type(_) => counts.type_count += 1,
                    LogicalReplicationMessage::Insert(_) => counts.insert_count += 1,
                    LogicalReplicationMessage::Update(_) => counts.update_count += 1,
                    LogicalReplicationMessage::Delete(_) => counts.delete_count += 1,
                    LogicalReplicationMessage::Truncate(_) => counts.truncate_count += 1,
                    _ => counts.other_count += 1,
                },
                _ => counts.other_count += 1,
            }
        }

        if should_stop(&counts) {
            break;
        }
    }

    counts
}

/// Reads ETL's DDL payloads, skipping unrelated logical messages.
pub(super) async fn collect_ddl_messages(
    stream: ReplicationMessageStream,
    expected_count: usize,
) -> Vec<JsonValue> {
    let mut messages = Vec::with_capacity(expected_count);

    pin!(stream);
    while messages.len() < expected_count {
        let event = timeout(Duration::from_secs(10), stream.next())
            .await
            .expect("timed out while waiting for logical replication data")
            .expect("logical replication stream ended unexpectedly")
            .expect("failed to decode logical replication data");

        let ReplicationMessage::XLogData(event) = event else {
            continue;
        };

        let LogicalReplicationMessage::Message(message) = event.data() else {
            continue;
        };

        let prefix = message.prefix().expect("message prefix should decode");
        if prefix != "supabase_etl_ddl" {
            continue;
        }

        let json =
            serde_json::from_slice(message.content()).expect("ddl message should be valid json");
        println!("{json}");
        messages.push(json);
    }

    messages
}

/// Starts reading after DDL is queued so setup cannot trigger the sender's
/// idle timeout.
pub(super) async fn collect_queued_ddl_messages(
    client: &mut PgReplicationClient,
    publication: &str,
    slot_name: &str,
    start_lsn: PgLsn,
    expected_count: usize,
) -> Vec<JsonValue> {
    let (stream, _) =
        client.start_logical_replication(publication, slot_name, start_lsn, None).await.unwrap();

    collect_ddl_messages(stream, expected_count).await
}
