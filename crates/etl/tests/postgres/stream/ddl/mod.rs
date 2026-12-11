//! Logical replication and replay of schema changes.
//!
//! The shared assertions compare the initial stream with a replay from the same
//! LSN, including DDL markers and their transaction boundaries.

mod ordering;
mod publication;
mod relations;

use std::time::Duration;

use etl::{
    postgres::{ReplicationMessageStream, client::PgReplicationClient},
    test_utils::pipeline::test_slot_name,
};
use etl_postgres::tokio::test_utils::PgDatabase;
use futures::StreamExt;
use postgres_replication::protocol::{LogicalReplicationMessage, ReplicationMessage};
use serde_json::Value as JsonValue;
use tokio::{pin, time::timeout};
use tokio_postgres::{Client, types::PgLsn};

/// A decoded marker whose DDL variant retains its logical-message LSN.
#[derive(Debug, PartialEq, Eq)]
enum StreamMarker {
    Begin(PgLsn),
    DdlMessage(PgLsn, u32, Option<String>, Vec<String>),
    Relation(u32, Vec<String>),
    Insert(u32),
    Truncate(Vec<u32>),
    Commit(PgLsn),
}

/// The expected protocol shape, excluding dynamic logical-message LSN values.
#[derive(Debug, PartialEq, Eq)]
enum ExpectedStreamMarker {
    Begin,
    DdlMessage(u32, Option<String>, Vec<String>),
    Relation(u32, Vec<String>),
    Insert(u32),
    Truncate(Vec<u32>),
    Commit,
}

impl StreamMarker {
    /// Returns the stable protocol shape without the dynamic message LSN.
    fn expected(&self) -> ExpectedStreamMarker {
        match self {
            Self::Begin(_) => ExpectedStreamMarker::Begin,
            Self::DdlMessage(_, table_id, publication_name, columns) => {
                ExpectedStreamMarker::DdlMessage(
                    *table_id,
                    publication_name.clone(),
                    columns.clone(),
                )
            }
            Self::Relation(table_id, columns) => {
                ExpectedStreamMarker::Relation(*table_id, columns.clone())
            }
            Self::Insert(table_id) => ExpectedStreamMarker::Insert(*table_id),
            Self::Truncate(table_ids) => ExpectedStreamMarker::Truncate(table_ids.clone()),
            Self::Commit(_) => ExpectedStreamMarker::Commit,
        }
    }
}

/// Collects protocol markers while preserving their decoded order.
async fn collect_stream_markers(
    stream: ReplicationMessageStream,
    expected_count: usize,
) -> Vec<StreamMarker> {
    timeout(Duration::from_secs(10), async {
        let mut markers = Vec::with_capacity(expected_count);

        pin!(stream);
        while markers.len() < expected_count {
            let event = stream
                .next()
                .await
                .expect("Logical replication stream ended unexpectedly")
                .expect("Failed to decode logical replication data");

            let ReplicationMessage::XLogData(event) = event else {
                continue;
            };

            match event.data() {
                LogicalReplicationMessage::Begin(begin) => {
                    markers.push(StreamMarker::Begin(PgLsn::from(begin.final_lsn())));
                }
                LogicalReplicationMessage::Commit(commit) => {
                    markers.push(StreamMarker::Commit(PgLsn::from(commit.commit_lsn())));
                }
                LogicalReplicationMessage::Message(message) => {
                    let prefix = message.prefix().expect("Message prefix should decode");
                    if prefix != "supabase_etl_ddl" {
                        continue;
                    }

                    let json: JsonValue = serde_json::from_slice(message.content())
                        .expect("DDL message should be valid JSON");
                    let table_id = json["oid"]
                        .as_u64()
                        .and_then(|oid| u32::try_from(oid).ok())
                        .expect("DDL message should contain a PostgreSQL table OID");
                    let publication_name = json["publication_name"].as_str().map(ToOwned::to_owned);
                    let column_names = json["columns"]
                        .as_array()
                        .expect("DDL message columns should be an array")
                        .iter()
                        .map(|column| {
                            column["attname"]
                                .as_str()
                                .expect("DDL message column should have attname")
                                .to_owned()
                        })
                        .collect();

                    markers.push(StreamMarker::DdlMessage(
                        PgLsn::from(message.message_lsn()),
                        table_id,
                        publication_name,
                        column_names,
                    ));
                }
                LogicalReplicationMessage::Relation(relation) => {
                    let table_id = relation.rel_id();
                    let column_names = relation
                        .columns()
                        .iter()
                        .map(|column| {
                            column.name().expect("Relation column name should decode").to_owned()
                        })
                        .collect();

                    markers.push(StreamMarker::Relation(table_id, column_names));
                }
                LogicalReplicationMessage::Insert(insert) => {
                    markers.push(StreamMarker::Insert(insert.rel_id()));
                }
                LogicalReplicationMessage::Truncate(truncate) => {
                    markers.push(StreamMarker::Truncate(truncate.rel_ids().to_vec()));
                }
                _ => {}
            }
        }

        markers
    })
    .await
    .expect("Timed out while collecting logical replication markers")
}

/// Asserts an initial decoding session and a no-feedback replay from the same
/// LSN.
async fn assert_stream_markers_and_replay(
    initial_client: PgReplicationClient,
    initial_stream: ReplicationMessageStream,
    database: &PgDatabase<Client>,
    publication_name: &str,
    slot_name: &str,
    start_lsn: PgLsn,
    expected: &[ExpectedStreamMarker],
) {
    let initial_markers = collect_stream_markers(initial_stream, expected.len()).await;
    let initial_shapes = initial_markers.iter().map(StreamMarker::expected).collect::<Vec<_>>();
    assert_eq!(initial_shapes, expected);

    let mut transaction_commit_lsn = None;
    for marker in &initial_markers {
        match marker {
            StreamMarker::Begin(commit_lsn) => {
                assert!(transaction_commit_lsn.replace(*commit_lsn).is_none());
            }
            StreamMarker::DdlMessage(message_lsn, ..) => {
                let commit_lsn =
                    transaction_commit_lsn.expect("DDL message must be inside a transaction");
                assert_ne!(*message_lsn, PgLsn::from(0_u64));
                assert!(*message_lsn <= commit_lsn);
            }
            StreamMarker::Commit(commit_lsn) => {
                assert_eq!(transaction_commit_lsn.take(), Some(*commit_lsn));
            }
            _ => {}
        }
    }
    assert!(transaction_commit_lsn.is_none());

    let ddl_lsns = initial_markers
        .iter()
        .filter_map(|marker| match marker {
            StreamMarker::DdlMessage(message_lsn, ..) => Some(*message_lsn),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert!(ddl_lsns.windows(2).all(|window| window[0] < window[1]));

    drop(initial_client);
    database.wait_for_slot_inactive(slot_name).await;

    let replay_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let (replay_stream, _) = replay_client
        .start_logical_replication(publication_name, slot_name, start_lsn, None)
        .await
        .unwrap();
    let replay_markers = collect_stream_markers(replay_stream, expected.len()).await;
    assert_eq!(replay_markers, initial_markers);
}

/// Starts a logical replication stream whose slot can be replayed from its
/// consistent point without sending feedback.
async fn start_replayable_stream(
    database: &PgDatabase<Client>,
    publication_name: &str,
    slot_suffix: &str,
) -> (PgReplicationClient, ReplicationMessageStream, String, PgLsn) {
    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name(slot_suffix);
    let start_lsn =
        client.create_slot(&slot_name, &Default::default()).await.unwrap().consistent_point;
    let (stream, feedback) = client
        .start_logical_replication(publication_name, &slot_name, start_lsn, None)
        .await
        .unwrap();
    assert!(feedback.is_none());

    (client, stream, slot_name, start_lsn)
}
