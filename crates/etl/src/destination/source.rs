//! Source WAL history used to qualify durable destination replay positions.

use std::fmt::Write;

use etl_postgres::slots::EtlReplicationSlot;
use pg_escape::quote_literal;
use tokio_postgres::{Client, SimpleQueryMessage, SimpleQueryRow};

use crate::{
    bail,
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
    pipeline::PipelineId,
    schema::PgLsn,
    store::{TableState, TableStates},
};

/// Indicates missing or malformed WAL identity metadata without logging server
/// payloads.
fn invalid_history() -> EtlError {
    etl_error!(ErrorKind::SourceSchemaError, "Invalid source WAL history")
}

/// Reads the first row on the exact connection that will start replication.
async fn first_row(client: &Client, command: &str) -> EtlResult<Option<SimpleQueryRow>> {
    Ok(client.simple_query(command).await?.into_iter().find_map(|message| match message {
        SimpleQueryMessage::Row(row) => Some(row),
        _ => None,
    }))
}

/// Identity commands must return a row.
async fn query_row(client: &Client, command: &str) -> EtlResult<SimpleQueryRow> {
    first_row(client, command).await?.ok_or_else(invalid_history)
}

/// Reads a required result field.
fn field<'a>(row: &'a SimpleQueryRow, name: &str) -> EtlResult<&'a str> {
    row.try_get(name)?.ok_or_else(invalid_history)
}

/// Parses PostgreSQL's pair of unsigned 32-bit hexadecimal WAL offsets.
fn parse_lsn(value: &str) -> EtlResult<PgLsn> {
    let (hi, lo) = value.split_once('/').ok_or_else(invalid_history)?;
    let parse = |s: &str| {
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(invalid_history());
        }
        u32::from_str_radix(s, 16).map_err(|_| invalid_history())
    };
    Ok(PgLsn::from((u64::from(parse(hi)?) << 32) | u64::from(parse(lo)?)))
}

/// A synchronized table must be able to account for all progress reported
/// by an existing slot. Before the first apply checkpoint, the handoff itself
/// covers changes delivered by the table-sync worker.
pub(crate) fn verify_slot_progress(
    state: &TableState,
    checkpoint: Option<PgLsn>,
    confirmed: PgLsn,
) -> EtlResult<()> {
    let safe = match state {
        TableState::Ready => checkpoint,
        TableState::SyncDone { lsn, .. } => checkpoint.max(Some(*lsn)),
        _ => return Ok(()),
    };
    if safe.is_none_or(|lsn| confirmed > lsn) {
        bail!(
            ErrorKind::InvalidState,
            "Apply slot is ahead of durable progress",
            "Reset all table states and the apply checkpoint for a full resync".to_owned()
        );
    }
    Ok(())
}

/// A source connection offered to destinations before startup or worker resume.
///
/// Identity and slot checks use the same session that ETL will use to
/// inspect or consume the source. Neither check changes slot progress.
#[derive(Clone, Copy)]
pub struct ReplicationSource<'a> {
    client: &'a Client,
}

impl<'a> ReplicationSource<'a> {
    /// Wraps the connected logical replication session.
    pub(crate) fn new(client: &'a Client) -> Self {
        Self { client }
    }

    /// Reads the cluster identity, database OID, WAL tip and timeline history.
    pub async fn history(self) -> EtlResult<SourceWalHistory> {
        let identity = query_row(self.client, "IDENTIFY_SYSTEM").await?;
        let system_id: u64 =
            field(&identity, "systemid")?.parse().map_err(|_| invalid_history())?;
        let timeline: u32 = field(&identity, "timeline")?.parse().map_err(|_| invalid_history())?;
        let tip = parse_lsn(field(&identity, "xlogpos")?)?;

        let database = query_row(
            self.client,
            "select oid, extract(epoch from pg_postmaster_start_time())::text as server_start
             from pg_database where datname = current_database()",
        )
        .await?;
        let database_oid: u32 = field(&database, "oid")?.parse().map_err(|_| invalid_history())?;
        let server_start = field(&database, "server_start")?;

        let history = if timeline > 1 {
            let row = query_row(self.client, &format!("TIMELINE_HISTORY {timeline}")).await?;
            field(&row, "content")?.to_owned()
        } else {
            String::new()
        };

        SourceWalHistory::parse(system_id, database_oid, timeline, tip, &history, server_start)
    }

    /// Checks the existing permanent apply slot before adopting durable state.
    ///
    /// The slot must belong to this database, be idle and retain the WAL
    /// required by every synchronized table. This neither creates nor advances
    /// a slot. The apply worker must still recheck progress before streaming.
    pub async fn verify_apply_slot(
        self,
        pipeline_id: &PipelineId,
        checkpoint: Option<PgLsn>,
        states: &TableStates,
    ) -> EtlResult<()> {
        let (_, confirmed) = self.apply_slot_positions(pipeline_id).await?;
        for state in states.values() {
            verify_slot_progress(state, checkpoint, confirmed)?;
        }

        Ok(())
    }

    /// During preparation only, trust the existing legacy writer's feedback.
    /// A restart position beyond durable progress can indicate a new slot.
    /// An older restart position alone cannot prove continuity, so this check
    /// must never replace strict admission once ownership is established.
    pub(crate) async fn verify_legacy_feedback(
        self,
        pipeline_id: &PipelineId,
        checkpoint: Option<PgLsn>,
        states: &TableStates,
        expected: PgLsn,
    ) -> EtlResult<()> {
        let (restart, confirmed) = self.apply_slot_positions(pipeline_id).await?;
        if expected != confirmed {
            bail!(ErrorKind::InvalidState, "Apply slot changed during legacy startup");
        }
        for state in states.values() {
            verify_slot_progress(state, checkpoint, restart)?;
        }

        Ok(())
    }

    /// Reads the WAL retention and feedback positions from a single snapshot.
    async fn apply_slot_positions(self, pipeline_id: &PipelineId) -> EtlResult<(PgLsn, PgLsn)> {
        let slot: String = EtlReplicationSlot::for_apply_worker(pipeline_id).try_into()?;
        let sql = format!(
            "select active, restart_lsn, confirmed_flush_lsn from pg_catalog.pg_replication_slots \
             s
             where slot_name = {} and database = current_database()
               and slot_type = 'logical' and plugin = 'pgoutput' and not temporary
               and restart_lsn is not null and confirmed_flush_lsn is not null
               and wal_status in ('reserved', 'extended')
               and to_jsonb(s)->>'invalidation_reason' is null",
            quote_literal(&slot)
        );

        let Some(row) = first_row(self.client, &sql).await? else {
            bail!(
                ErrorKind::InvalidState,
                "No usable permanent apply slot for this source database"
            );
        };
        if field(&row, "active")? == "t" {
            bail!(ErrorKind::ReplicationSlotInUse, "The apply slot is still in use");
        }

        let restart = parse_lsn(field(&row, "restart_lsn")?)?;
        let confirmed = parse_lsn(field(&row, "confirmed_flush_lsn")?)?;

        Ok((restart, confirmed))
    }
}

/// A database's current WAL branch, its ancestors and its observed flush
/// position.
#[derive(Debug)]
pub struct SourceWalHistory {
    /// Postmaster start time, stable across connections to the same process.
    server_start: String,
    /// Timeline ancestry including fork positions. Clones can share this key.
    branch: String,
    /// Length of each ancestor's branch key and its exclusive WAL end.
    ancestors: Vec<(usize, PgLsn)>,
    /// Exclusive end of the source WAL observed by this connection.
    tip: PgLsn,
}

impl SourceWalHistory {
    /// Returns the server start time as an opaque value for detecting restarts.
    ///
    /// A change also occurs on ordinary restarts. Equality alone cannot prove
    /// that two servers contain identical WAL.
    pub fn server_start(&self) -> &str {
        &self.server_start
    }

    /// Returns an opaque key for this database and its timeline ancestry.
    pub fn branch(&self) -> &str {
        &self.branch
    }

    /// Returns the exclusive end of the observed WAL.
    pub fn tip(&self) -> PgLsn {
        self.tip
    }

    /// Checks timeline ancestry and bounds for an exclusive end position.
    ///
    /// Independently restored copies can have identical system identifiers,
    /// database OIDs, timelines and fork points while containing different WAL.
    /// A match only rules out known divergences. Before reusing a watermark,
    /// independently verify the source history through that position (for
    /// example, with a content check) and check the replication slot for gaps.
    /// Neither a matching branch nor a later tip proves that the WAL is
    /// identical.
    pub fn is_compatible(&self, branch: &str, through: PgLsn) -> bool {
        through <= self.tip
            && (self.branch == branch
                || self
                    .ancestors
                    .iter()
                    .any(|&(len, fork)| self.branch.get(..len) == Some(branch) && through <= fork))
    }

    /// Builds branch keys from PostgreSQL history rows in chronological order.
    fn parse(
        system_id: u64,
        db: u32,
        timeline: u32,
        tip: PgLsn,
        history: &str,
        server_start: &str,
    ) -> EtlResult<Self> {
        let mut branch = format!("{system_id}/{db}");
        let mut ancestors = Vec::new();
        let mut previous = 0;
        let mut last_fork = PgLsn::from(0);

        for line in history.lines().map(str::trim).filter(|l| !l.is_empty() && !l.starts_with('#'))
        {
            let mut fields = line.split_ascii_whitespace();
            let ancestor: u32 =
                fields.next().and_then(|v| v.parse().ok()).ok_or_else(invalid_history)?;
            let fork = parse_lsn(fields.next().ok_or_else(invalid_history)?)?;

            if ancestor <= previous || ancestor >= timeline || fork < last_fork || fork > tip {
                return Err(invalid_history());
            }

            write!(branch, "/{ancestor}").unwrap();
            ancestors.push((branch.len(), fork));
            write!(branch, "@{fork}").unwrap();
            previous = ancestor;
            last_fork = fork;
        }

        if timeline == 0 || (timeline > 1 && ancestors.is_empty()) {
            return Err(invalid_history());
        }

        write!(branch, "/{timeline}").unwrap();

        Ok(Self { branch, ancestors, tip, server_start: server_start.to_owned() })
    }
}

#[cfg(test)]
mod tests {
    use crate::{destination::SourceWalHistory, schema::PgLsn};

    /// Builds one synthetic timeline at a known tip.
    fn history(timeline: u32, rows: &str) -> SourceWalHistory {
        SourceWalHistory::parse(9, 20, timeline, PgLsn::from(256), rows, "first").unwrap()
    }

    #[test]
    fn compares_exclusive_end_to_observed_tip_and_each_ancestor_fork() {
        let root = history(1, "");
        let child = history(3, "1 0/40 promotion");
        let later = history(8, "# history\n1\t0/40\told primary\n\n3 0/80 recovery");
        for (branch, limit) in [(&root, 64), (&child, 128), (&later, 256)] {
            assert!(later.is_compatible(branch.branch(), PgLsn::from(limit)));
            assert!(!later.is_compatible(branch.branch(), PgLsn::from(limit + 1)));
        }
        assert!(!root.is_compatible(child.branch(), PgLsn::from(1)));
    }

    #[test]
    fn distinguishes_cluster_database_and_siblings_with_reused_timeline_ids() {
        let original = history(2, "1 0/30");
        for (system, database, fork) in [(8, 20, "0/30"), (9, 21, "0/30"), (9, 20, "0/31")] {
            let other = SourceWalHistory::parse(
                system,
                database,
                2,
                PgLsn::from(256),
                &format!("1 {fork}"),
                "first",
            )
            .unwrap();
            assert!(!other.is_compatible(original.branch(), PgLsn::from(80)));
        }
    }

    #[test]
    fn independent_restores_can_share_all_timeline_coordinates() {
        let old = history(2, "1 0/30");
        let restored =
            SourceWalHistory::parse(9, 20, 2, PgLsn::from(512), "1 0/30", "second").unwrap();

        assert!(restored.is_compatible(old.branch(), old.tip()));
        assert_ne!(restored.server_start(), old.server_start());
    }

    #[test]
    fn crash_recovery_clones_can_match_without_a_timeline_switch() {
        let original = history(1, "");
        let clone = SourceWalHistory::parse(9, 20, 1, 512.into(), "", "second").unwrap();

        assert_eq!(original.branch(), clone.branch());
        assert!(clone.is_compatible(original.branch(), original.tip()));
        assert_ne!(original.server_start(), clone.server_start());
    }

    #[test]
    fn rejects_malformed_or_contradictory_history() {
        for rows in [
            "",
            "# only",
            "1",
            "1 0/",
            "1 /10",
            "1 0/é",
            "1 100000000/0",
            "1 0/100000000",
            "1 0/+1",
            "0 0/10",
            "3 0/10",
            "1 0/20\n1 0/30",
            "2 0/20\n1 0/30",
            "1 0/20\n2 0/10",
            "1 0/101",
        ] {
            assert!(SourceWalHistory::parse(9, 20, 3, PgLsn::from(256), rows, "first").is_err());
        }
    }
}
