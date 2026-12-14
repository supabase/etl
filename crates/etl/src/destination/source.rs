//! Source WAL history used to qualify durable destination replay positions.

use std::fmt::Write;

use tokio_postgres::{Client, SimpleQueryMessage, SimpleQueryRow};

use crate::{
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
    schema::PgLsn,
};

/// Indicates missing or malformed WAL identity metadata without logging server
/// payloads.
fn invalid_history() -> EtlError {
    etl_error!(ErrorKind::SourceSchemaError, "Invalid source WAL history")
}

/// Reads one protocol result row on the exact connection that will start
/// replication.
async fn query_row(client: &Client, command: &str) -> EtlResult<SimpleQueryRow> {
    client
        .simple_query(command)
        .await?
        .into_iter()
        .find_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(row),
            _ => None,
        })
        .ok_or_else(invalid_history)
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

/// A source connection offered to destinations before startup or worker resume.
///
/// Reading its WAL history is opt-in. The handle exposes only source identity
/// and uses the same session that ETL will use to inspect or consume the
/// source.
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
            "select oid from pg_database where datname = current_database()",
        )
        .await?;
        let database_oid: u32 = field(&database, "oid")?.parse().map_err(|_| invalid_history())?;
        let history = if timeline > 1 {
            let row = query_row(self.client, &format!("TIMELINE_HISTORY {timeline}")).await?;
            field(&row, "content")?.to_owned()
        } else {
            String::new()
        };
        SourceWalHistory::parse(system_id, database_oid, timeline, tip, &history)
    }
}

/// A database's current WAL branch, its ancestors and its observed flush
/// position.
#[derive(Debug)]
pub struct SourceWalHistory {
    /// Stable branch identity including ancestor fork positions.
    branch: String,
    /// Length of each ancestor's branch key and its exclusive WAL end.
    ancestors: Vec<(usize, PgLsn)>,
    /// Exclusive end of the source WAL observed by this connection.
    tip: PgLsn,
}

impl SourceWalHistory {
    /// Returns an opaque, persistable identity for this database and WAL
    /// branch.
    pub fn branch(&self) -> &str {
        &self.branch
    }

    /// Returns the exclusive end of the observed WAL.
    pub fn tip(&self) -> PgLsn {
        self.tip
    }

    /// Whether this history contains all WAL bytes before an exclusive end
    /// position on a previously observed branch.
    pub fn contains(&self, branch: &str, through: PgLsn) -> bool {
        through <= self.tip
            && (self.branch == branch
                || self
                    .ancestors
                    .iter()
                    .any(|&(len, fork)| self.branch.get(..len) == Some(branch) && through <= fork))
    }

    /// Builds branch keys from PostgreSQL history rows in chronological order.
    fn parse(system_id: u64, db: u32, timeline: u32, tip: PgLsn, history: &str) -> EtlResult<Self> {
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
        Ok(Self { branch, ancestors, tip })
    }
}

#[cfg(test)]
mod tests {
    use crate::{destination::SourceWalHistory, schema::PgLsn};

    /// Builds one synthetic timeline at a known tip.
    fn history(timeline: u32, rows: &str) -> SourceWalHistory {
        SourceWalHistory::parse(9, 20, timeline, PgLsn::from(256), rows).unwrap()
    }

    #[test]
    fn compares_exclusive_end_to_observed_tip_and_each_ancestor_fork() {
        let root = history(1, "");
        let child = history(3, "1 0/40 promotion");
        let later = history(8, "# history\n1\t0/40\told primary\n\n3 0/80 recovery");
        for (branch, limit) in [(&root, 64), (&child, 128), (&later, 256)] {
            assert!(later.contains(branch.branch(), PgLsn::from(limit)));
            assert!(!later.contains(branch.branch(), PgLsn::from(limit + 1)));
        }
        assert!(!root.contains(child.branch(), PgLsn::from(1)));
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
            )
            .unwrap();
            assert!(!other.contains(original.branch(), PgLsn::from(80)));
        }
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
            assert!(SourceWalHistory::parse(9, 20, 3, PgLsn::from(256), rows).is_err());
        }
    }
}
