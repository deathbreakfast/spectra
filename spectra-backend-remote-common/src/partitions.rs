//! Retention pruning for ClickHouse tables partitioned by UTC day.
//!
//! Whole days before the cutoff go with `DROP PARTITION`, which removes their parts in one
//! metadata step. Only the cutoff's own day needs a row delete, and that mutation is limited
//! to its one partition.

use chrono::{DateTime, Utc};
use spectra_core::{Error, Result};

use crate::client::{datetime64_text, RemoteClient};
use crate::query_sql::escape_str;

/// Deletes rows of `table` matching `scope` (a trusted SQL predicate) with `ts < before`.
/// Returns the rows deleted.
pub(crate) async fn prune_day_partitions(
    client: &RemoteClient,
    table: &'static str,
    scope: &str,
    before: DateTime<Utc>,
) -> Result<u64> {
    let cutoff = format!(
        "toDateTime64('{}', 3, 'UTC')",
        escape_str(&datetime64_text(before))?
    );
    let sql = format!(
        "SELECT _partition_id AS c0, toString(count()) AS c1, \
         toString(toDate(max(ts), 'UTC') < toDate({cutoff}, 'UTC')) AS c2 \
         FROM {table} WHERE {scope} AND ts < {cutoff} GROUP BY _partition_id"
    );
    let mut deleted = 0_u64;
    for (partition, rows, whole) in client.query_strings(&sql).await? {
        if partition.is_empty()
            || !partition
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(Error::storage(format!(
                "unexpected partition id {partition:?} (operation=prune, table={table})"
            )));
        }
        let rows: u64 = rows
            .trim()
            .parse()
            .map_err(|e| Error::internal(format!("invalid partition row count {rows:?}: {e}")))?;
        if matches!(whole.trim(), "1" | "true") {
            client
                .execute(&format!(
                    "ALTER TABLE {table} DROP PARTITION ID '{partition}'"
                ))
                .await?;
        } else {
            client
                .execute(&format!(
                    "ALTER TABLE {table} DELETE IN PARTITION ID '{partition}' \
                     WHERE {scope} AND ts < {cutoff} SETTINGS mutations_sync = 1"
                ))
                .await?;
        }
        deleted += rows;
    }
    Ok(deleted)
}
