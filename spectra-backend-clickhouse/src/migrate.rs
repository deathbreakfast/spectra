//! One-time copy-and-swap from the old layout (text `ts`, no partitions) to the day-partitioned
//! `DateTime64` tables.
//!
//! Runs on connect. When `ts` is still `String`, it builds `<table>_v2` with the new DDL,
//! copies every row with `ts` parsed as UTC, swaps the two with `EXCHANGE TABLES` (atomic on
//! the default `Atomic` database engine) and drops the old copy. A run that stopped half way
//! leaves the original table untouched, and the next connect starts over. Rows written by
//! other processes between the copy and the swap are lost, so migrate with writers stopped.

use spectra_backend_remote_common::RemoteClient;
use spectra_core::{Error, Result};

/// One table to migrate: its name, the new DDL for a given name, and its column list.
pub(crate) struct TsMigration {
    pub table: &'static str,
    pub ddl: fn(&str) -> String,
    pub columns: &'static [&'static str],
}

/// Migrates `m.table` if its `ts` column is still text. Returns whether it migrated.
pub(crate) async fn migrate_ts(client: &RemoteClient, m: &TsMigration) -> Result<bool> {
    let table = m.table;
    let staging = format!("{table}_v2");
    let rows = client
        .query_strings(&format!(
            "SELECT type AS c0, '' AS c1, '' AS c2 FROM system.columns \
             WHERE database = currentDatabase() AND table = '{table}' AND name = 'ts'"
        ))
        .await?;
    let Some((ty, _, _)) = rows.into_iter().next() else {
        return Err(Error::storage(format!("{table} has no ts column")));
    };
    // A leftover copy from an interrupted run (or the old data after a swap that stopped
    // before its drop) is never the live table, so it's safe to drop.
    client
        .execute(&format!("DROP TABLE IF EXISTS {staging}"))
        .await?;
    if ty.trim() != "String" {
        return Ok(false);
    }
    tracing::info!(table, "spectra.clickhouse.migrate_ts.start");
    client.execute(&(m.ddl)(&staging)).await?;
    let cols = m.columns.join(", ");
    let select = m
        .columns
        .iter()
        .map(|c| {
            if *c == "ts" {
                "parseDateTime64BestEffort(ts, 3, 'UTC')".to_string()
            } else {
                (*c).to_string()
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    client
        .execute(&format!(
            "INSERT INTO {staging} ({cols}) SELECT {select} FROM {table}"
        ))
        .await?;
    client
        .execute(&format!("EXCHANGE TABLES {table} AND {staging}"))
        .await?;
    client.execute(&format!("DROP TABLE {staging}")).await?;
    tracing::info!(table, "spectra.clickhouse.migrate_ts.done");
    Ok(true)
}

/// The metrics table.
pub(crate) const METRICS: TsMigration = TsMigration {
    table: spectra_core::METRICS_TABLE,
    ddl: crate::ddl::metrics_ddl_named,
    columns: &["name", "kind", "value", "labels", "ts", "correlation_id"],
};

/// The events table.
pub(crate) const EVENTS: TsMigration = TsMigration {
    table: spectra_core::EVENTS_TABLE,
    ddl: crate::ddl::events_ddl_named,
    columns: &["table_name", "fields", "ts", "correlation_id"],
};
