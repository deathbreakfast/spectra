//! ClickHouse DDL for canonical Spectra tables.
//!
//! `ts` is `DateTime64(3, 'UTC')` and both tables are partitioned by UTC day, so retention
//! drops whole partitions. Events are partitioned by table name as well, because each table
//! keeps its own `retention_days` and a day-only partition holds every table's rows.

use spectra_core::{EVENTS_TABLE, METRICS_TABLE};

/// ClickHouse metrics table DDL (MergeTree, JSON labels as String).
pub fn metrics_ddl() -> String {
    metrics_ddl_named(METRICS_TABLE)
}

/// ClickHouse events table DDL.
pub fn events_ddl() -> String {
    events_ddl_named(EVENTS_TABLE)
}

/// [`metrics_ddl`] for a table called `name` (the migration builds a copy beside the old one).
pub(crate) fn metrics_ddl_named(name: &str) -> String {
    format!(
        r"
CREATE TABLE IF NOT EXISTS {name} (
    name String,
    kind String,
    value Float64,
    labels String,
    ts DateTime64(3, 'UTC'),
    correlation_id Nullable(String)
) ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(ts)
ORDER BY (name, ts)
"
    )
}

/// [`events_ddl`] for a table called `name`.
pub(crate) fn events_ddl_named(name: &str) -> String {
    format!(
        r"
CREATE TABLE IF NOT EXISTS {name} (
    table_name String,
    fields String,
    ts DateTime64(3, 'UTC'),
    correlation_id Nullable(String)
) ENGINE = MergeTree()
PARTITION BY (table_name, toYYYYMMDD(ts))
ORDER BY (table_name, ts)
"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tables_partition_by_day_with_typed_ts() {
        let metrics = metrics_ddl();
        assert!(metrics.contains("ts DateTime64(3, 'UTC')"));
        assert!(metrics.contains("PARTITION BY toYYYYMMDD(ts)"));
        let events = events_ddl();
        assert!(events.contains("ts DateTime64(3, 'UTC')"));
        assert!(events.contains("PARTITION BY (table_name, toYYYYMMDD(ts))"));
    }
}
