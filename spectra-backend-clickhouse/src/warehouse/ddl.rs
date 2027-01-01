//! Physical names and DDL for warehouse tables.
//!
//! Each logical table `t` is two ClickHouse tables with the same structure: `wh_t` holds the
//! sealed shards and `wh_t__staging` holds rows waiting for a seal. Both are
//! `PARTITION BY day ORDER BY (subject, ts, _sample) SAMPLE BY _sample`, so a seal, a drop and
//! a deletion each touch one partition and previews can read a deterministic sample.
//! `spectra_wh_shards` records which shards exist, so a sealed day with no rows still counts.

use spectra_core::warehouse::relation::{CatalogTable, ValueType};
use spectra_core::{validate_spectra_ident, Result};

/// The shard registry table.
pub(super) const SHARDS: &str = "spectra_wh_shards";

/// `wh_<table>`, checked as an identifier.
pub(super) fn shard_table(table: &str) -> Result<String> {
    validate_spectra_ident(table)?;
    Ok(format!("wh_{table}"))
}

/// `wh_<table>__staging`.
pub(super) fn staging_table(table: &str) -> Result<String> {
    Ok(format!("{}__staging", shard_table(table)?))
}

/// The physical column for a catalog field.
pub(super) fn field_column(field: &str) -> Result<String> {
    validate_spectra_ident(field)?;
    Ok(format!("f_{field}"))
}

/// The ClickHouse type for a field of `value_type` (every field may be missing, so nullable).
pub(super) fn column_type(value_type: ValueType) -> &'static str {
    match value_type {
        ValueType::String => "Nullable(String)",
        ValueType::Int => "Nullable(Int64)",
        ValueType::Float => "Nullable(Float64)",
        ValueType::Bool => "Nullable(Bool)",
        ValueType::Timestamp => "Nullable(DateTime64(3, 'UTC'))",
    }
}

fn table_ddl(name: &str, table: &CatalogTable) -> Result<String> {
    let mut columns = vec![
        "day Date".to_string(),
        "ts DateTime64(3, 'UTC')".to_string(),
        "subject String".to_string(),
        "bucket_hour Int16".to_string(),
        "_sample UInt64".to_string(),
        "deleted UInt8".to_string(),
    ];
    for f in &table.fields {
        columns.push(format!(
            "`{}` {}",
            field_column(&f.name)?,
            column_type(f.value_type)
        ));
    }
    Ok(format!(
        "CREATE TABLE IF NOT EXISTS `{name}` (\n    {}\n) ENGINE = MergeTree() \
         PARTITION BY day ORDER BY (subject, ts, _sample) SAMPLE BY _sample",
        columns.join(",\n    ")
    ))
}

/// DDL for `table`'s shard and staging tables.
pub(super) fn warehouse_ddl(table: &CatalogTable) -> Result<[String; 2]> {
    Ok([
        table_ddl(&shard_table(&table.name)?, table)?,
        table_ddl(&staging_table(&table.name)?, table)?,
    ])
}

/// DDL for the shard registry.
pub(super) fn shards_ddl() -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {SHARDS} (table_name String, day Date, buckets UInt16, \
         sealed_at DateTime64(3, 'UTC')) ENGINE = ReplacingMergeTree(sealed_at) \
         ORDER BY (table_name, day)"
    )
}

/// The partition id of `day` under `PARTITION BY day`: `yyyymmdd`.
pub(super) fn partition_id(day: chrono::NaiveDate) -> String {
    day.format("%Y%m%d").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use spectra_core::warehouse::relation::KeyKind;

    #[test]
    fn typed_columns_and_day_partitions() {
        let t = CatalogTable::events("checkout_event")
            .in_warehouse()
            .key("order_id", ValueType::String, KeyKind::Id)
            .field("amount_cents", ValueType::Int);
        let [main, staging] = warehouse_ddl(&t).expect("ddl");
        assert!(main.contains("`wh_checkout_event`"));
        assert!(staging.contains("`wh_checkout_event__staging`"));
        assert!(main.contains("`f_order_id` Nullable(String)"));
        assert!(main.contains("`f_amount_cents` Nullable(Int64)"));
        assert!(main.contains("PARTITION BY day ORDER BY (subject, ts, _sample)"));
        assert_eq!(
            partition_id(chrono::NaiveDate::from_ymd_opt(2026, 11, 1).expect("day")),
            "20261101"
        );
    }

    #[test]
    fn refuses_names_that_are_not_identifiers() {
        assert!(shard_table("bad name; DROP").is_err());
        assert!(field_column("x`y").is_err());
    }
}
