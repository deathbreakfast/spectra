//! Storage for the SQLite warehouse: one table per logical table, staging, swaps and deletes.
//!
//! Each warehouse table `T` in the catalog gets:
//!
//! - `wh_T`: sealed rows. `seq` (stable row order, kept across `VACUUM`), `day` (the shard's
//!   UTC day, `YYYY-MM-DD`), `ts` (event time or `valid_from`, epoch microseconds),
//!   `subject` (the subject field as text), `deleted` (export change rows), `_sample` (a
//!   stable per-row hash for sampling), then one typed column `f_<field>` per catalog field.
//!   Indexed on `(day, subject)`.
//! - `wh_T__staging`: the same columns plus `bucket_hour` (null for rolled-over event rows).
//!
//! `spectra_wh_shards` lists every sealed day with its row and bucket counts, and
//! `spectra_wh_staged_buckets` records which export buckets are staged (an empty bucket still
//! counts toward its day).

use chrono::{DateTime, NaiveDate, Utc};
use rusqlite::types::Value as SqlValue;
use rusqlite::{params, params_from_iter, Connection, OptionalExtension, Transaction};
use serde_json::Value;
use spectra_core::warehouse::relation::{CatalogTable, ValueType, WarehouseCatalog};
use spectra_core::warehouse::{ShardInfo, WarehouseRow};
use spectra_core::{validate_spectra_ident, Error, Result};

use super::key_string;
use crate::map_sqlite;

const MANIFEST_DDL: &str = r"
CREATE TABLE IF NOT EXISTS spectra_wh_shards (
    tbl TEXT NOT NULL,
    day TEXT NOT NULL,
    rows INTEGER NOT NULL,
    buckets INTEGER NOT NULL,
    PRIMARY KEY (tbl, day)
);
CREATE TABLE IF NOT EXISTS spectra_wh_staged_buckets (
    tbl TEXT NOT NULL,
    day TEXT NOT NULL,
    hour INTEGER NOT NULL,
    PRIMARY KEY (tbl, day, hour)
);
";

/// Columns every warehouse table has before its catalog fields, in insert order.
const FIXED_COLUMNS: &str = "day, ts, subject, deleted, _sample";

/// `"name"`, for an identifier that already passed [`validate_spectra_ident`].
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The sealed-rows table for `table`, quoted.
pub(super) fn shard_table(table: &str) -> Result<String> {
    validate_spectra_ident(table)?;
    Ok(quoted(&format!("wh_{table}")))
}

fn staging_table(table: &str) -> Result<String> {
    validate_spectra_ident(table)?;
    Ok(quoted(&format!("wh_{table}__staging")))
}

/// The column holding catalog field `field`, quoted.
pub(super) fn field_column(field: &str) -> Result<String> {
    validate_spectra_ident(field)?;
    Ok(quoted(&format!("f_{field}")))
}

fn sql_type(t: ValueType) -> &'static str {
    match t {
        ValueType::String => "TEXT",
        ValueType::Int | ValueType::Bool | ValueType::Timestamp => "INTEGER",
        ValueType::Float => "REAL",
    }
}

/// A day as stored in the `day` column. Clamped to years 1..=9999 so text order is day order.
pub(super) fn day_text(day: NaiveDate) -> String {
    let lo = NaiveDate::from_ymd_opt(1, 1, 1).unwrap_or(NaiveDate::MIN);
    let hi = NaiveDate::from_ymd_opt(9999, 12, 31).unwrap_or(NaiveDate::MAX);
    day.clamp(lo, hi).format("%Y-%m-%d").to_string()
}

/// Epoch microseconds, the stored form of every time.
pub(super) fn micros(ts: DateTime<Utc>) -> i64 {
    ts.timestamp_micros()
}

/// Parses an RFC 3339 text time to epoch microseconds.
pub(super) fn parse_micros(s: &str) -> Option<i64> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|t| t.with_timezone(&Utc).timestamp_micros())
}

/// A JSON value as bound to SQLite: bools as 0/1, arrays and objects as JSON text.
pub(super) fn sql_value(v: &Value) -> SqlValue {
    match v {
        Value::Null => SqlValue::Null,
        Value::Bool(b) => SqlValue::Integer(i64::from(*b)),
        Value::Number(n) => match (n.as_i64(), n.as_f64()) {
            (Some(i), _) => SqlValue::Integer(i),
            (None, Some(f)) => SqlValue::Real(f),
            (None, None) => SqlValue::Null,
        },
        Value::String(s) => SqlValue::Text(s.clone()),
        other => SqlValue::Text(other.to_string()),
    }
}

/// A field value as stored in a column of type `t`: timestamps as epoch microseconds when
/// they parse, everything else as [`sql_value`].
fn field_value(v: &Value, t: ValueType) -> SqlValue {
    match (t, v) {
        (ValueType::Timestamp, Value::String(s)) => {
            parse_micros(s).map_or_else(|| SqlValue::Text(s.clone()), SqlValue::Integer)
        }
        _ => sql_value(v),
    }
}

/// FNV-1a: a stable hash, so a sample seed reads the same rows in every process.
pub(super) fn fnv1a(seed: u64, bytes: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325_u64 ^ seed;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// A row's stable sampling hash: its time and fields.
fn row_hash(row: &WarehouseRow) -> i64 {
    let key = format!(
        "{}|{}",
        row.ts.timestamp_micros(),
        Value::Object(row.fields.clone())
    );
    fnv1a(0, key.as_bytes()) as i64
}

/// The catalog entry for a warehouse table, or a config error naming it.
pub(super) fn warehouse_table<'c>(
    catalog: &'c WarehouseCatalog,
    table: &str,
) -> Result<&'c CatalogTable> {
    catalog
        .table(table)
        .filter(|t| t.tier == spectra_core::warehouse::relation::TableTier::Warehouse)
        .ok_or_else(|| {
            Error::config(format!(
                "warehouse table {table} is not in the catalog (operation=sqlite_warehouse)"
            ))
        })
}

fn existing_columns(conn: &Connection, table: &str) -> Result<Vec<String>> {
    let mut stmt = conn
        .prepare(&format!("PRAGMA table_info({table})"))
        .map_err(map_sqlite)?;
    let names = stmt
        .query_map([], |r| r.get::<_, String>(1))
        .map_err(map_sqlite)?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(map_sqlite)?;
    Ok(names)
}

/// Creates the manifest and every catalog warehouse table, adding columns for new fields.
pub(super) fn ensure_schema(conn: &Connection, catalog: &WarehouseCatalog) -> Result<()> {
    conn.execute_batch(MANIFEST_DDL).map_err(map_sqlite)?;
    for table in catalog
        .tables()
        .filter(|t| t.tier == spectra_core::warehouse::relation::TableTier::Warehouse)
    {
        let main = shard_table(&table.name)?;
        let staging = staging_table(&table.name)?;
        let index = quoted(&format!("wh_{}_day_subject", table.name));
        let base = "seq INTEGER PRIMARY KEY, day TEXT NOT NULL, ts INTEGER NOT NULL, \
                    subject TEXT, deleted INTEGER NOT NULL DEFAULT 0, _sample INTEGER NOT NULL";
        conn.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {main} ({base});\n\
             CREATE INDEX IF NOT EXISTS {index} ON {main} (day, subject);\n\
             CREATE TABLE IF NOT EXISTS {staging} ({base}, bucket_hour INTEGER);"
        ))
        .map_err(map_sqlite)?;
        for t in [&main, &staging] {
            let have = existing_columns(conn, t)?;
            for f in &table.fields {
                let name = format!("f_{}", f.name);
                if !have.contains(&name) {
                    conn.execute_batch(&format!(
                        "ALTER TABLE {t} ADD COLUMN {} {}",
                        field_column(&f.name)?,
                        sql_type(f.value_type)
                    ))
                    .map_err(map_sqlite)?;
                }
            }
        }
    }
    Ok(())
}

fn field_list(table: &CatalogTable) -> Result<String> {
    let mut cols = FIXED_COLUMNS.to_string();
    for f in &table.fields {
        cols.push_str(", ");
        cols.push_str(&field_column(&f.name)?);
    }
    Ok(cols)
}

/// Appends `rows` to `table`'s staging for `day`, as one bucket when `bucket_hour` is set
/// (replacing whatever that bucket held).
pub(super) fn stage(
    conn: &mut Connection,
    table: &CatalogTable,
    day: NaiveDate,
    bucket_hour: Option<u8>,
    rows: &[WarehouseRow],
) -> Result<()> {
    let staging = staging_table(&table.name)?;
    let cols = field_list(table)?;
    let day = day_text(day);
    let placeholders = vec!["?"; 6 + table.fields.len()].join(", ");
    let insert = format!("INSERT INTO {staging} ({cols}, bucket_hour) VALUES ({placeholders})");
    let subject_field = table.subject.as_ref().map(|s| s.field.as_str());
    let tx = conn.transaction().map_err(map_sqlite)?;
    if let Some(hour) = bucket_hour {
        tx.execute(
            &format!("DELETE FROM {staging} WHERE day = ?1 AND bucket_hour = ?2"),
            params![day, hour],
        )
        .map_err(map_sqlite)?;
        tx.execute(
            "INSERT OR IGNORE INTO spectra_wh_staged_buckets (tbl, day, hour) VALUES (?1, ?2, ?3)",
            params![table.name, day, hour],
        )
        .map_err(map_sqlite)?;
    }
    {
        let mut stmt = tx.prepare(&insert).map_err(map_sqlite)?;
        for row in rows {
            let subject = subject_field
                .and_then(|f| row.fields.get(f))
                .and_then(key_string);
            let deleted = row.fields.get("deleted").and_then(Value::as_bool) == Some(true);
            let mut values = vec![
                SqlValue::Text(day.clone()),
                SqlValue::Integer(micros(row.ts)),
                subject.map_or(SqlValue::Null, SqlValue::Text),
                SqlValue::Integer(i64::from(deleted)),
                SqlValue::Integer(row_hash(row)),
            ];
            for f in &table.fields {
                let v = row.fields.get(&f.name).unwrap_or(&Value::Null);
                values.push(field_value(v, f.value_type));
            }
            values.push(bucket_hour.map_or(SqlValue::Null, |h| SqlValue::Integer(i64::from(h))));
            stmt.execute(params_from_iter(values)).map_err(map_sqlite)?;
        }
    }
    tx.commit().map_err(map_sqlite)
}

/// Replaces `(table, day)`'s shard with everything staged for that day, in one transaction.
///
/// Rows go in by time; ties keep staging order (rolled-over rows, then buckets by hour).
pub(super) fn swap(
    conn: &mut Connection,
    table: &CatalogTable,
    day: NaiveDate,
) -> Result<ShardInfo> {
    let main = shard_table(&table.name)?;
    let staging = staging_table(&table.name)?;
    let cols = field_list(table)?;
    let d = day_text(day);
    let tx = conn.transaction().map_err(map_sqlite)?;
    tx.execute(&format!("DELETE FROM {main} WHERE day = ?1"), [&d])
        .map_err(map_sqlite)?;
    let rows = tx
        .execute(
            &format!(
                "INSERT INTO {main} ({cols}) SELECT {cols} FROM {staging} WHERE day = ?1 \
                 ORDER BY ts, bucket_hour IS NOT NULL, bucket_hour, seq"
            ),
            [&d],
        )
        .map_err(map_sqlite)?;
    tx.execute(&format!("DELETE FROM {staging} WHERE day = ?1"), [&d])
        .map_err(map_sqlite)?;
    let buckets: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM spectra_wh_staged_buckets WHERE tbl = ?1 AND day = ?2",
            params![table.name, d],
            |r| r.get(0),
        )
        .map_err(map_sqlite)?;
    tx.execute(
        "DELETE FROM spectra_wh_staged_buckets WHERE tbl = ?1 AND day = ?2",
        params![table.name, d],
    )
    .map_err(map_sqlite)?;
    tx.execute(
        "INSERT OR REPLACE INTO spectra_wh_shards (tbl, day, rows, buckets) VALUES (?1, ?2, ?3, ?4)",
        params![table.name, d, rows as i64, buckets],
    )
    .map_err(map_sqlite)?;
    tx.commit().map_err(map_sqlite)?;
    Ok(ShardInfo {
        table: table.name.clone(),
        day,
        rows: rows as u64,
        buckets: u16::try_from(buckets).unwrap_or(u16::MAX),
    })
}

/// Drops `(table, day)`'s shard and staging. Returns whether a shard existed.
pub(super) fn drop_day(
    conn: &mut Connection,
    table: &CatalogTable,
    day: NaiveDate,
) -> Result<bool> {
    let main = shard_table(&table.name)?;
    let staging = staging_table(&table.name)?;
    let d = day_text(day);
    let tx = conn.transaction().map_err(map_sqlite)?;
    tx.execute(&format!("DELETE FROM {main} WHERE day = ?1"), [&d])
        .map_err(map_sqlite)?;
    tx.execute(&format!("DELETE FROM {staging} WHERE day = ?1"), [&d])
        .map_err(map_sqlite)?;
    tx.execute(
        "DELETE FROM spectra_wh_staged_buckets WHERE tbl = ?1 AND day = ?2",
        params![table.name, d],
    )
    .map_err(map_sqlite)?;
    let existed = tx
        .execute(
            "DELETE FROM spectra_wh_shards WHERE tbl = ?1 AND day = ?2",
            params![table.name, d],
        )
        .map_err(map_sqlite)?
        > 0;
    tx.commit().map_err(map_sqlite)?;
    Ok(existed)
}

fn delete_in(tx: &Transaction<'_>, target: &str, column: &str, ids: &str) -> Result<u64> {
    tx.execute(
        &format!(
            "DELETE FROM {target} WHERE CAST({column} AS TEXT) IN (SELECT value FROM json_each(?1))"
        ),
        [ids],
    )
    .map(|n| n as u64)
    .map_err(map_sqlite)
}

/// Deletes every staged and sealed row of `table` whose `subject_field` is one of
/// `subject_ids`, updates the shard row counts, then compacts the file with `VACUUM`.
pub(super) fn delete_subjects(
    conn: &mut Connection,
    table: &CatalogTable,
    subject_field: &str,
    subject_ids: &[String],
) -> Result<u64> {
    let column = if table
        .subject
        .as_ref()
        .is_some_and(|s| s.field == subject_field)
    {
        "subject".to_string()
    } else if table.field_named(subject_field).is_some() {
        field_column(subject_field)?
    } else {
        return Ok(0);
    };
    let main = shard_table(&table.name)?;
    let staging = staging_table(&table.name)?;
    let ids = serde_json::to_string(subject_ids)?;
    let tx = conn.transaction().map_err(map_sqlite)?;
    let removed = delete_in(&tx, &main, &column, &ids)? + delete_in(&tx, &staging, &column, &ids)?;
    tx.execute(
        &format!(
            "UPDATE spectra_wh_shards SET rows = \
             (SELECT COUNT(*) FROM {main} WHERE {main}.day = spectra_wh_shards.day) WHERE tbl = ?1"
        ),
        [&table.name],
    )
    .map_err(map_sqlite)?;
    tx.commit().map_err(map_sqlite)?;
    if removed > 0 {
        conn.execute_batch("VACUUM").map_err(map_sqlite)?;
    }
    Ok(removed)
}

/// The shards held for `table`, oldest first.
pub(super) fn manifest(conn: &Connection, table: &str) -> Result<Vec<ShardInfo>> {
    let mut stmt = conn
        .prepare("SELECT day, rows, buckets FROM spectra_wh_shards WHERE tbl = ?1 ORDER BY day")
        .map_err(map_sqlite)?;
    let rows = stmt
        .query_map([table], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })
        .map_err(map_sqlite)?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(map_sqlite)?;
    rows.into_iter()
        .map(|(day, rows, buckets)| {
            let day = NaiveDate::parse_from_str(&day, "%Y-%m-%d")
                .map_err(|e| Error::internal(format!("bad shard day {day}: {e}")))?;
            Ok(ShardInfo {
                table: table.to_string(),
                day,
                rows: rows as u64,
                buckets: u16::try_from(buckets).unwrap_or(u16::MAX),
            })
        })
        .collect()
}

/// Whether `(table, day)` is sealed.
pub(super) fn is_sealed(conn: &Connection, table: &str, day: NaiveDate) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT 1 FROM spectra_wh_shards WHERE tbl = ?1 AND day = ?2",
        params![table, day_text(day)],
        |_| Ok(()),
    )
    .optional()
    .map(|r| r.is_some())
}

/// Sealed rows of `table` in days `first..=last`.
pub(super) fn count_rows(
    conn: &Connection,
    table: &str,
    first: NaiveDate,
    last: NaiveDate,
) -> std::result::Result<u64, rusqlite::Error> {
    let main = shard_table(table).map_err(|e| rusqlite::Error::ToSqlConversionFailure(e.into()))?;
    conn.query_row(
        &format!("SELECT COUNT(*) FROM {main} WHERE day BETWEEN ?1 AND ?2"),
        params![day_text(first), day_text(last)],
        |r| r.get::<_, i64>(0),
    )
    .map(|n| n as u64)
}
