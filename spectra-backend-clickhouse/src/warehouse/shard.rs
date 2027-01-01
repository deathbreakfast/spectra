//! Rows to and from the staging tables: typed columns, the subject, and the sample key.

use chrono::NaiveDate;
use serde_json::{json, Map, Value};
use spectra_backend_remote_common::datetime64_text;
use spectra_core::warehouse::plan::key_string;
use spectra_core::warehouse::relation::{CatalogTable, ValueType};
use spectra_core::warehouse::WarehouseRow;
use spectra_core::Result;

use super::ddl::field_column;

/// `bucket_hour` for rows staged by a seal of the whole day (not an export bucket).
pub(super) const WHOLE_DAY: i16 = -1;

/// FNV-1a over the row's time and fields: a stable, evenly spread `SAMPLE BY` key.
fn sample_key(row: &WarehouseRow) -> u64 {
    let text = format!(
        "{}|{}",
        row.ts.timestamp_micros(),
        Value::Object(row.fields.clone())
    );
    let mut h = 0xcbf2_9ce4_8422_2325_u64;
    for b in text.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// A field value as its column's type; anything that doesn't fit is stored as null.
fn typed(value: Option<&Value>, ty: ValueType) -> Value {
    let Some(v) = value.filter(|v| !v.is_null()) else {
        return Value::Null;
    };
    match ty {
        ValueType::String => {
            key_string(v).map_or_else(|| Value::String(v.to_string()), Value::String)
        }
        ValueType::Int => v
            .as_i64()
            .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            .map_or(Value::Null, |n| json!(n)),
        ValueType::Float => v
            .as_f64()
            .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            .map_or(Value::Null, |n| json!(n)),
        ValueType::Bool => v.as_bool().map_or(Value::Null, Value::Bool),
        ValueType::Timestamp => v
            .as_str()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map_or(Value::Null, |t| {
                Value::String(datetime64_text(t.with_timezone(&chrono::Utc)))
            }),
    }
}

/// `rows` as `JSONEachRow` lines for `table`'s staging table.
pub(super) fn json_each_row(
    table: &CatalogTable,
    day: NaiveDate,
    bucket_hour: i16,
    rows: &[WarehouseRow],
) -> Result<String> {
    let mut out = String::new();
    for row in rows {
        let subject = table
            .subject
            .as_ref()
            .and_then(|s| row.fields.get(&s.field))
            .and_then(key_string)
            .unwrap_or_default();
        let deleted = row.fields.get("deleted").and_then(Value::as_bool) == Some(true);
        let mut obj = Map::new();
        obj.insert("day".into(), json!(day.to_string()));
        obj.insert("ts".into(), json!(datetime64_text(row.ts)));
        obj.insert("subject".into(), json!(subject));
        obj.insert("bucket_hour".into(), json!(bucket_hour));
        obj.insert("_sample".into(), json!(sample_key(row)));
        obj.insert("deleted".into(), json!(u8::from(deleted)));
        for f in &table.fields {
            obj.insert(
                field_column(&f.name)?,
                typed(row.fields.get(&f.name), f.value_type),
            );
        }
        out.push_str(&Value::Object(obj).to_string());
        out.push('\n');
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use spectra_core::warehouse::relation::KeyKind;

    #[test]
    fn rows_become_typed_columns_with_subject() {
        let table = CatalogTable::events("checkout_event")
            .in_warehouse()
            .key("account_id", ValueType::String, KeyKind::Pseudonymous)
            .field("amount_cents", ValueType::Int)
            .subject("account_id", "account");
        let ts = Utc
            .with_ymd_and_hms(2026, 11, 1, 10, 0, 0)
            .single()
            .expect("ts");
        let row = WarehouseRow::new(
            ts,
            json!({"account_id": "a1", "amount_cents": 1000, "extra": 1}),
        );
        let day = NaiveDate::from_ymd_opt(2026, 11, 1).expect("day");
        let line = json_each_row(&table, day, WHOLE_DAY, &[row]).expect("row");
        let v: Value = serde_json::from_str(line.trim()).expect("json");
        assert_eq!(v["subject"], json!("a1"));
        assert_eq!(v["f_amount_cents"], json!(1000));
        assert_eq!(v["ts"], json!("2026-11-01 10:00:00.000"));
        assert_eq!(v["bucket_hour"], json!(-1));
        assert!(v.get("f_extra").is_none());
    }

    #[test]
    fn values_that_do_not_fit_are_null() {
        assert_eq!(typed(Some(&json!("x")), ValueType::Int), Value::Null);
        assert_eq!(typed(Some(&json!(5)), ValueType::String), json!("5"));
        assert_eq!(typed(None, ValueType::Bool), Value::Null);
    }
}
