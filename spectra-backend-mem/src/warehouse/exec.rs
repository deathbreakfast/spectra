//! Loading shards, sampling, joins and filters for the in-memory warehouse.

use std::cmp::Ordering;
use std::collections::HashMap;

use chrono::{DateTime, Duration as ChronoDuration, NaiveDate, SecondsFormat, Utc};
use serde_json::{json, Value};
use spectra_core::warehouse::plan::{Direction, JoinKind, ResolvedJoin, Sample, WindowPick};
use spectra_core::warehouse::WarehouseRow;
use spectra_core::GridFilterOperator;

/// One alias's value in a joined row: a row, a null (no match), or a window count.
#[derive(Debug, Clone, Copy)]
pub(super) enum Slot<'r> {
    Row(&'r WarehouseRow),
    Null,
    Count(u64),
}

/// A joined row: one slot per alias, base first, then joins in plan order.
pub(super) type Tuple<'r> = Vec<Slot<'r>>;

/// Formats a timestamp the way every warehouse output shows one.
pub(super) fn ts_value(ts: DateTime<Utc>) -> Value {
    Value::String(ts.to_rfc3339_opts(SecondsFormat::Secs, true))
}

/// The value of `field` in `slot`. `ts` and `valid_from` read the row's time.
pub(super) fn slot_value(slot: Slot<'_>, field: &str) -> Value {
    match slot {
        Slot::Row(r) => match field {
            "ts" | "valid_from" => ts_value(r.ts),
            _ => r.fields.get(field).cloned().unwrap_or(Value::Null),
        },
        Slot::Null => Value::Null,
        Slot::Count(n) if field == "count" => json!(n),
        Slot::Count(_) => Value::Null,
    }
}

/// A join or subject key as text; `None` for nulls and non-scalar values.
pub(super) fn key_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn as_time(v: &Value) -> Option<DateTime<Utc>> {
    v.as_str()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|t| t.with_timezone(&Utc))
}

/// Compares two non-null scalars of the same kind; `None` when they don't compare.
fn cmp_scalar(left: &Value, right: &Value) -> Option<Ordering> {
    match (left, right) {
        (Value::Number(x), Value::Number(y)) => x.as_f64()?.partial_cmp(&y.as_f64()?),
        (Value::String(x), Value::String(y)) => match (as_time(left), as_time(right)) {
            (Some(lt), Some(rt)) => Some(lt.cmp(&rt)),
            _ => Some(x.cmp(y)),
        },
        (Value::Bool(x), Value::Bool(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

/// A total order over JSON values for sorting and grouping: null, bool, number, text, other.
pub(super) fn cmp_total(a: &Value, b: &Value) -> Ordering {
    fn rank(v: &Value) -> u8 {
        match v {
            Value::Null => 0,
            Value::Bool(_) => 1,
            Value::Number(_) => 2,
            Value::String(_) => 3,
            _ => 4,
        }
    }
    rank(a)
        .cmp(&rank(b))
        .then_with(|| cmp_scalar(a, b).unwrap_or(Ordering::Equal))
}

/// Whether `value` passes `op operand`. A null passes only `is_empty`; text matches are
/// case-sensitive.
pub(super) fn matches(value: &Value, op: GridFilterOperator, operand: &Value) -> bool {
    use GridFilterOperator as Op;
    let text = |f: fn(&str, &str) -> bool| match (value.as_str(), operand.as_str()) {
        (Some(v), Some(o)) => f(v, o),
        _ => false,
    };
    match op {
        Op::IsEmpty => value.is_null() || value.as_str() == Some(""),
        Op::IsNotEmpty => !(value.is_null() || value.as_str() == Some("")),
        _ if value.is_null() => false,
        Op::Equals => cmp_scalar(value, operand) == Some(Ordering::Equal),
        Op::DoesNotEqual => cmp_scalar(value, operand).is_some_and(Ordering::is_ne),
        Op::Contains => text(|v, o| v.contains(o)),
        Op::StartsWith => text(|v, o| v.starts_with(o)),
        Op::EndsWith => text(|v, o| v.ends_with(o)),
        Op::GreaterThan => cmp_scalar(value, operand) == Some(Ordering::Greater),
        Op::GreaterThanOrEqual => cmp_scalar(value, operand).is_some_and(Ordering::is_ge),
        Op::LessThan => cmp_scalar(value, operand) == Some(Ordering::Less),
        Op::LessThanOrEqual => cmp_scalar(value, operand).is_some_and(Ordering::is_le),
    }
}

/// FNV-1a: a stable hash, so a sample seed reads the same rows in every process.
fn fnv1a(seed: u64, bytes: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325_u64 ^ seed;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// Whether a sample keeps the item identified by `key`.
pub(super) fn sampled_in(sample: Option<Sample>, key: &str) -> bool {
    sample.is_none_or(|s| fnv1a(s.seed, key.as_bytes()) % 100 < u64::from(s.percent))
}

/// A row's sampling key: its time and fields.
pub(super) fn row_key(row: &WarehouseRow) -> String {
    format!(
        "{}|{}",
        row.ts.timestamp_micros(),
        Value::Object(row.fields.clone())
    )
}

/// Days a join target must be read for, given the plan's days.
pub(super) fn target_days(
    kind: JoinKind,
    first: NaiveDate,
    last: NaiveDate,
) -> (NaiveDate, NaiveDate) {
    match kind {
        JoinKind::Inner | JoinKind::Left => (first, last),
        JoinKind::Window { within, .. } => {
            let pad = chrono::Days::new(within.as_secs().div_ceil(86_400));
            (
                first.checked_sub_days(pad).unwrap_or(NaiveDate::MIN),
                last.checked_add_days(pad).unwrap_or(NaiveDate::MAX),
            )
        }
        // An as-of join looks back to the latest change, however old.
        JoinKind::AsOf => (NaiveDate::MIN, last),
    }
}

fn is_deleted(row: &WarehouseRow) -> bool {
    row.fields.get("deleted").and_then(Value::as_bool) == Some(true)
}

/// Applies one join to every tuple. `from` is the index of the alias the join starts from.
pub(super) fn apply_join<'r>(
    tuples: Vec<Tuple<'r>>,
    join: &ResolvedJoin,
    from: usize,
    target: &'r [WarehouseRow],
) -> Vec<Tuple<'r>> {
    let mut index: HashMap<String, Vec<&'r WarehouseRow>> = HashMap::new();
    for row in target {
        if let Some(k) = row.fields.get(&join.to_field).and_then(key_string) {
            index.entry(k).or_default().push(row);
        }
    }
    for rows in index.values_mut() {
        rows.sort_by_key(|r| r.ts);
    }
    let mut out = Vec::with_capacity(tuples.len());
    for tuple in tuples {
        let key = key_string(&slot_value(tuple[from], &join.from_field));
        let matched: &[&WarehouseRow] = key
            .as_ref()
            .and_then(|k| index.get(k))
            .map_or(&[], Vec::as_slice);
        let base_ts = match tuple[from] {
            Slot::Row(r) => Some(r.ts),
            _ => None,
        };
        let push = |out: &mut Vec<Tuple<'r>>, slot: Slot<'r>| {
            let mut t = tuple.clone();
            t.push(slot);
            out.push(t);
        };
        match join.kind {
            JoinKind::Inner => {
                for m in matched {
                    push(&mut out, Slot::Row(m));
                }
            }
            JoinKind::Left => {
                if matched.is_empty() {
                    push(&mut out, Slot::Null);
                }
                for m in matched {
                    push(&mut out, Slot::Row(m));
                }
            }
            JoinKind::Window {
                within,
                direction,
                pick,
            } => {
                let within = ChronoDuration::from_std(within).unwrap_or(ChronoDuration::MAX);
                let hits: Vec<&WarehouseRow> = match base_ts {
                    None => Vec::new(),
                    Some(t) => matched
                        .iter()
                        .copied()
                        .filter(|m| match direction {
                            Direction::After => m.ts > t && m.ts <= t + within,
                            Direction::Before => m.ts >= t - within && m.ts < t,
                        })
                        .collect(),
                };
                match pick {
                    WindowPick::First => {
                        push(&mut out, hits.first().map_or(Slot::Null, |m| Slot::Row(m)))
                    }
                    WindowPick::Last => {
                        push(&mut out, hits.last().map_or(Slot::Null, |m| Slot::Row(m)))
                    }
                    WindowPick::Count => push(&mut out, Slot::Count(hits.len() as u64)),
                    WindowPick::All => {
                        if hits.is_empty() {
                            push(&mut out, Slot::Null);
                        }
                        for m in hits {
                            push(&mut out, Slot::Row(m));
                        }
                    }
                }
            }
            JoinKind::AsOf => {
                let pick = base_ts.and_then(|t| matched.iter().rev().find(|m| m.ts <= t));
                let slot = match pick {
                    Some(m) if !is_deleted(m) => Slot::Row(m),
                    _ => Slot::Null,
                };
                push(&mut out, slot);
            }
        }
    }
    out
}
