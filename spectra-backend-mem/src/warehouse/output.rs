//! Rows, aggregates, funnels and retention grids for the in-memory warehouse.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, Datelike, Duration, Months, TimeZone, Timelike, Utc};
use serde_json::{json, Value};
use spectra_core::warehouse::plan::{Bucket, ColumnRef, Measure, SortKey};

use super::exec::{cmp_total, slot_value, ts_value, Slot, Tuple};

/// A JSON value ordered by [`cmp_total`], for sorted group keys.
#[derive(Debug, Clone)]
struct SortValue(Value);

impl PartialEq for SortValue {
    fn eq(&self, other: &Self) -> bool {
        cmp_total(&self.0, &other.0) == Ordering::Equal
    }
}
impl Eq for SortValue {}
impl PartialOrd for SortValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for SortValue {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_total(&self.0, &other.0)
    }
}

/// Resolves column references to tuple positions.
pub(super) struct Columns<'a> {
    pub aliases: &'a [String],
}

impl Columns<'_> {
    fn value(&self, tuple: &Tuple<'_>, col: &ColumnRef) -> Value {
        self.aliases
            .iter()
            .position(|a| *a == col.alias)
            .map_or(Value::Null, |i| slot_value(tuple[i], &col.field))
    }
}

/// Row output: projected columns, sorted, cut to `limit`.
pub(super) fn rows(
    cols: &Columns<'_>,
    tuples: &[Tuple<'_>],
    columns: &[ColumnRef],
    sort: &[SortKey],
    limit: usize,
) -> (Vec<String>, Vec<Vec<Value>>) {
    let mut keyed: Vec<(Vec<Value>, Vec<Value>)> = tuples
        .iter()
        .map(|t| {
            let keys = sort.iter().map(|s| cols.value(t, &s.column)).collect();
            let row = columns.iter().map(|c| cols.value(t, c)).collect();
            (keys, row)
        })
        .collect();
    keyed.sort_by(|(a, _), (b, _)| {
        sort.iter()
            .zip(a.iter().zip(b))
            .map(|(s, (x, y))| {
                let o = cmp_total(x, y);
                if s.desc {
                    o.reverse()
                } else {
                    o
                }
            })
            .find(|o| o.is_ne())
            .unwrap_or(Ordering::Equal)
    });
    keyed.truncate(limit);
    (
        columns.iter().map(ColumnRef::label).collect(),
        keyed.into_iter().map(|(_, r)| r).collect(),
    )
}

/// Start of the bucket holding `ts` (UTC; weeks start on Monday).
pub(super) fn bucket_start(ts: DateTime<Utc>, bucket: Bucket) -> DateTime<Utc> {
    let day = ts.date_naive();
    let midnight =
        |d: chrono::NaiveDate| Utc.from_utc_datetime(&d.and_time(chrono::NaiveTime::MIN));
    match bucket {
        Bucket::Hour => midnight(day) + Duration::hours(i64::from(ts.hour())),
        Bucket::Day => midnight(day),
        Bucket::Week => {
            midnight(day) - Duration::days(i64::from(day.weekday().num_days_from_monday()))
        }
        Bucket::Month => midnight(day.with_day(1).unwrap_or(day)),
    }
}

/// The bucket `n` periods after `start`.
pub(super) fn add_periods(start: DateTime<Utc>, bucket: Bucket, n: u32) -> DateTime<Utc> {
    match bucket {
        Bucket::Hour => start + Duration::hours(i64::from(n)),
        Bucket::Day => start + Duration::days(i64::from(n)),
        Bucket::Week => start + Duration::weeks(i64::from(n)),
        Bucket::Month => start.checked_add_months(Months::new(n)).unwrap_or(start),
    }
}

fn numbers(values: &[Value]) -> Vec<f64> {
    values.iter().filter_map(Value::as_f64).collect()
}

fn percentile(values: &[Value], p: f64) -> Value {
    let mut xs = numbers(values);
    if xs.is_empty() {
        return Value::Null;
    }
    xs.sort_by(f64::total_cmp);
    let rank = ((p * xs.len() as f64).ceil() as usize).clamp(1, xs.len());
    json!(xs[rank - 1])
}

fn measure(m: &Measure, rows: usize, values: &[Value]) -> Value {
    let present: Vec<Value> = values.iter().filter(|v| !v.is_null()).cloned().collect();
    match m {
        Measure::Count => json!(rows),
        Measure::CountDistinct(_) => {
            json!(present
                .into_iter()
                .map(SortValue)
                .collect::<BTreeSet<_>>()
                .len())
        }
        Measure::Sum(_) => {
            let xs = numbers(&present);
            if xs.is_empty() {
                Value::Null
            } else {
                json!(xs.iter().sum::<f64>())
            }
        }
        Measure::Avg(_) => {
            let xs = numbers(&present);
            if xs.is_empty() {
                Value::Null
            } else {
                json!(xs.iter().sum::<f64>() / xs.len() as f64)
            }
        }
        Measure::Min(_) => present
            .into_iter()
            .map(SortValue)
            .min()
            .map_or(Value::Null, |o| o.0),
        Measure::Max(_) => present
            .into_iter()
            .map(SortValue)
            .max()
            .map_or(Value::Null, |o| o.0),
        Measure::P50(_) => percentile(&present, 0.5),
        Measure::P90(_) => percentile(&present, 0.9),
        Measure::P99(_) => percentile(&present, 0.99),
    }
}

/// Aggregate output: `bucket` (when set), group-by columns, then measures, sorted by key.
pub(super) fn aggregate(
    cols: &Columns<'_>,
    tuples: &[Tuple<'_>],
    measures: &[Measure],
    group_by: &[ColumnRef],
    bucket: Option<Bucket>,
    limit: usize,
) -> (Vec<String>, Vec<Vec<Value>>) {
    let mut groups: BTreeMap<Vec<SortValue>, Vec<&Tuple<'_>>> = BTreeMap::new();
    for t in tuples {
        let mut key = Vec::with_capacity(group_by.len() + 1);
        if let Some(b) = bucket {
            let v = match t.first() {
                Some(Slot::Row(r)) => ts_value(bucket_start(r.ts, b)),
                _ => Value::Null,
            };
            key.push(SortValue(v));
        }
        key.extend(group_by.iter().map(|c| SortValue(cols.value(t, c))));
        groups.entry(key).or_default().push(t);
    }
    let mut columns: Vec<String> = Vec::new();
    if bucket.is_some() {
        columns.push("bucket".into());
    }
    columns.extend(group_by.iter().map(ColumnRef::label));
    columns.extend(measures.iter().map(Measure::label));
    let rows = groups
        .into_iter()
        .take(limit)
        .map(|(key, members)| {
            let mut row: Vec<Value> = key.into_iter().map(|k| k.0).collect();
            for m in measures {
                let values: Vec<Value> = m.column().map_or_else(Vec::new, |c| {
                    members.iter().map(|t| cols.value(t, c)).collect()
                });
                row.push(measure(m, members.len(), &values));
            }
            row
        })
        .collect();
    (columns, rows)
}

/// One step's events: subject id to sorted event times.
pub(super) type StepEvents = HashMap<String, Vec<DateTime<Utc>>>;

/// Funnel output: for each step, how many subjects reached it (`step`, `table`, `subjects`).
///
/// A subject reaches step `k` when, starting from one of their first-step events, each next
/// step has an event strictly later than the previous one and no later than `within` after
/// the start. The best start counts.
pub(super) fn funnel(
    tables: &[String],
    steps: &[StepEvents],
    within: Duration,
) -> (Vec<String>, Vec<Vec<Value>>) {
    let mut reached = vec![0_u64; steps.len()];
    if let Some(first) = steps.first() {
        for (subject, starts) in first {
            let mut best = 0;
            for &t0 in starts {
                let mut level = 1;
                let mut prev = t0;
                for step in &steps[1..] {
                    let next = step
                        .get(subject)
                        .and_then(|ts| ts.iter().find(|t| **t > prev && **t <= t0 + within));
                    match next {
                        Some(t) => {
                            prev = *t;
                            level += 1;
                        }
                        None => break,
                    }
                }
                best = best.max(level);
                if best == steps.len() {
                    break;
                }
            }
            for r in reached.iter_mut().take(best) {
                *r += 1;
            }
        }
    }
    let rows = reached
        .iter()
        .enumerate()
        .map(|(i, n)| vec![json!(i + 1), json!(tables[i]), json!(n)])
        .collect();
    (vec!["step".into(), "table".into(), "subjects".into()], rows)
}

/// Retention output: per cohort period (a subject's first cohort event), the cohort size and
/// how many of them have a returning event in each of the `periods` periods from the cohort's.
pub(super) fn retention(
    cohort: &StepEvents,
    returning: &StepEvents,
    period: Bucket,
    periods: u8,
) -> (Vec<String>, Vec<Vec<Value>>) {
    let mut cohorts: BTreeMap<DateTime<Utc>, Vec<&String>> = BTreeMap::new();
    for (subject, ts) in cohort {
        if let Some(first) = ts.iter().min() {
            cohorts
                .entry(bucket_start(*first, period))
                .or_default()
                .push(subject);
        }
    }
    let rows = cohorts
        .into_iter()
        .map(|(start, subjects)| {
            let mut row = vec![ts_value(start), json!(subjects.len())];
            for k in 0..u32::from(periods) {
                let from = add_periods(start, period, k);
                let to = add_periods(start, period, k + 1);
                let n = subjects
                    .iter()
                    .filter(|s| {
                        returning
                            .get(**s)
                            .is_some_and(|ts| ts.iter().any(|t| *t >= from && *t < to))
                    })
                    .count();
                row.push(json!(n));
            }
            row
        })
        .collect();
    let mut columns = vec!["cohort".to_string(), "subjects".to_string()];
    columns.extend((0..periods).map(|k| format!("period_{k}")));
    (columns, rows)
}
