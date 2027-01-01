//! Shared helpers every warehouse backend uses on what a run returns: the total order over
//! JSON values that sorts groups, join keys as text, and masking of personal fields.

use std::cmp::Ordering;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;

use chrono::{DateTime, Utc};
use serde_json::Value;

use super::{Measure, PlanOutput, ValidatedPlan};
use crate::{stand_in_labels, PII_MASK};

/// A join or subject key as text; `None` for nulls and non-scalar values.
pub fn key_string(v: &Value) -> Option<String> {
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
pub fn cmp_scalar(left: &Value, right: &Value) -> Option<Ordering> {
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
pub fn cmp_total(a: &Value, b: &Value) -> Ordering {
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

fn mask(v: &mut Value) {
    if !v.is_null() {
        *v = Value::String(PII_MASK.to_string());
    }
}

/// Row output and `min`/`max` of a personal field become [`PII_MASK`]; personal group-by
/// values become stand-in labels, salted fresh for each run, and the groups are re-sorted so
/// their order doesn't follow the raw values.
pub fn mask_output(plan: &ValidatedPlan, rows: &mut [Vec<Value>]) {
    match &plan.plan().output {
        PlanOutput::Rows { columns, .. } => {
            for (i, c) in columns.iter().enumerate() {
                if plan.is_pii(c) {
                    for r in rows.iter_mut() {
                        mask(&mut r[i]);
                    }
                }
            }
        }
        PlanOutput::Aggregate {
            measures,
            group_by,
            bucket,
        } => {
            let first_group = usize::from(bucket.is_some());
            let first_measure = first_group + group_by.len();
            let salt = RandomState::new().hash_one(0_u8);
            let mut relabeled = false;
            for (k, c) in group_by.iter().enumerate() {
                if !plan.is_pii(c) {
                    continue;
                }
                let i = first_group + k;
                let raw: Vec<String> = rows.iter().filter_map(|r| key_string(&r[i])).collect();
                let labels = stand_in_labels(&c.field, raw.iter().map(String::as_str), salt);
                for r in rows.iter_mut() {
                    if let Some(value) = key_string(&r[i]) {
                        r[i] = Value::String(labels.label(&value).unwrap_or(PII_MASK).to_string());
                    }
                }
                relabeled = true;
            }
            for (k, m) in measures.iter().enumerate() {
                let personal = m.column().is_some_and(|c| plan.is_pii(c));
                if personal && matches!(m, Measure::Min(_) | Measure::Max(_)) {
                    for r in rows.iter_mut() {
                        mask(&mut r[first_measure + k]);
                    }
                }
            }
            if relabeled {
                rows.sort_by(|a, b| {
                    a[..first_measure]
                        .iter()
                        .zip(&b[..first_measure])
                        .map(|(x, y)| cmp_total(x, y))
                        .find(|o| o.is_ne())
                        .unwrap_or(Ordering::Equal)
                });
            }
        }
        PlanOutput::Funnel { .. } | PlanOutput::Retention { .. } => {}
    }
}
