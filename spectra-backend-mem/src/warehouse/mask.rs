//! Masks personal fields in what a run returns, the way the events tier does.

use std::cmp::Ordering;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;

use serde_json::Value;
use spectra_core::warehouse::plan::{Measure, PlanOutput, ValidatedPlan};
use spectra_core::{stand_in_labels, PII_MASK};

use super::exec::{cmp_total, key_string};

fn mask(v: &mut Value) {
    if !v.is_null() {
        *v = Value::String(PII_MASK.to_string());
    }
}

/// Row output and `min`/`max` of a personal field become [`PII_MASK`]; personal group-by
/// values become stand-in labels, salted fresh for each run, and the groups are re-sorted so
/// their order doesn't follow the raw values.
pub(super) fn mask_output(plan: &ValidatedPlan, rows: &mut [Vec<Value>]) {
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
