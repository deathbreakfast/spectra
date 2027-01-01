//! In-memory warehouse: runs plans in Rust. The reference every other backend must match.
//!
//! Shards and staging live in process memory. [`MemWarehouse::run`] reads sealed shards only:
//!
//! - **Days.** The base table and inner and left join targets read the plan's days. A window
//!   join target also reads enough days either side to cover its window; an as-of join target
//!   reads every shard up to the last day, so it can look back to the latest change.
//!   Funnel and retention steps read the plan's days.
//! - **Joins** match on equal keys (text form; nulls never match). A window join keeps rows
//!   with `row.ts < joined.ts <= row.ts + within` (after) or `row.ts - within <= joined.ts <
//!   row.ts` (before). An as-of join takes the latest joined row with `ts` (its `valid_from`)
//!   at or before the row's `ts`, and treats a `deleted: true` row as no match. Every kind
//!   but inner keeps unmatched rows with nulls (a count of 0 for a counted window).
//! - **Filters** apply after the joins. A null passes only `is_empty`, and text matches are
//!   case-sensitive. Timestamps compare as times.
//! - **Sampling** keeps a stable share of base rows (or of subjects, for funnels and
//!   retention) chosen by the seed.
//! - **Aggregates:** `count` and `count_distinct` are integers; `sum`, `avg` and the
//!   percentiles (nearest rank) are floats; `min` and `max` keep the value's type. A measure
//!   with no non-null input is null.
//! - **Masking:** personal fields never come back raw. Row output and `min`/`max` of a
//!   personal field are `***`, and personal group-by values are stand-in labels (`Email 1`, …)
//!   salted per run.
//! - **Limits:** reading more than `max_rows_scanned` rows stops the run with
//!   [`RunError::LimitReached`]; results are cut to `max_result_rows`. The timeout isn't
//!   enforced, since nothing here blocks.
//!
//! # Examples
//!
//! ```
//! use chrono::{NaiveDate, TimeZone, Utc};
//! use serde_json::json;
//! use spectra_backend_mem::MemWarehouse;
//! use spectra_core::warehouse::{WarehouseBackend, WarehouseRow};
//!
//! # async fn demo() -> spectra_core::Result<()> {
//! let wh = MemWarehouse::new();
//! let day = NaiveDate::from_ymd_opt(2026, 11, 1).unwrap();
//! let ts = Utc.with_ymd_and_hms(2026, 11, 1, 9, 0, 0).unwrap();
//! wh.stage_rows("checkout_event", day, &[WarehouseRow::new(ts, json!({"status": "paid"}))])
//!     .await?;
//! // Staged rows are invisible until the swap.
//! let shard = wh.swap_shard("checkout_event", day).await?;
//! assert_eq!(shard.rows, 1);
//! # Ok(())
//! # }
//! ```

mod exec;
mod output;

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;

use async_trait::async_trait;
use chrono::{Duration, NaiveDate};
use parking_lot::RwLock;
use serde_json::Value;
use spectra_core::tier::Coverage;
use spectra_core::warehouse::plan::{
    CompiledPlan, JoinKind, LimitKind, PlanOutput, ResolvedStep, RunError, ValidatedPlan,
};
use spectra_core::warehouse::{
    ShardInfo, StagedBucket, WarehouseBackend, WarehouseResult, WarehouseRow,
};
use spectra_core::{Result, StorageEngineType};

use exec::{apply_join, key_string, matches, row_key, sampled_in, slot_value, target_days, Slot};
use output::{Columns, StepEvents};

#[derive(Debug, Default)]
struct Shard {
    rows: Vec<WarehouseRow>,
    buckets: u16,
}

#[derive(Debug, Default)]
struct Store {
    shards: BTreeMap<(String, NaiveDate), Shard>,
    staged_rows: HashMap<(String, NaiveDate), Vec<WarehouseRow>>,
    staged_buckets: BTreeMap<(String, StagedBucket), Vec<WarehouseRow>>,
}

impl Store {
    fn shard_rows(&self, table: &str, first: NaiveDate, last: NaiveDate) -> Vec<WarehouseRow> {
        self.shards
            .range((table.to_string(), first)..=(table.to_string(), last))
            .flat_map(|(_, s)| s.rows.iter().cloned())
            .collect()
    }
}

/// In-memory [`WarehouseBackend`] for tests and demos.
#[derive(Debug, Default)]
pub struct MemWarehouse {
    store: RwLock<Store>,
}

impl MemWarehouse {
    /// Creates an empty warehouse.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

/// Counts rows read and stops at the plan's ceiling.
struct Scan {
    scanned: u64,
    ceiling: u64,
}

impl Scan {
    fn take(
        &mut self,
        rows: Vec<WarehouseRow>,
    ) -> std::result::Result<Vec<WarehouseRow>, RunError> {
        self.scanned += rows.len() as u64;
        if self.scanned > self.ceiling {
            return Err(RunError::LimitReached {
                limit: LimitKind::RowsScanned,
                scanned: self.scanned,
            });
        }
        Ok(rows)
    }
}

fn step_events(
    store: &Store,
    scan: &mut Scan,
    plan: &ValidatedPlan,
    step: &ResolvedStep,
) -> std::result::Result<StepEvents, RunError> {
    let days = plan.plan().days;
    let rows = scan.take(store.shard_rows(&step.table, days.first, days.last))?;
    let sample = plan.plan().sample;
    let mut events = StepEvents::new();
    for row in &rows {
        let pass = step
            .filters
            .iter()
            .all(|f| matches(&slot_value(Slot::Row(row), &f.field), f.op, &f.value));
        let subject = slot_value(Slot::Row(row), &step.subject_field);
        if let (true, Some(subject)) = (pass, key_string(&subject)) {
            if sampled_in(sample, &subject) {
                events.entry(subject).or_default().push(row.ts);
            }
        }
    }
    for ts in events.values_mut() {
        ts.sort();
    }
    Ok(events)
}

fn explain(plan: &ValidatedPlan) -> (String, Vec<Value>) {
    let p = plan.plan();
    let mut text = String::new();
    let mut params = Vec::new();
    let mut param = |v: &Value| {
        params.push(v.clone());
        format!("?{}", params.len())
    };
    let _ = writeln!(
        text,
        "SCAN {} AS {} DAYS {}..={}",
        p.base.table, p.base.alias, p.days.first, p.days.last
    );
    for j in plan.joins() {
        let kind = match j.kind {
            JoinKind::Inner => "INNER".to_string(),
            JoinKind::Left => "LEFT".to_string(),
            JoinKind::AsOf => "AS OF".to_string(),
            JoinKind::Window {
                within,
                direction,
                pick,
            } => format!("WINDOW {}s {direction:?} TAKE {pick:?}", within.as_secs()),
        };
        let _ = writeln!(
            text,
            "JOIN {kind} {} AS {} ON {}.{} = {}.{}",
            j.table, j.alias, j.from_alias, j.from_field, j.alias, j.to_field
        );
    }
    for f in &p.filters {
        let placeholder = param(&f.value);
        let _ = writeln!(
            text,
            "WHERE {}.{} {:?} {placeholder}",
            f.alias, f.field, f.op
        );
    }
    for (i, s) in plan.steps().iter().enumerate() {
        let _ = write!(text, "STEP {} {} BY {}", i + 1, s.table, s.subject_field);
        for f in &s.filters {
            let placeholder = param(&f.value);
            let _ = write!(text, " WHERE {} {:?} {placeholder}", f.field, f.op);
        }
        text.push('\n');
    }
    let _ = write!(text, "OUTPUT {}", p.output.kind_name());
    if let Some(s) = p.sample {
        let _ = write!(text, "\nSAMPLE {}%", s.percent);
    }
    (text, params)
}

#[async_trait]
impl WarehouseBackend for MemWarehouse {
    fn engine_type(&self) -> StorageEngineType {
        StorageEngineType::Mem
    }

    async fn stage_rows(&self, table: &str, day: NaiveDate, rows: &[WarehouseRow]) -> Result<()> {
        self.store
            .write()
            .staged_rows
            .entry((table.to_string(), day))
            .or_default()
            .extend_from_slice(rows);
        Ok(())
    }

    async fn stage_bucket(
        &self,
        table: &str,
        bucket: StagedBucket,
        rows: &[WarehouseRow],
    ) -> Result<()> {
        self.store
            .write()
            .staged_buckets
            .insert((table.to_string(), bucket), rows.to_vec());
        Ok(())
    }

    async fn swap_shard(&self, table: &str, day: NaiveDate) -> Result<ShardInfo> {
        let mut store = self.store.write();
        let key = (table.to_string(), day);
        let mut rows = store.staged_rows.remove(&key).unwrap_or_default();
        let bucket_keys: Vec<_> = store
            .staged_buckets
            .keys()
            .filter(|(t, b)| t == table && b.day == day)
            .cloned()
            .collect();
        let buckets = bucket_keys.len() as u16;
        for k in bucket_keys {
            rows.extend(store.staged_buckets.remove(&k).unwrap_or_default());
        }
        rows.sort_by_key(|r| r.ts);
        let info = ShardInfo {
            table: table.to_string(),
            day,
            rows: rows.len() as u64,
            buckets,
        };
        store.shards.insert(key, Shard { rows, buckets });
        Ok(info)
    }

    async fn drop_shard(&self, table: &str, day: NaiveDate) -> Result<bool> {
        let mut store = self.store.write();
        let key = (table.to_string(), day);
        store.staged_rows.remove(&key);
        store
            .staged_buckets
            .retain(|(t, b), _| !(t == table && b.day == day));
        Ok(store.shards.remove(&key).is_some())
    }

    fn compile(&self, plan: &ValidatedPlan) -> Result<CompiledPlan> {
        let (text, params) = explain(plan);
        Ok(CompiledPlan::new(
            plan.clone(),
            StorageEngineType::Mem,
            text,
            params,
        ))
    }

    async fn run(&self, compiled: &CompiledPlan) -> std::result::Result<WarehouseResult, RunError> {
        let plan = compiled.plan();
        let p = plan.plan();
        let store = self.store.read();
        let mut scan = Scan {
            scanned: 0,
            ceiling: p.limits.max_rows_scanned,
        };
        let limit = p.limits.max_result_rows as usize;
        let coverage_table = plan
            .steps()
            .first()
            .map_or(p.base.table.as_str(), |s| s.table.as_str());
        let coverage = Coverage::for_days(p.days.first, p.days.last, |d| {
            store.shards.contains_key(&(coverage_table.to_string(), d))
        });

        let (columns, rows) = match &p.output {
            PlanOutput::Funnel { within, .. } => {
                let steps = plan
                    .steps()
                    .iter()
                    .map(|s| step_events(&store, &mut scan, plan, s))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                let tables: Vec<String> = plan.steps().iter().map(|s| s.table.clone()).collect();
                let within = Duration::from_std(*within).unwrap_or(Duration::MAX);
                output::funnel(&tables, &steps, within)
            }
            PlanOutput::Retention {
                period, periods, ..
            } => {
                let [cohort, returning] = plan.steps() else {
                    return Ok(WarehouseResult::new(vec![], vec![], 0, p.sample, coverage));
                };
                let cohort = step_events(&store, &mut scan, plan, cohort)?;
                let returning = step_events(&store, &mut scan, plan, returning)?;
                output::retention(&cohort, &returning, *period, *periods)
            }
            PlanOutput::Rows { .. } | PlanOutput::Aggregate { .. } => {
                let base_rows =
                    scan.take(store.shard_rows(&p.base.table, p.days.first, p.days.last))?;
                let mut loaded = Vec::with_capacity(plan.joins().len());
                for j in plan.joins() {
                    let (first, last) = target_days(j.kind, p.days.first, p.days.last);
                    loaded.push(scan.take(store.shard_rows(&j.table, first, last))?);
                }
                let mut aliases = vec![p.base.alias.clone()];
                let mut tuples: Vec<Vec<Slot<'_>>> = base_rows
                    .iter()
                    .filter(|r| sampled_in(p.sample, &row_key(r)))
                    .map(|r| vec![Slot::Row(r)])
                    .collect();
                for (j, target) in plan.joins().iter().zip(&loaded) {
                    let from = aliases.iter().position(|a| *a == j.from_alias).unwrap_or(0);
                    tuples = apply_join(tuples, j, from, target);
                    aliases.push(j.alias.clone());
                }
                let cols = Columns { aliases: &aliases };
                tuples.retain(|t| {
                    p.filters.iter().all(|f| {
                        let i = aliases.iter().position(|a| *a == f.alias);
                        let v = i.map_or(Value::Null, |i| slot_value(t[i], &f.field));
                        matches(&v, f.op, &f.value)
                    })
                });
                match &p.output {
                    PlanOutput::Rows {
                        columns,
                        sort,
                        limit: asked,
                    } => output::rows(&cols, &tuples, columns, sort, (*asked as usize).min(limit)),
                    PlanOutput::Aggregate {
                        measures,
                        group_by,
                        bucket,
                    } => output::aggregate(&cols, &tuples, measures, group_by, *bucket, limit),
                    _ => (Vec::new(), Vec::new()),
                }
            }
        };
        let mut rows = rows;
        rows.truncate(limit);
        spectra_core::warehouse::plan::mask_output(plan, &mut rows);
        tracing::debug!(
            tables = ?plan.tables(),
            output_kind = p.output.kind_name(),
            rows_scanned = scan.scanned,
            "spectra.warehouse.run"
        );
        Ok(WarehouseResult::new(
            columns,
            rows,
            scan.scanned,
            p.sample,
            coverage,
        ))
    }

    async fn delete_subjects(
        &self,
        table: &str,
        subject_field: &str,
        subject_ids: &[String],
    ) -> Result<u64> {
        let mut store = self.store.write();
        let mut removed = 0_u64;
        let mut purge = |rows: &mut Vec<WarehouseRow>| {
            let before = rows.len();
            rows.retain(|r| {
                r.fields
                    .get(subject_field)
                    .and_then(key_string)
                    .is_none_or(|id| !subject_ids.contains(&id))
            });
            removed += (before - rows.len()) as u64;
        };
        for ((t, _), shard) in &mut store.shards {
            if t == table {
                purge(&mut shard.rows);
            }
        }
        for ((t, _), rows) in &mut store.staged_rows {
            if t == table {
                purge(rows);
            }
        }
        for ((t, _), rows) in &mut store.staged_buckets {
            if t == table {
                purge(rows);
            }
        }
        Ok(removed)
    }

    async fn manifest(&self, table: &str) -> Result<Vec<ShardInfo>> {
        Ok(self
            .store
            .read()
            .shards
            .iter()
            .filter(|((t, _), _)| t == table)
            .map(|((t, day), s)| ShardInfo {
                table: t.clone(),
                day: *day,
                rows: s.rows.len() as u64,
                buckets: s.buckets,
            })
            .collect())
    }
}
