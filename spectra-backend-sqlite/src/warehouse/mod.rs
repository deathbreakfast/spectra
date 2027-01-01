//! SQLite warehouse for embedded hosts: sealed daily shards in a second database file.
//!
//! [`SqliteWarehouse`] implements [`WarehouseBackend`] in its own file (by convention
//! `spectra_warehouse.db`, next to the events database). It gives the same answers as the
//! in-memory reference warehouse in `spectra-backend-mem` for every plan.
//!
//! # Storage
//!
//! One table per logical warehouse table in the catalog (`wh_<table>`, a typed column per
//! field, indexed on `(day, subject)`), plus a staging table of the same shape. A seal stages
//! a day's rows, then [`WarehouseBackend::swap_shard`] deletes the old shard and inserts the
//! staged rows in one transaction, so a reader never sees half a day.
//! [`WarehouseBackend::delete_subjects`] deletes by subject and then runs `VACUUM`, so the
//! removed rows leave the file too.
//!
//! # Queries
//!
//! Plans compile to one SQL statement (see [`WarehouseBackend::compile`]): every identifier
//! comes from the catalog and every value is bound, so [`CompiledPlan::explain`] shows only
//! `?N` placeholders. Window and as-of joins use correlated subqueries; funnels and
//! retention use CTEs. Samples keep rows whose stored hash, mixed with the seed, falls under
//! the percent, so a seed reads the same rows on every run.
//!
//! # Limits
//!
//! - Rows scanned: before running, the warehouse counts the rows in every shard the plan
//!   reads. More than the plan's `max_rows_scanned`, or the warehouse's own ceiling
//!   ([`DEFAULT_MAX_ROWS_SCANNED`], 20M, lower than ClickHouse's), stops the run with
//!   [`RunError::LimitReached`].
//! - Timeout: the connection is interrupted when the plan's `timeout` passes.
//! - Result rows: cut to `max_result_rows`.
//!
//! Personal fields are masked as in every tier: row values and `min`/`max` become
//! [`PII_MASK`], and personal group-by values become stand-in labels salted per run.
//!
//! # Examples
//!
//! ```no_run
//! use spectra_backend_sqlite::SqliteWarehouse;
//! use spectra_core::warehouse::relation::WarehouseCatalog;
//!
//! # fn demo(catalog: WarehouseCatalog) -> spectra_core::Result<()> {
//! let warehouse = SqliteWarehouse::open("/var/lib/app/spectra_warehouse.db", catalog)?;
//! // Validate plans against the warehouse's ceiling, not ClickHouse's.
//! let ceiling = warehouse.ceiling();
//! assert_eq!(ceiling.max_rows_scanned, 20_000_000);
//! # Ok(())
//! # }
//! ```

mod compile;
mod shard;

use std::cmp::Ordering;
use std::collections::hash_map::RandomState;
use std::collections::BTreeMap;
use std::hash::BuildHasher;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, SecondsFormat, Utc};
use parking_lot::Mutex;
use rusqlite::functions::FunctionFlags;
use rusqlite::types::ValueRef;
use rusqlite::{params_from_iter, Connection, ErrorCode};
use serde_json::{json, Value};
use spectra_core::tier::Coverage;
use spectra_core::warehouse::plan::{
    BackendErrorClass, CompiledPlan, LimitKind, Measure, PlanOutput, RunError, RunLimits,
    ValidatedPlan,
};
use spectra_core::warehouse::relation::WarehouseCatalog;
use spectra_core::warehouse::{
    ShardInfo, StagedBucket, WarehouseBackend, WarehouseResult, WarehouseRow,
};
use spectra_core::{stand_in_labels, Error, Result, StorageEngineType, PII_MASK};

use crate::{map_join, map_sqlite};
use compile::{Decode, Shape};

/// The SQLite warehouse's row ceiling: at most this many rows scanned per run.
pub const DEFAULT_MAX_ROWS_SCANNED: u64 = 20_000_000;

/// How often (in SQLite VM steps) the timeout check runs.
const PROGRESS_STEPS: i32 = 1_000;

/// SQLite [`WarehouseBackend`] for embedded hosts.
#[derive(Debug, Clone)]
pub struct SqliteWarehouse {
    conn: Arc<Mutex<Connection>>,
    catalog: Arc<WarehouseCatalog>,
    path: PathBuf,
    max_rows_scanned: u64,
}

/// Registers the sampling functions the compiled plans call.
fn register_functions(conn: &Connection) -> rusqlite::Result<()> {
    let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
    // A row's stored hash mixed with the seed (splitmix64), as a bucket 0..100.
    conn.create_scalar_function("spectra_sample", 2, flags, |ctx| {
        let hash = ctx.get::<i64>(0)? as u64;
        let seed = ctx.get::<i64>(1)? as u64;
        let mut z = (hash ^ seed).wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        Ok(((z ^ (z >> 31)) % 100) as i64)
    })?;
    // A subject id hashed with the seed, as a bucket 0..100 (the reference's subject sample).
    conn.create_scalar_function("spectra_sample_key", 2, flags, |ctx| {
        let key = ctx.get::<String>(0)?;
        let seed = ctx.get::<i64>(1)? as u64;
        Ok((shard::fnv1a(seed, key.as_bytes()) % 100) as i64)
    })
}

impl SqliteWarehouse {
    /// Opens or creates the warehouse file at `path` with a table for every warehouse table
    /// in `catalog`. Fields added to the catalog since the last open get new columns.
    ///
    /// The constructor is synchronous; parent directories are created.
    pub fn open(path: impl AsRef<Path>, catalog: WarehouseCatalog) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(Error::Io)?;
        }
        let conn = Connection::open(&path).map_err(map_sqlite)?;
        conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;")
            .map_err(map_sqlite)?;
        register_functions(&conn).map_err(map_sqlite)?;
        shard::ensure_schema(&conn, &catalog)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            catalog: Arc::new(catalog),
            path,
            max_rows_scanned: DEFAULT_MAX_ROWS_SCANNED,
        })
    }

    /// Sets the row ceiling (default [`DEFAULT_MAX_ROWS_SCANNED`]).
    pub fn with_max_rows_scanned(mut self, rows: u64) -> Self {
        self.max_rows_scanned = rows;
        self
    }

    /// The host ceiling to validate plans against: [`RunLimits::full`] with this
    /// warehouse's row ceiling.
    pub fn ceiling(&self) -> RunLimits {
        RunLimits {
            max_rows_scanned: self.max_rows_scanned,
            ..RunLimits::full()
        }
    }

    /// Filesystem path of the warehouse database.
    pub fn path(&self) -> &Path {
        &self.path
    }

    async fn with_conn<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection, &WarehouseCatalog) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let conn = Arc::clone(&self.conn);
        let catalog = Arc::clone(&self.catalog);
        tokio::task::spawn_blocking(move || f(&mut conn.lock(), &catalog))
            .await
            .map_err(map_join)?
    }
}

// --- value order and masking (the reference's rules) ---

/// A join or subject key as text; `None` for nulls and non-scalar values.
fn key_string(v: &Value) -> Option<String> {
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

/// A total order over JSON values: null, bool, number, text, other.
fn cmp_total(a: &Value, b: &Value) -> Ordering {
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
fn mask_output(plan: &ValidatedPlan, rows: &mut [Vec<Value>]) {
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

// --- decoding ---

fn ts_value(micros: i64) -> Value {
    DateTime::<Utc>::from_timestamp_micros(micros).map_or(Value::Null, |t| {
        Value::String(t.to_rfc3339_opts(SecondsFormat::Secs, true))
    })
}

fn plain(v: ValueRef<'_>) -> Value {
    match v {
        ValueRef::Null | ValueRef::Blob(_) => Value::Null,
        ValueRef::Integer(i) => json!(i),
        ValueRef::Real(f) => serde_json::Number::from_f64(f).map_or(Value::Null, Value::Number),
        ValueRef::Text(t) => Value::String(String::from_utf8_lossy(t).into_owned()),
    }
}

fn percentile(list: &str, p: f64) -> Value {
    let mut xs: Vec<f64> = serde_json::from_str::<Vec<Value>>(list)
        .unwrap_or_default()
        .iter()
        .filter_map(Value::as_f64)
        .collect();
    if xs.is_empty() {
        return Value::Null;
    }
    xs.sort_by(f64::total_cmp);
    let rank = ((p * xs.len() as f64).ceil() as usize).clamp(1, xs.len());
    json!(xs[rank - 1])
}

fn decode(v: ValueRef<'_>, d: Decode) -> Value {
    match (d, v) {
        (_, ValueRef::Null) => Value::Null,
        (Decode::Bool, ValueRef::Integer(i)) => json!(i != 0),
        (Decode::Time, ValueRef::Integer(i)) => ts_value(i),
        (Decode::Int, ValueRef::Integer(i)) => json!(i),
        (Decode::Float, ValueRef::Integer(i)) => json!(i as f64),
        (Decode::Percentile(p), ValueRef::Text(t)) => percentile(&String::from_utf8_lossy(t), p),
        (_, other) => plain(other),
    }
}

// --- running ---

fn run_error(e: &rusqlite::Error, scanned: u64) -> RunError {
    match e.sqlite_error_code() {
        Some(ErrorCode::OperationInterrupted) => RunError::LimitReached {
            limit: LimitKind::Timeout,
            scanned,
        },
        code => {
            tracing::warn!(error = %e, "spectra.warehouse.sqlite.run_failed");
            RunError::Backend {
                store: "sqlite".into(),
                class: match code {
                    Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => {
                        BackendErrorClass::Timeout
                    }
                    Some(ErrorCode::CannotOpen | ErrorCode::NotADatabase) => {
                        BackendErrorClass::Unreachable
                    }
                    _ => BackendErrorClass::Rejected,
                },
            }
        }
    }
}

/// Everything a run needs, moved onto the blocking thread.
struct RunJob {
    plan: ValidatedPlan,
    text: String,
    params: Vec<Value>,
    shape: Shape,
    reads: Vec<compile::Read>,
    ceiling: u64,
    deadline: Instant,
}

/// Counts the rows every read covers, stopping at the ceiling like the reference scan.
fn count_scanned(conn: &Connection, job: &RunJob) -> std::result::Result<u64, RunError> {
    let mut scanned = 0_u64;
    for r in &job.reads {
        if Instant::now() >= job.deadline {
            return Err(RunError::LimitReached {
                limit: LimitKind::Timeout,
                scanned,
            });
        }
        scanned += shard::count_rows(conn, &r.table, r.first, r.last)
            .map_err(|e| run_error(&e, scanned))?;
        if scanned > job.ceiling {
            return Err(RunError::LimitReached {
                limit: LimitKind::RowsScanned,
                scanned,
            });
        }
    }
    Ok(scanned)
}

fn query(
    conn: &Connection,
    job: &RunJob,
    scanned: u64,
) -> std::result::Result<Vec<Vec<Value>>, RunError> {
    if Instant::now() >= job.deadline {
        return Err(RunError::LimitReached {
            limit: LimitKind::Timeout,
            scanned,
        });
    }
    let fail = |e: rusqlite::Error| run_error(&e, scanned);
    let mut stmt = conn.prepare(&job.text).map_err(fail)?;
    let width = stmt.column_count();
    let params = job.params.iter().map(shard::sql_value);
    let mut rows = stmt.query(params_from_iter(params)).map_err(fail)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(fail)? {
        let mut values = Vec::with_capacity(width);
        for i in 0..width {
            let v = row.get_ref(i).map_err(fail)?;
            values.push(match &job.shape {
                Shape::Table(decodes) => {
                    decode(v, decodes.get(i).copied().unwrap_or(Decode::Plain))
                }
                Shape::Funnel(_) | Shape::Retention(_) => plain(v),
            });
        }
        out.push(values);
    }
    Ok(out)
}

/// Turns the raw statement output into the documented columns and rows.
fn finish(
    plan: &ValidatedPlan,
    shape: &Shape,
    raw: Vec<Vec<Value>>,
) -> (Vec<String>, Vec<Vec<Value>>) {
    match shape {
        Shape::Table(_) => {
            let columns = match &plan.plan().output {
                PlanOutput::Rows { columns, .. } => columns.iter().map(|c| c.label()).collect(),
                PlanOutput::Aggregate {
                    measures,
                    group_by,
                    bucket,
                } => {
                    let mut cols: Vec<String> = Vec::new();
                    if bucket.is_some() {
                        cols.push("bucket".into());
                    }
                    cols.extend(group_by.iter().map(|c| c.label()));
                    cols.extend(measures.iter().map(Measure::label));
                    cols
                }
                PlanOutput::Funnel { .. } | PlanOutput::Retention { .. } => Vec::new(),
            };
            (columns, raw)
        }
        Shape::Funnel(tables) => {
            let counts = raw.into_iter().next().unwrap_or_default();
            let rows = tables
                .iter()
                .enumerate()
                .map(|(i, t)| {
                    let n = counts.get(i).and_then(Value::as_u64).unwrap_or(0);
                    vec![json!(i + 1), json!(t), json!(n)]
                })
                .collect();
            (vec!["step".into(), "table".into(), "subjects".into()], rows)
        }
        Shape::Retention(periods) => {
            let mut cohorts: BTreeMap<i64, (u64, Vec<u64>)> = BTreeMap::new();
            for r in raw {
                let (Some(cohort), Some(k), Some(n)) = (
                    r.first().and_then(Value::as_i64),
                    r.get(1).and_then(Value::as_i64),
                    r.get(2).and_then(Value::as_u64),
                ) else {
                    continue;
                };
                let entry = cohorts
                    .entry(cohort)
                    .or_insert_with(|| (0, vec![0; usize::from(*periods)]));
                match usize::try_from(k) {
                    Ok(k) if k < entry.1.len() => entry.1[k] = n,
                    Ok(_) => {}
                    Err(_) => entry.0 = n,
                }
            }
            let rows = cohorts
                .into_iter()
                .map(|(start, (size, returned))| {
                    let mut row = vec![ts_value(start), json!(size)];
                    row.extend(returned.into_iter().map(|n| json!(n)));
                    row
                })
                .collect();
            let mut columns = vec!["cohort".to_string(), "subjects".to_string()];
            columns.extend((0..*periods).map(|k| format!("period_{k}")));
            (columns, rows)
        }
    }
}

/// Columns, rows, rows scanned and coverage of one run.
type RunOutput = (Vec<String>, Vec<Vec<Value>>, u64, Coverage);

fn run_blocking(conn: &Connection, job: &RunJob) -> std::result::Result<RunOutput, RunError> {
    let p = job.plan.plan();
    let coverage_table = job
        .plan
        .steps()
        .first()
        .map_or(p.base.table.as_str(), |s| s.table.as_str());
    let mut sealed = Vec::new();
    for day in p.days.iter() {
        if shard::is_sealed(conn, coverage_table, day).map_err(|e| run_error(&e, 0))? {
            sealed.push(day);
        }
    }
    let coverage = Coverage::for_days(p.days.first, p.days.last, |d: NaiveDate| {
        sealed.contains(&d)
    });
    let scanned = count_scanned(conn, job)?;
    let deadline = job.deadline;
    conn.progress_handler(PROGRESS_STEPS, Some(move || Instant::now() >= deadline))
        .map_err(|e| run_error(&e, scanned))?;
    let raw = query(conn, job, scanned);
    conn.progress_handler(0, None::<fn() -> bool>)
        .map_err(|e| run_error(&e, scanned))?;
    let (columns, mut rows) = finish(&job.plan, &job.shape, raw?);
    rows.truncate(p.limits.max_result_rows as usize);
    mask_output(&job.plan, &mut rows);
    Ok((columns, rows, scanned, coverage))
}

#[async_trait]
impl WarehouseBackend for SqliteWarehouse {
    fn engine_type(&self) -> StorageEngineType {
        StorageEngineType::Sqlite
    }

    async fn stage_rows(&self, table: &str, day: NaiveDate, rows: &[WarehouseRow]) -> Result<()> {
        let (table, rows) = (table.to_string(), rows.to_vec());
        self.with_conn(move |conn, catalog| {
            shard::stage(
                conn,
                shard::warehouse_table(catalog, &table)?,
                day,
                None,
                &rows,
            )
        })
        .await
    }

    async fn stage_bucket(
        &self,
        table: &str,
        bucket: StagedBucket,
        rows: &[WarehouseRow],
    ) -> Result<()> {
        let (table, rows) = (table.to_string(), rows.to_vec());
        self.with_conn(move |conn, catalog| {
            let t = shard::warehouse_table(catalog, &table)?;
            shard::stage(conn, t, bucket.day, Some(bucket.hour), &rows)
        })
        .await
    }

    async fn swap_shard(&self, table: &str, day: NaiveDate) -> Result<ShardInfo> {
        let table = table.to_string();
        self.with_conn(move |conn, catalog| {
            shard::swap(conn, shard::warehouse_table(catalog, &table)?, day)
        })
        .await
    }

    async fn drop_shard(&self, table: &str, day: NaiveDate) -> Result<bool> {
        let table = table.to_string();
        self.with_conn(move |conn, catalog| {
            shard::drop_day(conn, shard::warehouse_table(catalog, &table)?, day)
        })
        .await
    }

    fn compile(&self, plan: &ValidatedPlan) -> Result<CompiledPlan> {
        let sql = compile::compile(plan, &self.catalog)?;
        Ok(CompiledPlan::new(
            plan.clone(),
            StorageEngineType::Sqlite,
            sql.text,
            sql.params,
        ))
    }

    async fn run(&self, compiled: &CompiledPlan) -> std::result::Result<WarehouseResult, RunError> {
        let plan = compiled.plan().clone();
        // The shape and reads come from the same compiler that produced the text.
        let sql = compile::compile(&plan, &self.catalog).map_err(|e| {
            tracing::warn!(error = %e, "spectra.warehouse.sqlite.compile_failed");
            RunError::Backend {
                store: "sqlite".into(),
                class: BackendErrorClass::Rejected,
            }
        })?;
        let limits = plan.plan().limits;
        let job = RunJob {
            text: compiled.explain().to_string(),
            params: compiled.params().to_vec(),
            shape: sql.shape,
            reads: sql.reads,
            ceiling: limits.max_rows_scanned.min(self.max_rows_scanned),
            deadline: Instant::now() + limits.timeout,
            plan,
        };
        let conn = Arc::clone(&self.conn);
        let (job, outcome) = tokio::task::spawn_blocking(move || {
            let outcome = run_blocking(&conn.lock(), &job);
            (job, outcome)
        })
        .await
        .map_err(|_| RunError::Backend {
            store: "sqlite".into(),
            class: BackendErrorClass::Unreachable,
        })?;
        let (columns, rows, scanned, coverage) = outcome?;
        let p = job.plan.plan();
        tracing::debug!(
            tables = ?job.plan.tables(),
            output_kind = p.output.kind_name(),
            rows_scanned = scanned,
            "spectra.warehouse.run"
        );
        Ok(WarehouseResult::new(
            columns, rows, scanned, p.sample, coverage,
        ))
    }

    async fn delete_subjects(
        &self,
        table: &str,
        subject_field: &str,
        subject_ids: &[String],
    ) -> Result<u64> {
        let (table, field, ids) = (
            table.to_string(),
            subject_field.to_string(),
            subject_ids.to_vec(),
        );
        self.with_conn(move |conn, catalog| {
            shard::delete_subjects(conn, shard::warehouse_table(catalog, &table)?, &field, &ids)
        })
        .await
    }

    async fn manifest(&self, table: &str) -> Result<Vec<ShardInfo>> {
        let table = table.to_string();
        self.with_conn(move |conn, _| shard::manifest(conn, &table))
            .await
    }
}
