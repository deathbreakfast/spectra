//! The warehouse tier: sealed daily shards of opted-in tables, queried with typed join plans.
//!
//! Every closed UTC day of a table with a `warehouse` block is copied once into an immutable
//! daily shard (a seal). Export tables land here too, through staged buckets. Queries are
//! [`plan::WarehousePlan`]s, never SQL: one base table, joins along declared
//! [`relation::Relation`]s, filters, then rows, an aggregate, a funnel or a retention grid.
//!
//! A host registers at most one [`WarehouseBackend`], so any two warehouse tables can be
//! joined. Backends: ClickHouse for fleets, SQLite for embedded hosts, and the in-memory
//! backend in `spectra-backend-mem`, which runs plans in Rust and is the reference the
//! others must match.
//!
//! # Lifecycle
//!
//! 1. The seal job stages a closed day's rows ([`WarehouseBackend::stage_rows`], or
//!    [`WarehouseBackend::stage_bucket`] per export bucket), then swaps them in as the day's
//!    shard in one step ([`WarehouseBackend::swap_shard`]). Staged rows are never read.
//! 2. A reader's plan is validated ([`plan::WarehousePlan::validate`]), compiled
//!    ([`WarehouseBackend::compile`]) and run ([`WarehouseBackend::run`]).
//! 3. Deleted people's rows are removed with [`WarehouseBackend::delete_subjects`]; shards
//!    older than the keep window go with [`WarehouseBackend::drop_shard`].

pub mod plan;
pub mod relation;

use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::Result;
use crate::storage::StorageEngineType;
use crate::tier::{Coverage, Freshness};
use plan::{CompiledPlan, RunError, Sample, ValidatedPlan};

/// One row in the warehouse.
///
/// For event tables `ts` is the event time. For export tables it is the row's
/// `valid_from` (when its values took effect), which is what as-of joins compare against.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WarehouseRow {
    /// Event time, or `valid_from` for exports.
    pub ts: DateTime<Utc>,
    /// Field values by name.
    pub fields: Map<String, Value>,
}

impl WarehouseRow {
    /// Creates a row from a JSON object; anything else gives an empty field map.
    #[must_use]
    pub fn new(ts: DateTime<Utc>, fields: Value) -> Self {
        let fields = match fields {
            Value::Object(m) => m,
            _ => Map::new(),
        };
        Self { ts, fields }
    }
}

/// One staged export bucket: an hour of a day, for sub-daily export tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct StagedBucket {
    /// UTC day.
    pub day: NaiveDate,
    /// Hour the bucket starts at, 0 to 23.
    pub hour: u8,
}

/// A shard the backend holds for one table and day.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardInfo {
    /// Logical table name.
    pub table: String,
    /// UTC day.
    pub day: NaiveDate,
    /// Rows in the shard.
    pub rows: u64,
    /// Staged export buckets combined into it; 0 for event rollovers.
    pub buckets: u16,
}

/// What a warehouse run returns. Every output kind comes back as columns and rows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct WarehouseResult {
    /// Column labels, as documented on each [`plan::PlanOutput`] kind.
    pub columns: Vec<String>,
    /// Rows, each aligned to `columns`.
    pub rows: Vec<Vec<Value>>,
    /// Rows read across every table.
    pub rows_scanned: u64,
    /// The sample the run used, if any.
    pub sample: Option<Sample>,
    /// How current the shards are; `None` when the backend leaves it to the caller.
    pub freshness: Option<Freshness>,
    /// Which requested days were sealed.
    pub coverage: Coverage,
}

impl WarehouseResult {
    /// Creates a result.
    #[must_use]
    pub fn new(
        columns: Vec<String>,
        rows: Vec<Vec<Value>>,
        rows_scanned: u64,
        sample: Option<Sample>,
        coverage: Coverage,
    ) -> Self {
        Self {
            columns,
            rows,
            rows_scanned,
            sample,
            freshness: None,
            coverage,
        }
    }

    /// Attaches freshness.
    #[must_use]
    pub fn with_freshness(mut self, freshness: Option<Freshness>) -> Self {
        self.freshness = freshness;
        self
    }
}

/// A warehouse store. One per host.
#[async_trait]
pub trait WarehouseBackend: Send + Sync {
    /// Engine type, for the "compiled for" label.
    fn engine_type(&self) -> StorageEngineType;

    /// Appends rows to `day`'s staging area for `table`. Staged rows aren't queryable.
    async fn stage_rows(&self, table: &str, day: NaiveDate, rows: &[WarehouseRow]) -> Result<()>;

    /// Replaces one export bucket in `table`'s staging area (rerunning a bucket is safe).
    async fn stage_bucket(
        &self,
        table: &str,
        bucket: StagedBucket,
        rows: &[WarehouseRow],
    ) -> Result<()>;

    /// Swaps everything staged for `(table, day)` in as that day's shard, in one step, and
    /// clears the staging area. A day with nothing staged becomes an empty shard.
    async fn swap_shard(&self, table: &str, day: NaiveDate) -> Result<ShardInfo>;

    /// Drops `(table, day)`'s shard and staging. Returns whether a shard existed.
    async fn drop_shard(&self, table: &str, day: NaiveDate) -> Result<bool>;

    /// Compiles a validated plan for this backend.
    fn compile(&self, plan: &ValidatedPlan) -> Result<CompiledPlan>;

    /// Runs a compiled plan over sealed shards only.
    async fn run(&self, plan: &CompiledPlan) -> std::result::Result<WarehouseResult, RunError>;

    /// Deletes every staged and sealed row of `table` whose `subject_field` is one of
    /// `subject_ids`. Returns the rows deleted.
    async fn delete_subjects(
        &self,
        table: &str,
        subject_field: &str,
        subject_ids: &[String],
    ) -> Result<u64>;

    /// The shards the backend holds for `table`, oldest first.
    async fn manifest(&self, table: &str) -> Result<Vec<ShardInfo>>;
}

/// Shared handle to a warehouse backend.
pub type SharedWarehouseBackend = std::sync::Arc<dyn WarehouseBackend>;
