//! Typed warehouse queries: one base table, joins along declared relations, filters, then
//! rows, an aggregate, a funnel or a retention grid.
//!
//! A [`WarehousePlan`] only names tables, fields and relations; it never carries SQL. It is
//! checked by [`WarehousePlan::validate`] against a
//! [`WarehouseCatalog`](super::relation::WarehouseCatalog) and the reader's grants, which
//! gives a [`ValidatedPlan`]; each backend compiles that into a [`CompiledPlan`] and runs it.
//! Plans serialize with serde, so saved queries and agents store and send them as JSON.
//! Durations serialize as whole seconds.
//!
//! # Examples
//!
//! The account's plan at the time of each failed checkout, per day:
//!
//! ```
//! use chrono::NaiveDate;
//! use spectra_core::warehouse::plan::*;
//!
//! let d = |day| NaiveDate::from_ymd_opt(2026, 11, day).unwrap();
//! let plan = WarehousePlan {
//!     base: TableRef::new("checkout_event", "c"),
//!     days: DayRange::between(d(1), d(30)),
//!     joins: vec![JoinStep {
//!         relation: RelationRef::new("c", "account"),
//!         alias: "a".into(),
//!         kind: JoinKind::AsOf,
//!     }],
//!     filters: vec![PlanFilter::eq("c", "status", "failed")],
//!     output: PlanOutput::Aggregate {
//!         measures: vec![Measure::Count],
//!         group_by: vec![ColumnRef::new("a", "plan")],
//!         bucket: Some(Bucket::Day),
//!     },
//!     sample: Some(Sample::auto(2_000_000, 7)),
//!     limits: RunLimits::preview(),
//! };
//! assert_eq!(plan.sample.unwrap().percent, 5);
//! let json = serde_json::to_string(&plan).unwrap();
//! assert_eq!(serde_json::from_str::<WarehousePlan>(&json).unwrap(), plan);
//! ```

mod authorize;
mod checks;
mod compiled;
mod error;
mod mask;
mod output;
mod validate;

#[cfg(test)]
mod tests;

use std::time::Duration;

use chrono::{NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::query::GridFilterOperator;

pub use authorize::{AccessNeed, DeniedTable, PlanAuthorizer, TableAccess};
pub use compiled::{BackendErrorClass, CompiledPlan, LimitKind, RunError};
pub use error::{NotInWarehouseReason, PlanError};
pub use mask::{cmp_scalar, cmp_total, key_string, mask_output};
pub use output::{Bucket, FunnelStep, Measure, PlanOutput, SortKey, StepFilter};
pub use validate::{ResolvedAlias, ResolvedJoin, ResolvedStep, ValidatedPlan};

/// A table alias inside a plan, such as `"c"`.
pub type Alias = String;

/// A warehouse query: base table, days, joins, filters, output, sampling and limits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WarehousePlan {
    /// The table every row starts from.
    pub base: TableRef,
    /// Whole UTC days to read, inclusive. May end today; unsealed days show in coverage.
    pub days: DayRange,
    /// Joins, in order. Each follows a declared relation from an alias already in the plan.
    #[serde(default)]
    pub joins: Vec<JoinStep>,
    /// Filters, all of which must hold (there is no OR).
    #[serde(default)]
    pub filters: Vec<PlanFilter>,
    /// What the plan returns.
    pub output: PlanOutput,
    /// Sampling for previews; `None` reads every row.
    #[serde(default)]
    pub sample: Option<Sample>,
    /// Run limits, checked against the host's ceiling.
    pub limits: RunLimits,
}

impl WarehousePlan {
    /// The same plan without sampling.
    #[must_use]
    pub fn without_sample(mut self) -> Self {
        self.sample = None;
        self
    }

    /// The same plan with `sample`.
    #[must_use]
    pub fn with_sample(mut self, sample: Sample) -> Self {
        self.sample = Some(sample);
        self
    }

    /// The same plan with `limits`.
    #[must_use]
    pub fn with_limits(mut self, limits: RunLimits) -> Self {
        self.limits = limits;
        self
    }
}

/// A table with the alias the plan uses for it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRef {
    /// Logical table name.
    pub table: String,
    /// Alias for it in this plan.
    pub alias: Alias,
}

impl TableRef {
    /// Creates a table reference.
    #[must_use]
    pub fn new(table: &str, alias: &str) -> Self {
        Self {
            table: table.to_string(),
            alias: alias.to_string(),
        }
    }
}

/// Whole UTC days, `first` through `last` inclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DayRange {
    /// First day read.
    pub first: NaiveDate,
    /// Last day read.
    pub last: NaiveDate,
}

impl DayRange {
    /// Days `first` through `last`.
    #[must_use]
    pub fn between(first: NaiveDate, last: NaiveDate) -> Self {
        Self { first, last }
    }

    /// The `n` days ending today (UTC). Today is never sealed, so coverage reports it.
    #[must_use]
    pub fn last_days(n: u32) -> Self {
        Self::last_days_from(Utc::now().date_naive(), n)
    }

    /// The `n` days ending on `today`. `n` of zero is treated as one.
    #[must_use]
    pub fn last_days_from(today: NaiveDate, n: u32) -> Self {
        let back = chrono::Days::new(u64::from(n.max(1) - 1));
        Self {
            first: today.checked_sub_days(back).unwrap_or(NaiveDate::MIN),
            last: today,
        }
    }

    /// Each day in the range, oldest first.
    pub fn iter(&self) -> impl Iterator<Item = NaiveDate> + '_ {
        self.first.iter_days().take_while(|d| *d <= self.last)
    }

    /// True when `day` is in the range.
    #[must_use]
    pub fn contains(&self, day: NaiveDate) -> bool {
        (self.first..=self.last).contains(&day)
    }
}

/// A relation declared on the table behind `from_alias`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelationRef {
    /// Alias of the table that declares the relation.
    pub from_alias: Alias,
    /// Relation name.
    pub name: String,
}

impl RelationRef {
    /// Creates a relation reference.
    #[must_use]
    pub fn new(from_alias: &str, name: &str) -> Self {
        Self {
            from_alias: from_alias.to_string(),
            name: name.to_string(),
        }
    }
}

/// One join: follow `relation` to its target table, and call it `alias`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinStep {
    /// The declared relation to follow.
    pub relation: RelationRef,
    /// Alias for the joined table.
    pub alias: Alias,
    /// How to join.
    pub kind: JoinKind,
}

/// Which side of each row a window join looks at.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// Joined rows after the row (`row.ts < joined.ts <= row.ts + within`).
    After,
    /// Joined rows before the row (`row.ts - within <= joined.ts < row.ts`).
    Before,
}

/// Which window-join matches to keep.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WindowPick {
    /// The earliest match.
    First,
    /// The latest match.
    Last,
    /// Every match, one output row each.
    All,
    /// The number of matches, as the joined alias's only column, `count`.
    Count,
}

/// How a join matches rows. Every kind keeps base rows with no match (nulls, or a count of 0)
/// except `Inner`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JoinKind {
    /// Rows with equal keys; base rows without a match are dropped.
    Inner,
    /// Rows with equal keys; base rows without a match keep nulls.
    Left,
    /// Rows of the joined table within `within` after (or before) each row, with equal keys.
    Window {
        /// Window length (serialized as seconds).
        #[serde(with = "secs")]
        within: Duration,
        /// Which side of the row to look at.
        direction: Direction,
        /// Which matches to keep.
        pick: WindowPick,
    },
    /// The joined row whose `valid_from` is the latest at or before the row's `ts`.
    AsOf,
}

/// A column of one alias in the plan.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ColumnRef {
    /// Table alias.
    pub alias: Alias,
    /// Field name (`ts` and `valid_from` included).
    pub field: String,
}

impl ColumnRef {
    /// Creates a column reference.
    #[must_use]
    pub fn new(alias: &str, field: &str) -> Self {
        Self {
            alias: alias.to_string(),
            field: field.to_string(),
        }
    }

    /// Output column name, `alias.field`.
    #[must_use]
    pub fn label(&self) -> String {
        format!("{}.{}", self.alias, self.field)
    }
}

/// One filter on a column. Values are bound as parameters, never spliced into a query.
///
/// Filters apply after joins. A null passes only `is_empty`; text matches (`contains`,
/// `starts_with`, `ends_with`) are case-sensitive; timestamps compare as times.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanFilter {
    /// Table alias.
    pub alias: Alias,
    /// Field name.
    pub field: String,
    /// Comparison.
    pub op: GridFilterOperator,
    /// Operand; must fit the field's type.
    pub value: Value,
}

impl PlanFilter {
    /// `alias.field = value`.
    #[must_use]
    pub fn eq(alias: &str, field: &str, value: impl Into<Value>) -> Self {
        Self {
            alias: alias.to_string(),
            field: field.to_string(),
            op: GridFilterOperator::Equals,
            value: value.into(),
        }
    }
}

/// Run limits. The host sets ceilings; a plan may ask for less.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunLimits {
    /// Most rows a run may read before it stops with [`RunError::LimitReached`].
    pub max_rows_scanned: u64,
    /// Most rows a run returns.
    pub max_result_rows: u32,
    /// Longest a run may take (seconds).
    #[serde(with = "secs")]
    pub timeout: Duration,
}

impl RunLimits {
    /// Limits for an on-screen preview: 20M rows read, 1,000 rows back, 10 seconds.
    #[must_use]
    pub fn preview() -> Self {
        Self {
            max_rows_scanned: 20_000_000,
            max_result_rows: 1_000,
            timeout: Duration::from_secs(10),
        }
    }

    /// Limits for a full background run: 500M rows read, 100,000 rows back, 10 minutes.
    #[must_use]
    pub fn full() -> Self {
        Self {
            max_rows_scanned: 500_000_000,
            max_result_rows: 100_000,
            timeout: Duration::from_secs(600),
        }
    }
}

impl Default for RunLimits {
    fn default() -> Self {
        Self::preview()
    }
}

/// Read only a deterministic share of rows, for previews.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sample {
    /// Percent of rows to read, 1 to 100.
    pub percent: u8,
    /// Seed; the same seed reads the same rows.
    pub seed: u64,
}

impl Sample {
    /// Rows a preview aims to read.
    pub const TARGET_ROWS: u64 = 100_000;

    /// A sample that reads about [`Self::TARGET_ROWS`] of `estimated_rows`:
    /// `clamp(100_000 / estimated_rows, 1, 100)` percent. Small tables preview in full.
    #[must_use]
    pub fn auto(estimated_rows: u64, seed: u64) -> Self {
        let percent = (Self::TARGET_ROWS * 100)
            .checked_div(estimated_rows)
            .map_or(100, |p| p.clamp(1, 100));
        Self {
            percent: percent as u8,
            seed,
        }
    }
}

/// Serde for `Duration` as whole seconds.
pub(super) mod secs {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u64(d.as_secs())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        u64::deserialize(d).map(Duration::from_secs)
    }
}
