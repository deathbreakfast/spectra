//! What a plan returns: rows, aggregates, funnels and retention grids.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{secs, ColumnRef};
use crate::query::GridFilterOperator;

/// One sort key for row output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SortKey {
    /// Column to sort by.
    pub column: ColumnRef,
    /// Descending when true.
    #[serde(default)]
    pub desc: bool,
}

/// An aggregate measure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Measure {
    /// Number of rows.
    Count,
    /// Number of distinct non-null values.
    CountDistinct(ColumnRef),
    /// Sum of a numeric column.
    Sum(ColumnRef),
    /// Mean of a numeric column.
    Avg(ColumnRef),
    /// Smallest value.
    Min(ColumnRef),
    /// Largest value.
    Max(ColumnRef),
    /// Median (nearest rank) of a numeric column.
    P50(ColumnRef),
    /// 90th percentile (nearest rank) of a numeric column.
    P90(ColumnRef),
    /// 99th percentile (nearest rank) of a numeric column.
    P99(ColumnRef),
}

impl Measure {
    /// The column a measure reads, if any.
    #[must_use]
    pub fn column(&self) -> Option<&ColumnRef> {
        match self {
            Self::Count => None,
            Self::CountDistinct(c)
            | Self::Sum(c)
            | Self::Avg(c)
            | Self::Min(c)
            | Self::Max(c)
            | Self::P50(c)
            | Self::P90(c)
            | Self::P99(c) => Some(c),
        }
    }

    /// Short operator name, as used in output column labels and errors.
    #[must_use]
    pub fn op_name(&self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::CountDistinct(_) => "count_distinct",
            Self::Sum(_) => "sum",
            Self::Avg(_) => "avg",
            Self::Min(_) => "min",
            Self::Max(_) => "max",
            Self::P50(_) => "p50",
            Self::P90(_) => "p90",
            Self::P99(_) => "p99",
        }
    }

    /// Output column label: `count`, or `sum(c.amount_cents)` and the like.
    #[must_use]
    pub fn label(&self) -> String {
        match self.column() {
            None => self.op_name().to_string(),
            Some(c) => format!("{}({})", self.op_name(), c.label()),
        }
    }
}

/// A time bucket for aggregates and retention periods (UTC; weeks start on Monday).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Bucket {
    /// One hour.
    Hour,
    /// One UTC day.
    Day,
    /// One week, Monday to Sunday.
    Week,
    /// One calendar month.
    Month,
}

/// A step of a funnel or retention grid: a table, optionally filtered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunnelStep {
    /// Logical table name.
    pub table: String,
    /// Filters on the step's own fields; all must hold.
    #[serde(default)]
    pub filters: Vec<StepFilter>,
}

impl FunnelStep {
    /// A step that matches every row of `table`.
    #[must_use]
    pub fn table(table: &str) -> Self {
        Self {
            table: table.to_string(),
            filters: Vec::new(),
        }
    }

    /// Adds `field = value`.
    #[must_use]
    pub fn where_eq(mut self, field: &str, value: impl Into<Value>) -> Self {
        self.filters.push(StepFilter {
            field: field.to_string(),
            op: GridFilterOperator::Equals,
            value: value.into(),
        });
        self
    }
}

/// A filter on a funnel step's table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepFilter {
    /// Field name.
    pub field: String,
    /// Comparison.
    pub op: GridFilterOperator,
    /// Operand.
    pub value: Value,
}

/// What a plan returns. Every kind comes back as a table of columns and rows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PlanOutput {
    /// Rows, with columns `alias.field`.
    Rows {
        /// Columns to return.
        columns: Vec<ColumnRef>,
        /// Sort keys, first wins.
        #[serde(default)]
        sort: Vec<SortKey>,
        /// Most rows to return.
        limit: u32,
    },
    /// Measures per group: columns are `bucket` (when set), each group-by column, then each
    /// measure's label. Groups come back sorted by their keys.
    Aggregate {
        /// Measures to compute.
        measures: Vec<Measure>,
        /// Columns to group by.
        #[serde(default)]
        group_by: Vec<ColumnRef>,
        /// Time bucket over the base table's `ts`.
        #[serde(default)]
        bucket: Option<Bucket>,
    },
    /// How many subjects reach each step, in order, within `within` of their first step.
    /// Columns: `step` (from 1), `table`, `subjects`.
    Funnel {
        /// Steps, at least two. Every step's table must share the subject kind.
        steps: Vec<FunnelStep>,
        /// Time from the first step within which the rest must happen (seconds).
        #[serde(with = "secs")]
        within: Duration,
        /// The base table's subject key.
        by: ColumnRef,
    },
    /// Of the subjects first seen in each cohort period, how many return in each later period.
    /// Columns: `cohort`, `subjects`, then `period_0` up to `period_{periods-1}`.
    Retention {
        /// What puts a subject in a cohort (their first matching row).
        cohort: FunnelStep,
        /// What counts as returning.
        returning: FunnelStep,
        /// Cohort and return period.
        period: Bucket,
        /// Number of periods to report, at least one.
        periods: u8,
        /// The base table's subject key.
        by: ColumnRef,
    },
}

impl PlanOutput {
    /// Short kind name for tracing: `rows`, `aggregate`, `funnel` or `retention`.
    #[must_use]
    pub fn kind_name(&self) -> &'static str {
        match self {
            Self::Rows { .. } => "rows",
            Self::Aggregate { .. } => "aggregate",
            Self::Funnel { .. } => "funnel",
            Self::Retention { .. } => "retention",
        }
    }
}
