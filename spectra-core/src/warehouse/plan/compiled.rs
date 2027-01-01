//! A plan compiled for one backend, and the errors a run can end with.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::ValidatedPlan;
use crate::storage::StorageEngineType;

/// A validated plan compiled by one backend.
///
/// Backends build the query text with every identifier taken from the catalog and every value
/// bound as a parameter. [`Self::explain`] shows that text with placeholders for values, for
/// the read-only "generated query" view; it is never accepted back as input.
#[derive(Debug, Clone)]
pub struct CompiledPlan {
    plan: ValidatedPlan,
    engine: StorageEngineType,
    text: String,
    params: Vec<Value>,
}

impl CompiledPlan {
    /// Wraps `plan` with the backend's query `text` (placeholders only) and bound `params`.
    #[must_use]
    pub fn new(
        plan: ValidatedPlan,
        engine: StorageEngineType,
        text: String,
        params: Vec<Value>,
    ) -> Self {
        Self {
            plan,
            engine,
            text,
            params,
        }
    }

    /// The validated plan this was compiled from.
    #[must_use]
    pub fn plan(&self) -> &ValidatedPlan {
        &self.plan
    }

    /// The backend it was compiled for.
    #[must_use]
    pub fn engine(&self) -> StorageEngineType {
        self.engine
    }

    /// The generated query text, with values shown as placeholders.
    #[must_use]
    pub fn explain(&self) -> &str {
        &self.text
    }

    /// The bound parameter values, in placeholder order. For the backend that runs the plan;
    /// never show them next to [`Self::explain`].
    #[must_use]
    pub fn params(&self) -> &[Value] {
        &self.params
    }
}

/// Which run limit was hit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitKind {
    /// [`super::RunLimits::max_rows_scanned`].
    RowsScanned,
    /// [`super::RunLimits::max_result_rows`].
    ResultRows,
    /// [`super::RunLimits::timeout`].
    Timeout,
}

impl std::fmt::Display for LimitKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::RowsScanned => "max_rows_scanned",
            Self::ResultRows => "max_result_rows",
            Self::Timeout => "timeout",
        })
    }
}

/// Why a warehouse backend failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackendErrorClass {
    /// The store couldn't be reached.
    Unreachable,
    /// The store didn't answer in time.
    Timeout,
    /// The store refused the query.
    Rejected,
}

/// How a warehouse run failed. Carries no row values or subject ids.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RunError {
    /// The run hit a limit. Retry with a narrower plan (fewer days, a sample).
    #[error("warehouse run stopped at {limit} after scanning {scanned} rows")]
    LimitReached {
        /// Which limit.
        limit: LimitKind,
        /// Rows read before stopping.
        scanned: u64,
    },
    /// The warehouse store failed. Retryable.
    #[error("warehouse store {store} failed ({class:?})")]
    Backend {
        /// Store name.
        store: String,
        /// What kind of failure.
        class: BackendErrorClass,
    },
}

impl RunError {
    /// True when the same plan may succeed later.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Backend { .. })
    }
}
