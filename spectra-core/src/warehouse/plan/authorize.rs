//! The port a host implements to say which tables a reader may query.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

/// What a plan needs on a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccessNeed {
    /// Read the table's rows, with personal fields masked ("Can read rows").
    View,
    /// Read the table's personal fields unmasked ("Can read unmasked"). Plan validation
    /// doesn't ask for it yet: runs always mask personal fields.
    Unmask,
}

impl AccessNeed {
    /// The role name a person sees for this need.
    #[must_use]
    pub fn role_label(self) -> &'static str {
        match self {
            Self::View => "Can read rows",
            Self::Unmask => "Can read unmasked",
        }
    }
}

/// One table and what the plan needs on it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TableAccess {
    /// Logical table name.
    pub table: String,
    /// What is needed.
    pub need: AccessNeed,
}

/// A table the reader lacks access to, and the role they'd need.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DeniedTable {
    /// Logical table name.
    pub table: String,
    /// What was missing.
    pub need: AccessNeed,
}

impl std::fmt::Display for DeniedTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} on {}", self.need.role_label(), self.table)
    }
}

/// Decides whether the reader may query each table in a plan.
///
/// The host builds one per request, bound to the session actor (for example from Higgs),
/// and checks each table's View and Unmask grants through Gauge. It must never stand in for
/// the reader with a system identity: background runs pass the person who scheduled them.
///
/// # Examples
///
/// ```
/// use async_trait::async_trait;
/// use spectra_core::warehouse::plan::{DeniedTable, PlanAuthorizer, TableAccess};
///
/// /// Lets the reader see only tables they were granted.
/// struct Granted(Vec<String>);
///
/// #[async_trait]
/// impl PlanAuthorizer for Granted {
///     async fn check(&self, wants: &[TableAccess]) -> Vec<DeniedTable> {
///         wants
///             .iter()
///             .filter(|w| !self.0.contains(&w.table))
///             .map(|w| DeniedTable { table: w.table.clone(), need: w.need })
///             .collect()
///     }
/// }
/// ```
#[async_trait]
pub trait PlanAuthorizer: Send + Sync {
    /// Returns every entry of `wants` the reader lacks; empty means allowed.
    ///
    /// Fail closed: when a grant can't be checked, return that table as denied.
    async fn check(&self, wants: &[TableAccess]) -> Vec<DeniedTable>;
}
