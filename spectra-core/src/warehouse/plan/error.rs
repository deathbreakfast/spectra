//! Why a plan was refused.

use super::authorize::DeniedTable;
use super::compiled::LimitKind;
use super::Alias;

/// Why a table can't be read from the warehouse.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotInWarehouseReason {
    /// An event table without a `warehouse` block: query it in the event explorer.
    EventsOnly,
    /// A counter family: counters never go to the warehouse.
    Counter,
    /// This host has no warehouse backend.
    NoWarehouse,
    /// No table by that name is registered.
    Unknown,
}

/// Why a plan was refused before any backend saw it. Carries names only, never values.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PlanError {
    /// A table isn't in the warehouse.
    #[error("{table} isn't in the warehouse ({reason:?})")]
    NotInWarehouse {
        /// Table name.
        table: String,
        /// Why not.
        reason: NotInWarehouseReason,
    },
    /// The relation isn't declared on the alias's table.
    #[error("no relation {name} on {from}")]
    UnknownRelation {
        /// Alias the join starts from.
        from: Alias,
        /// Relation name.
        name: String,
    },
    /// The field isn't in the alias's table.
    #[error("no field {field} on {alias}")]
    UnknownField {
        /// Alias (or step table).
        alias: Alias,
        /// Field name.
        field: String,
    },
    /// A join key or funnel `by` column isn't a key field.
    #[error("{alias}.{field} isn't a key field")]
    NotAKey {
        /// Alias.
        alias: Alias,
        /// Field name.
        field: String,
    },
    /// A filter or measure doesn't fit the field's type.
    #[error("{op} doesn't fit the type of {alias}.{field}")]
    TypeMismatch {
        /// Alias (or step table).
        alias: Alias,
        /// Field name.
        field: String,
        /// Operator or measure name.
        op: String,
    },
    /// The reader lacks a grant on one or more tables.
    #[error("missing access: {}", tables.iter().map(ToString::to_string).collect::<Vec<_>>().join(", "))]
    Denied {
        /// Each table with the role it needs.
        tables: Vec<DeniedTable>,
    },
    /// A limit is above the host's ceiling.
    #[error("{limit} {asked} is above the host's ceiling of {ceiling}")]
    OverLimit {
        /// Which limit.
        limit: LimitKind,
        /// What the plan asked for (seconds for the timeout).
        asked: u64,
        /// The host's ceiling.
        ceiling: u64,
    },
    /// The alias isn't defined by the base table or an earlier join.
    #[error("no table aliased {alias}")]
    UnknownAlias {
        /// Alias.
        alias: Alias,
    },
    /// Two tables in the plan share an alias.
    #[error("alias {alias} is used twice")]
    DuplicateAlias {
        /// Alias.
        alias: Alias,
    },
    /// The join kind doesn't fit the tables: a window join needs event times on both sides,
    /// an as-of join needs an export table (with `valid_from`) on the joined side.
    #[error("can't join {alias} that way: {reason}")]
    JoinNotAllowed {
        /// Alias being joined.
        alias: Alias,
        /// Why.
        reason: String,
    },
    /// A funnel or retention step's table has no subject, or a different subject kind.
    #[error("{table} doesn't share the plan's subject")]
    SubjectMismatch {
        /// Step table.
        table: String,
    },
    /// The plan's shape is invalid (reversed days, a one-step funnel, a zero window, …).
    #[error("invalid plan: {reason}")]
    InvalidShape {
        /// What's wrong.
        reason: String,
    },
}

impl PlanError {
    /// Short variant name for tracing and metrics labels.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::NotInWarehouse { .. } => "not_in_warehouse",
            Self::UnknownRelation { .. } => "unknown_relation",
            Self::UnknownField { .. } => "unknown_field",
            Self::NotAKey { .. } => "not_a_key",
            Self::TypeMismatch { .. } => "type_mismatch",
            Self::Denied { .. } => "denied",
            Self::OverLimit { .. } => "over_limit",
            Self::UnknownAlias { .. } => "unknown_alias",
            Self::DuplicateAlias { .. } => "duplicate_alias",
            Self::JoinNotAllowed { .. } => "join_not_allowed",
            Self::SubjectMismatch { .. } => "subject_mismatch",
            Self::InvalidShape { .. } => "invalid_shape",
        }
    }

    pub(super) fn shape(reason: &str) -> Self {
        Self::InvalidShape {
            reason: reason.to_string(),
        }
    }
}
