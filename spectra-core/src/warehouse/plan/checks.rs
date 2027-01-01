//! Type, limit and tier checks the validator uses.

use serde_json::Value;

use super::compiled::LimitKind;
use super::error::{NotInWarehouseReason, PlanError};
use super::{Measure, RunLimits};
use crate::query::GridFilterOperator;
use crate::warehouse::relation::{CatalogTable, TableTier, ValueType, WarehouseCatalog};

pub(super) fn check_limits(asked: &RunLimits, ceiling: &RunLimits) -> Result<(), PlanError> {
    let pairs = [
        (
            LimitKind::RowsScanned,
            asked.max_rows_scanned,
            ceiling.max_rows_scanned,
        ),
        (
            LimitKind::ResultRows,
            u64::from(asked.max_result_rows),
            u64::from(ceiling.max_result_rows),
        ),
        (
            LimitKind::Timeout,
            asked.timeout.as_secs(),
            ceiling.timeout.as_secs(),
        ),
    ];
    match pairs.into_iter().find(|(_, a, c)| a > c) {
        Some((limit, asked, ceiling)) => Err(PlanError::OverLimit {
            limit,
            asked,
            ceiling,
        }),
        None => Ok(()),
    }
}

pub(super) fn warehouse_table<'c>(
    catalog: &'c WarehouseCatalog,
    name: &str,
) -> Result<&'c CatalogTable, PlanError> {
    let refuse = |reason| PlanError::NotInWarehouse {
        table: name.to_string(),
        reason,
    };
    let table = catalog
        .table(name)
        .ok_or_else(|| refuse(NotInWarehouseReason::Unknown))?;
    match table.tier {
        TableTier::Warehouse => Ok(table),
        TableTier::EventsOnly => Err(refuse(NotInWarehouseReason::EventsOnly)),
        TableTier::Counter => Err(refuse(NotInWarehouseReason::Counter)),
    }
}

pub(super) fn measure_fits(m: &Measure, ty: ValueType) -> bool {
    match m {
        Measure::Count | Measure::CountDistinct(_) => true,
        Measure::Min(_) | Measure::Max(_) => ty != ValueType::Bool,
        Measure::Sum(_) | Measure::Avg(_) | Measure::P50(_) | Measure::P90(_) | Measure::P99(_) => {
            ty.is_numeric()
        }
    }
}

/// Stable operator name, as it appears in serialized plans.
#[must_use]
pub(crate) fn op_name(op: GridFilterOperator) -> &'static str {
    match op {
        GridFilterOperator::Equals => "equals",
        GridFilterOperator::DoesNotEqual => "does_not_equal",
        GridFilterOperator::Contains => "contains",
        GridFilterOperator::StartsWith => "starts_with",
        GridFilterOperator::EndsWith => "ends_with",
        GridFilterOperator::IsEmpty => "is_empty",
        GridFilterOperator::IsNotEmpty => "is_not_empty",
        GridFilterOperator::GreaterThan => "greater_than",
        GridFilterOperator::GreaterThanOrEqual => "greater_than_or_equal",
        GridFilterOperator::LessThan => "less_than",
        GridFilterOperator::LessThanOrEqual => "less_than_or_equal",
    }
}

pub(super) fn op_fits(ty: ValueType, op: GridFilterOperator, value: &Value) -> bool {
    use GridFilterOperator as Op;
    match op {
        Op::IsEmpty | Op::IsNotEmpty => true,
        Op::Contains | Op::StartsWith | Op::EndsWith => {
            ty == ValueType::String && value.is_string()
        }
        Op::Equals | Op::DoesNotEqual => value_fits(ty, value),
        Op::GreaterThan | Op::GreaterThanOrEqual | Op::LessThan | Op::LessThanOrEqual => {
            ty != ValueType::Bool && value_fits(ty, value)
        }
    }
}

fn value_fits(ty: ValueType, value: &Value) -> bool {
    match ty {
        ValueType::String => value.is_string(),
        ValueType::Int => value.is_i64() || value.is_u64(),
        ValueType::Float => value.is_number(),
        ValueType::Bool => value.is_boolean(),
        ValueType::Timestamp => value
            .as_str()
            .is_some_and(|s| chrono::DateTime::parse_from_rfc3339(s).is_ok()),
    }
}
