//! Checking a plan against the catalog and the reader's grants.

use std::collections::BTreeMap;

use super::authorize::{AccessNeed, PlanAuthorizer, TableAccess};
use super::checks::{check_limits, measure_fits, op_fits, op_name, warehouse_table};
use super::compiled::LimitKind;
use super::error::{NotInWarehouseReason, PlanError};
use super::{
    Alias, ColumnRef, FunnelStep, JoinKind, PlanOutput, RunLimits, StepFilter, WarehousePlan,
    WindowPick,
};
use crate::warehouse::relation::{CatalogTable, ValueType, WarehouseCatalog};

/// A table alias as resolved against the catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedAlias {
    /// Logical table name.
    pub table: String,
    /// Rows have an event time `ts`.
    pub has_ts: bool,
    /// Rows have `valid_from` (export tables).
    pub has_valid_from: bool,
    /// The table's subject field, when declared.
    pub subject_field: Option<String>,
    /// A window join with [`WindowPick::Count`]: the alias's only column is `count`.
    pub count_only: bool,
    /// Fields of the table that hold personal data. Runs mask them (see
    /// [`ValidatedPlan::is_pii`]).
    pub pii_fields: Vec<String>,
}

impl ResolvedAlias {
    fn of(table: &CatalogTable) -> Self {
        Self {
            table: table.name.clone(),
            has_ts: table.has_ts,
            has_valid_from: table.has_valid_from,
            subject_field: table.subject.as_ref().map(|s| s.field.clone()),
            count_only: false,
            pii_fields: table
                .fields
                .iter()
                .filter(|f| f.pii)
                .map(|f| f.name.clone())
                .collect(),
        }
    }
}

/// A join as resolved: which key fields it matches on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedJoin {
    /// Alias the join starts from.
    pub from_alias: Alias,
    /// Key field on that alias.
    pub from_field: String,
    /// Alias of the joined table.
    pub alias: Alias,
    /// Joined table.
    pub table: String,
    /// Key field on the joined table.
    pub to_field: String,
    /// Join kind.
    pub kind: JoinKind,
}

/// A funnel or retention step as resolved: its table, subject field and filters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedStep {
    /// Step table.
    pub table: String,
    /// The table's subject field.
    pub subject_field: String,
    /// Step filters.
    pub filters: Vec<StepFilter>,
}

/// A plan that passed [`WarehousePlan::validate`]. Only validation creates one, so a backend
/// given a `ValidatedPlan` knows every name in it exists and the reader may read every table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedPlan {
    plan: WarehousePlan,
    aliases: BTreeMap<Alias, ResolvedAlias>,
    joins: Vec<ResolvedJoin>,
    steps: Vec<ResolvedStep>,
}

impl ValidatedPlan {
    /// The plan as written.
    #[must_use]
    pub fn plan(&self) -> &WarehousePlan {
        &self.plan
    }

    /// Looks up an alias.
    #[must_use]
    pub fn alias(&self, alias: &str) -> Option<&ResolvedAlias> {
        self.aliases.get(alias)
    }

    /// The base table's alias.
    #[must_use]
    pub fn base(&self) -> &ResolvedAlias {
        // Validation inserts the base alias before anything else can be added.
        &self.aliases[&self.plan.base.alias]
    }

    /// Joins, in plan order.
    #[must_use]
    pub fn joins(&self) -> &[ResolvedJoin] {
        &self.joins
    }

    /// True when `column` is a personal field. Every backend masks such values in what a run
    /// returns: raw values in row output and `min`/`max` become [`crate::PII_MASK`], and
    /// group-by values become stand-in labels ([`crate::stand_in_labels`]) salted per run.
    /// A plan needs only View, so nothing personal comes back unmasked.
    #[must_use]
    pub fn is_pii(&self, column: &ColumnRef) -> bool {
        self.aliases
            .get(&column.alias)
            .is_some_and(|a| a.pii_fields.contains(&column.field))
    }

    /// Funnel steps in order, or `[cohort, returning]` for retention; empty otherwise.
    #[must_use]
    pub fn steps(&self) -> &[ResolvedStep] {
        &self.steps
    }

    /// Every table the plan reads, sorted and deduplicated.
    #[must_use]
    pub fn tables(&self) -> Vec<String> {
        let mut t: Vec<String> = self
            .aliases
            .values()
            .map(|a| a.table.clone())
            .chain(self.steps.iter().map(|s| s.table.clone()))
            .collect();
        t.sort();
        t.dedup();
        t
    }
}

impl WarehousePlan {
    /// Checks the plan against `catalog`, the host's `ceiling`, and the reader's grants.
    ///
    /// Asks the `authorizer` for View on every table, which reads rows with personal fields
    /// masked; see [`ValidatedPlan::is_pii`] for how runs mask them.
    ///
    /// Refuses a table that isn't in the warehouse, an undeclared relation, a field not in
    /// its table, a join key or funnel `by` that isn't a key, a filter or measure that doesn't
    /// fit its field's type, limits above the ceiling, and (last) any table the
    /// `authorizer` denies View on, naming each with the role it needs.
    pub async fn validate(
        &self,
        catalog: &WarehouseCatalog,
        authorizer: &dyn PlanAuthorizer,
        ceiling: &RunLimits,
    ) -> Result<ValidatedPlan, PlanError> {
        let result = match self.resolve(catalog, ceiling) {
            Ok(validated) => {
                let wants: Vec<TableAccess> = validated
                    .tables()
                    .into_iter()
                    .map(|table| TableAccess {
                        table,
                        need: AccessNeed::View,
                    })
                    .collect();
                let denied = authorizer.check(&wants).await;
                if denied.is_empty() {
                    Ok(validated)
                } else {
                    Err(PlanError::Denied { tables: denied })
                }
            }
            Err(e) => Err(e),
        };
        if let Err(e) = &result {
            tracing::debug!(reason = e.kind(), "spectra.plan.refused");
        }
        result
    }

    fn resolve(
        &self,
        catalog: &WarehouseCatalog,
        ceiling: &RunLimits,
    ) -> Result<ValidatedPlan, PlanError> {
        check_limits(&self.limits, ceiling)?;
        if self.days.first > self.days.last {
            return Err(PlanError::shape("days end before they start"));
        }
        if self.sample.is_some_and(|s| !(1..=100).contains(&s.percent)) {
            return Err(PlanError::shape("sample percent must be 1 to 100"));
        }
        if !catalog.warehouse_enabled {
            return Err(PlanError::NotInWarehouse {
                table: self.base.table.clone(),
                reason: NotInWarehouseReason::NoWarehouse,
            });
        }
        let base = warehouse_table(catalog, &self.base.table)?;
        let mut v = ValidatedPlan {
            plan: self.clone(),
            aliases: BTreeMap::from([(self.base.alias.clone(), ResolvedAlias::of(base))]),
            joins: Vec::new(),
            steps: Vec::new(),
        };
        for join in &self.joins {
            resolve_join(catalog, &mut v, join)?;
        }
        for f in &self.filters {
            let ty = column_type(catalog, &v, &ColumnRef::new(&f.alias, &f.field))?;
            if !op_fits(ty, f.op, &f.value) {
                return Err(mismatch(&f.alias, &f.field, op_name(f.op)));
            }
        }
        resolve_output(catalog, &mut v)?;
        Ok(v)
    }
}

fn mismatch(alias: &str, field: &str, op: &str) -> PlanError {
    PlanError::TypeMismatch {
        alias: alias.to_string(),
        field: field.to_string(),
        op: op.to_string(),
    }
}

fn resolve_join(
    catalog: &WarehouseCatalog,
    v: &mut ValidatedPlan,
    join: &super::JoinStep,
) -> Result<(), PlanError> {
    let from_alias = &join.relation.from_alias;
    let from = v
        .aliases
        .get(from_alias)
        .ok_or_else(|| PlanError::UnknownAlias {
            alias: from_alias.clone(),
        })?
        .clone();
    if from.count_only {
        return Err(PlanError::JoinNotAllowed {
            alias: join.alias.clone(),
            reason: "a counted window join has no rows to join from".into(),
        });
    }
    let relation = catalog
        .relation(&from.table, &join.relation.name)
        .ok_or_else(|| PlanError::UnknownRelation {
            from: from_alias.clone(),
            name: join.relation.name.clone(),
        })?;
    let target = warehouse_table(catalog, &relation.target_table)?;
    if v.aliases.contains_key(&join.alias) {
        return Err(PlanError::DuplicateAlias {
            alias: join.alias.clone(),
        });
    }
    let from_key = catalog
        .table(&from.table)
        .and_then(|t| t.field_named(&relation.field))
        .and_then(|f| f.key);
    if from_key.is_none() {
        return Err(PlanError::NotAKey {
            alias: from_alias.clone(),
            field: relation.field.clone(),
        });
    }
    if target
        .field_named(&relation.target_field)
        .and_then(|f| f.key)
        .is_none()
    {
        return Err(PlanError::NotAKey {
            alias: join.alias.clone(),
            field: relation.target_field.clone(),
        });
    }
    let refuse = |reason: &str| PlanError::JoinNotAllowed {
        alias: join.alias.clone(),
        reason: reason.to_string(),
    };
    let mut resolved = ResolvedAlias::of(target);
    match join.kind {
        JoinKind::Inner | JoinKind::Left => {}
        JoinKind::Window { within, pick, .. } => {
            if !target.has_ts || !from.has_ts {
                return Err(refuse("window joins need event times on both tables"));
            }
            if within.is_zero() {
                return Err(PlanError::shape("a window join needs a window above zero"));
            }
            resolved.count_only = pick == WindowPick::Count;
        }
        JoinKind::AsOf => {
            if !target.has_valid_from {
                return Err(refuse(
                    "as-of joins need an export table on the joined side",
                ));
            }
            if !from.has_ts {
                return Err(refuse(
                    "as-of joins need event times on the table joined from",
                ));
            }
        }
    }
    v.joins.push(ResolvedJoin {
        from_alias: from_alias.clone(),
        from_field: relation.field.clone(),
        alias: join.alias.clone(),
        table: target.name.clone(),
        to_field: relation.target_field.clone(),
        kind: join.kind,
    });
    v.aliases.insert(join.alias.clone(), resolved);
    Ok(())
}

fn column_type(
    catalog: &WarehouseCatalog,
    v: &ValidatedPlan,
    col: &ColumnRef,
) -> Result<ValueType, PlanError> {
    let alias = v
        .aliases
        .get(&col.alias)
        .ok_or_else(|| PlanError::UnknownAlias {
            alias: col.alias.clone(),
        })?;
    let unknown = || PlanError::UnknownField {
        alias: col.alias.clone(),
        field: col.field.clone(),
    };
    if alias.count_only {
        return if col.field == "count" {
            Ok(ValueType::Int)
        } else {
            Err(unknown())
        };
    }
    catalog
        .table(&alias.table)
        .and_then(|t| t.value_type(&col.field))
        .ok_or_else(unknown)
}

fn resolve_output(catalog: &WarehouseCatalog, v: &mut ValidatedPlan) -> Result<(), PlanError> {
    let plan = v.plan.clone();
    match &plan.output {
        PlanOutput::Rows {
            columns,
            sort,
            limit,
        } => {
            if columns.is_empty() || *limit == 0 {
                return Err(PlanError::shape("row output needs columns and a limit"));
            }
            for c in columns.iter().chain(sort.iter().map(|s| &s.column)) {
                column_type(catalog, v, c)?;
            }
            if *limit > plan.limits.max_result_rows {
                return Err(PlanError::OverLimit {
                    limit: LimitKind::ResultRows,
                    asked: u64::from(*limit),
                    ceiling: u64::from(plan.limits.max_result_rows),
                });
            }
        }
        PlanOutput::Aggregate {
            measures,
            group_by,
            bucket,
        } => {
            if measures.is_empty() {
                return Err(PlanError::shape("an aggregate needs a measure"));
            }
            for c in group_by {
                column_type(catalog, v, c)?;
            }
            for m in measures {
                if let Some(c) = m.column() {
                    let ty = column_type(catalog, v, c)?;
                    if !measure_fits(m, ty) {
                        return Err(mismatch(&c.alias, &c.field, m.op_name()));
                    }
                }
            }
            if bucket.is_some() && !v.base().has_ts {
                return Err(PlanError::shape(
                    "time buckets need a base table with event times",
                ));
            }
        }
        PlanOutput::Funnel { steps, within, by } => {
            no_joins_or_filters(&plan)?;
            if steps.len() < 2 {
                return Err(PlanError::shape("a funnel needs at least two steps"));
            }
            if within.is_zero() {
                return Err(PlanError::shape("a funnel needs a window above zero"));
            }
            let kind = subject_kind(catalog, v, by)?;
            v.steps = steps
                .iter()
                .map(|s| resolve_step(catalog, s, &kind))
                .collect::<Result<_, _>>()?;
        }
        PlanOutput::Retention {
            cohort,
            returning,
            periods,
            by,
            ..
        } => {
            no_joins_or_filters(&plan)?;
            if *periods == 0 {
                return Err(PlanError::shape("retention needs at least one period"));
            }
            let kind = subject_kind(catalog, v, by)?;
            v.steps = vec![
                resolve_step(catalog, cohort, &kind)?,
                resolve_step(catalog, returning, &kind)?,
            ];
        }
    }
    Ok(())
}

fn no_joins_or_filters(plan: &WarehousePlan) -> Result<(), PlanError> {
    if plan.joins.is_empty() && plan.filters.is_empty() {
        Ok(())
    } else {
        Err(PlanError::shape(
            "funnels and retention filter per step and don't join",
        ))
    }
}

/// The `by` column must be the base table's subject key; returns the subject kind.
fn subject_kind(
    catalog: &WarehouseCatalog,
    v: &ValidatedPlan,
    by: &ColumnRef,
) -> Result<String, PlanError> {
    column_type(catalog, v, by)?;
    let not_key = || PlanError::NotAKey {
        alias: by.alias.clone(),
        field: by.field.clone(),
    };
    let alias = v.alias(&by.alias).ok_or_else(not_key)?;
    let table = catalog.table(&alias.table).ok_or_else(not_key)?;
    if table.field_named(&by.field).and_then(|f| f.key).is_none() {
        return Err(not_key());
    }
    match &table.subject {
        Some(s) if s.field == by.field => Ok(s.kind.clone()),
        _ => Err(PlanError::SubjectMismatch {
            table: table.name.clone(),
        }),
    }
}

fn resolve_step(
    catalog: &WarehouseCatalog,
    step: &FunnelStep,
    kind: &str,
) -> Result<ResolvedStep, PlanError> {
    let table = warehouse_table(catalog, &step.table)?;
    if !table.has_ts {
        return Err(PlanError::shape(
            "funnel and retention steps need event tables",
        ));
    }
    let subject = match &table.subject {
        Some(s) if s.kind == kind => s,
        _ => {
            return Err(PlanError::SubjectMismatch {
                table: table.name.clone(),
            })
        }
    };
    for f in &step.filters {
        let ty = table
            .value_type(&f.field)
            .ok_or_else(|| PlanError::UnknownField {
                alias: table.name.clone(),
                field: f.field.clone(),
            })?;
        if !op_fits(ty, f.op, &f.value) {
            return Err(mismatch(&table.name, &f.field, op_name(f.op)));
        }
    }
    Ok(ResolvedStep {
        table: table.name.clone(),
        subject_field: subject.field.clone(),
        filters: step.filters.clone(),
    })
}
