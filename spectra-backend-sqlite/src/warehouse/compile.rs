//! Compiles a [`ValidatedPlan`] into one SQLite statement.
//!
//! Every identifier comes from the catalog (checked with `validate_spectra_ident` and quoted),
//! table aliases are generated (`t0`, `t1`, …), and every value from the plan is a numbered
//! `?N` parameter: days, filter values, window lengths, sample seed and percent, the period
//! count and the row limit. The query text never holds a plan value. The shape:
//!
//! - **Base scan:** the base table's shards for the plan's days; a sample keeps rows whose
//!   stored hash, mixed with the seed, falls under the percent.
//! - **Joins:** inner and left joins match the relation keys. Window joins use correlated
//!   subqueries: `First` and `Last` join the one row the subquery picks, `Count` is a
//!   correlated `COUNT(*)`, and `All` is a left join on the time range. As-of joins pick the
//!   latest row at or before the base row's time with a correlated subquery, and a `deleted`
//!   latest row is no match.
//! - **Filters** apply after the joins. **Outputs:** rows with `ORDER BY` (ties keep the
//!   reference order: base rows by day and position, joined rows by time), aggregates with
//!   `GROUP BY` (percentiles come back as a value list the runner ranks), funnels and
//!   retention grids as CTEs over each step's events.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use chrono::{Duration as ChronoDuration, NaiveDate};
use serde_json::{json, Value};
use spectra_core::warehouse::plan::{
    Bucket, ColumnRef, Direction, JoinKind, Measure, PlanOutput, ResolvedJoin, ResolvedStep,
    StepFilter, ValidatedPlan, WindowPick,
};
use spectra_core::warehouse::relation::{CatalogTable, ValueType, WarehouseCatalog};
use spectra_core::{Error, GridFilterOperator, Result};

use super::shard::{day_text, field_column, parse_micros, shard_table, warehouse_table};

const MICROS_PER_HOUR: i64 = 3_600_000_000;
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// How the runner turns one result column back into JSON.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Decode {
    /// Stored scalar as is.
    Plain,
    /// 0/1 to a bool.
    Bool,
    /// Epoch microseconds to RFC 3339.
    Time,
    /// A whole number.
    Int,
    /// A float.
    Float,
    /// A JSON list of values, ranked to this nearest-rank percentile.
    Percentile(f64),
}

/// What the statement returns and how to read it.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Shape {
    /// Rows or aggregates: one column per decode.
    Table(Vec<Decode>),
    /// One row with the subjects reaching each step; the step tables in order.
    Funnel(Vec<String>),
    /// `(cohort, k, subjects)` rows, `k = -1` for the cohort size; the period count.
    Retention(u8),
}

/// Days of one table a run reads, for the row counter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Read {
    pub table: String,
    pub first: NaiveDate,
    pub last: NaiveDate,
}

/// A compiled statement.
#[derive(Debug, Clone)]
pub(super) struct Sql {
    pub text: String,
    pub params: Vec<Value>,
    pub shape: Shape,
    pub reads: Vec<Read>,
}

/// Days a join target must be read for, given the plan's days (as the reference does).
fn target_days(kind: JoinKind, first: NaiveDate, last: NaiveDate) -> (NaiveDate, NaiveDate) {
    match kind {
        JoinKind::Inner | JoinKind::Left => (first, last),
        JoinKind::Window { within, .. } => {
            let pad = chrono::Days::new(within.as_secs().div_ceil(86_400));
            (
                first.checked_sub_days(pad).unwrap_or(NaiveDate::MIN),
                last.checked_add_days(pad).unwrap_or(NaiveDate::MAX),
            )
        }
        JoinKind::AsOf => (NaiveDate::MIN, last),
    }
}

/// A duration in microseconds, capped so adding it to a stored time can't overflow.
fn duration_micros(d: std::time::Duration) -> i64 {
    ChronoDuration::from_std(d)
        .ok()
        .and_then(|d| d.num_microseconds())
        .unwrap_or(i64::MAX)
        .min(i64::MAX / 4)
}

fn decode_for(t: ValueType) -> Decode {
    match t {
        ValueType::Bool => Decode::Bool,
        ValueType::Timestamp => Decode::Time,
        ValueType::String | ValueType::Int | ValueType::Float => Decode::Plain,
    }
}

/// The SQL for `field` of a row of `table` under SQL alias `t`, and how to decode it.
fn field_expr(t: &str, table: &CatalogTable, field: &str) -> Result<(String, Decode)> {
    if field == "ts" || field == "valid_from" {
        return Ok((format!("{t}.ts"), Decode::Time));
    }
    let f = table.field_named(field).ok_or_else(|| {
        Error::config(format!(
            "field {field} is not in warehouse table {} (operation=sqlite_warehouse_compile)",
            table.name
        ))
    })?;
    Ok((
        format!("{t}.{}", field_column(field)?),
        decode_for(f.value_type),
    ))
}

/// Start of the bucket holding the epoch-microsecond time `e` (UTC; weeks start on Monday).
fn bucket_start(e: &str, bucket: Bucket) -> String {
    let floor = |unit: i64| format!("({e} - ((({e} % {unit}) + {unit}) % {unit}))");
    match bucket {
        Bucket::Hour => floor(MICROS_PER_HOUR),
        Bucket::Day => floor(MICROS_PER_DAY),
        Bucket::Week => {
            let day = floor(MICROS_PER_DAY);
            format!(
                "({day} - ((((({day} / {MICROS_PER_DAY}) + 3) % 7) + 7) % 7) * {MICROS_PER_DAY})"
            )
        }
        Bucket::Month => {
            format!("(unixepoch(({e}) / 1000000, 'unixepoch', 'start of month') * 1000000)")
        }
    }
}

/// The bucket `k` periods after the bucket start `start`.
fn add_periods(start: &str, bucket: Bucket, k: &str) -> String {
    match bucket {
        Bucket::Hour => format!("({start} + ({k}) * {MICROS_PER_HOUR})"),
        Bucket::Day => format!("({start} + ({k}) * {MICROS_PER_DAY})"),
        Bucket::Week => format!("({start} + ({k}) * {})", 7 * MICROS_PER_DAY),
        Bucket::Month => format!(
            "(unixepoch(({start}) / 1000000, 'unixepoch', '+' || ({k}) || ' months') * 1000000)"
        ),
    }
}

struct Compiler<'a> {
    plan: &'a ValidatedPlan,
    catalog: &'a WarehouseCatalog,
    params: Vec<Value>,
    /// Plan alias to generated SQL alias.
    sql_alias: BTreeMap<String, String>,
    /// Count-only window aliases to their correlated count.
    counts: BTreeMap<String, String>,
    reads: Vec<Read>,
}

impl<'a> Compiler<'a> {
    fn bind(&mut self, v: Value) -> String {
        self.params.push(v);
        format!("?{}", self.params.len())
    }

    fn table(&self, name: &str) -> Result<&'a CatalogTable> {
        warehouse_table(self.catalog, name)
    }

    fn alias_table(&self, alias: &str) -> Result<&'a CatalogTable> {
        let resolved = self.plan.alias(alias).ok_or_else(|| {
            Error::config("plan alias not resolved (operation=sqlite_warehouse_compile)")
        })?;
        self.table(&resolved.table)
    }

    fn column(&self, c: &ColumnRef) -> Result<(String, Decode)> {
        if let Some(expr) = self.counts.get(&c.alias) {
            return Ok((expr.clone(), Decode::Int));
        }
        let t = self.sql_alias.get(&c.alias).ok_or_else(|| {
            Error::config("column alias not in plan (operation=sqlite_warehouse_compile)")
        })?;
        field_expr(t, self.alias_table(&c.alias)?, &c.field)
    }

    /// Binds a filter operand for a column read with `decode`: times as epoch microseconds.
    fn operand(&mut self, value: &Value, decode: Decode) -> String {
        let v = match (decode, value) {
            (Decode::Time, Value::String(s)) => {
                parse_micros(s).map_or_else(|| value.clone(), |m| json!(m))
            }
            _ => value.clone(),
        };
        self.bind(v)
    }

    /// One filter, with the reference semantics: a null passes only `is_empty`, text
    /// matches are case-sensitive.
    fn filter(&mut self, e: &str, decode: Decode, op: GridFilterOperator, value: &Value) -> String {
        use GridFilterOperator as Op;
        match op {
            Op::IsEmpty => format!("({e} IS NULL OR {e} = '')"),
            Op::IsNotEmpty => format!("({e} IS NOT NULL AND {e} <> '')"),
            Op::Equals => format!("{e} = {}", self.operand(value, decode)),
            Op::DoesNotEqual => format!("{e} <> {}", self.operand(value, decode)),
            Op::GreaterThan => format!("{e} > {}", self.operand(value, decode)),
            Op::GreaterThanOrEqual => format!("{e} >= {}", self.operand(value, decode)),
            Op::LessThan => format!("{e} < {}", self.operand(value, decode)),
            Op::LessThanOrEqual => format!("{e} <= {}", self.operand(value, decode)),
            Op::Contains | Op::StartsWith | Op::EndsWith => {
                let p = self.bind(value.clone());
                let test = match op {
                    Op::Contains => format!("instr({e}, {p}) > 0"),
                    Op::StartsWith => format!("instr({e}, {p}) = 1"),
                    _ => format!("(length({p}) = 0 OR substr({e}, -length({p})) = {p})"),
                };
                format!("(typeof({e}) = 'text' AND typeof({p}) = 'text' AND {test})")
            }
        }
    }

    fn days(&mut self, first: NaiveDate, last: NaiveDate) -> (String, String) {
        (
            self.bind(json!(day_text(first))),
            self.bind(json!(day_text(last))),
        )
    }

    /// One join: its `JOIN` clause (none for a counted window) and whether it can add rows.
    fn join(&mut self, k: usize, j: &ResolvedJoin) -> Result<(String, bool)> {
        let p = self.plan.plan();
        let target = self.table(&j.table)?;
        let tbl = shard_table(&j.table)?;
        let tf = self.sql_alias.get(&j.from_alias).cloned().ok_or_else(|| {
            Error::config("join alias not in plan (operation=sqlite_warehouse_compile)")
        })?;
        let (from_key, _) = field_expr(&tf, self.alias_table(&j.from_alias)?, &j.from_field)?;
        let tk = format!("t{k}");
        let w = format!("w{k}");
        let (first, last) = target_days(j.kind, p.days.first, p.days.last);
        self.reads.push(Read {
            table: j.table.clone(),
            first,
            last,
        });
        let (to_key_t, _) = field_expr(&tk, target, &j.to_field)?;
        let (to_key_w, _) = field_expr(&w, target, &j.to_field)?;
        let clause = match j.kind {
            JoinKind::Inner | JoinKind::Left => {
                let (lo, hi) = self.days(first, last);
                let kw = if matches!(j.kind, JoinKind::Inner) {
                    "JOIN"
                } else {
                    "LEFT JOIN"
                };
                (
                    format!(
                        "{kw} {tbl} AS {tk} ON {tk}.day BETWEEN {lo} AND {hi} AND {to_key_t} = {from_key}"
                    ),
                    true,
                )
            }
            JoinKind::Window {
                within,
                direction,
                pick,
            } => {
                let (lo, hi) = self.days(first, last);
                let span = self.bind(json!(duration_micros(within)));
                let range = |a: &str| match direction {
                    Direction::After => {
                        format!("{a}.ts > {tf}.ts AND {a}.ts <= {tf}.ts + {span}")
                    }
                    Direction::Before => {
                        format!("{a}.ts >= {tf}.ts - {span} AND {a}.ts < {tf}.ts")
                    }
                };
                let matches_w = format!(
                    "{w}.day BETWEEN {lo} AND {hi} AND {to_key_w} = {from_key} AND {}",
                    range(&w)
                );
                match pick {
                    WindowPick::First | WindowPick::Last => {
                        let dir = if matches!(pick, WindowPick::First) { "ASC" } else { "DESC" };
                        (
                            format!(
                                "LEFT JOIN {tbl} AS {tk} ON {tk}.seq = (SELECT {w}.seq FROM {tbl} AS {w} \
                                 WHERE {matches_w} ORDER BY {w}.ts {dir}, {w}.day {dir}, {w}.seq {dir} LIMIT 1)"
                            ),
                            false,
                        )
                    }
                    WindowPick::Count => {
                        self.counts.insert(
                            j.alias.clone(),
                            format!("(SELECT COUNT(*) FROM {tbl} AS {w} WHERE {matches_w})"),
                        );
                        (String::new(), false)
                    }
                    WindowPick::All => (
                        format!(
                            "LEFT JOIN {tbl} AS {tk} ON {tk}.day BETWEEN {lo} AND {hi} AND {to_key_t} = {from_key} AND {}",
                            range(&tk)
                        ),
                        true,
                    ),
                }
            }
            JoinKind::AsOf => {
                let hi = self.bind(json!(day_text(last)));
                (
                    format!(
                        "LEFT JOIN {tbl} AS {tk} ON {tk}.seq = (SELECT {w}.seq FROM {tbl} AS {w} \
                         WHERE {w}.day <= {hi} AND {to_key_w} = {from_key} AND {w}.ts <= {tf}.ts \
                         ORDER BY {w}.ts DESC, {w}.day DESC, {w}.seq DESC LIMIT 1) AND {tk}.deleted = 0"
                    ),
                    false,
                )
            }
        };
        Ok(clause)
    }

    fn measure(&self, m: &Measure) -> Result<(String, Decode)> {
        let col = m.column().map(|c| self.column(c)).transpose()?;
        let e = col.as_ref().map_or("NULL", |(e, _)| e.as_str());
        let input = col.as_ref().map_or(Decode::Plain, |(_, d)| *d);
        Ok(match m {
            Measure::Count => ("COUNT(*)".to_string(), Decode::Int),
            Measure::CountDistinct(_) => (format!("COUNT(DISTINCT {e})"), Decode::Int),
            Measure::Sum(_) => (
                format!("(CASE WHEN COUNT({e}) = 0 THEN NULL ELSE TOTAL({e}) END)"),
                Decode::Float,
            ),
            Measure::Avg(_) => (format!("AVG({e})"), Decode::Float),
            Measure::Min(_) => (format!("MIN({e})"), input),
            Measure::Max(_) => (format!("MAX({e})"), input),
            Measure::P50(_) | Measure::P90(_) | Measure::P99(_) => {
                let p = match m {
                    Measure::P50(_) => 0.5,
                    Measure::P90(_) => 0.9,
                    _ => 0.99,
                };
                (
                    format!("json_group_array({e}) FILTER (WHERE {e} IS NOT NULL)"),
                    Decode::Percentile(p),
                )
            }
        })
    }

    /// Rows and aggregates: the base scan, joins, filters, then the output.
    fn table_query(&mut self) -> Result<Sql> {
        let p = self.plan.plan();
        let base = self.table(&p.base.table)?;
        self.sql_alias.insert(p.base.alias.clone(), "t0".into());
        for (k, j) in self.plan.joins().iter().enumerate() {
            self.sql_alias
                .insert(j.alias.clone(), format!("t{}", k + 1));
        }
        self.reads.push(Read {
            table: base.name.clone(),
            first: p.days.first,
            last: p.days.last,
        });
        let mut from = format!("FROM {} AS t0", shard_table(&base.name)?);
        let mut expanding = Vec::new();
        let joins = self.plan.joins().to_vec();
        for (k, j) in joins.iter().enumerate() {
            let (clause, adds_rows) = self.join(k + 1, j)?;
            if !clause.is_empty() {
                let _ = write!(from, "\n{clause}");
            }
            if adds_rows {
                expanding.push(format!("t{}", k + 1));
            }
        }
        let (lo, hi) = self.days(p.days.first, p.days.last);
        let mut conds = vec![format!("t0.day BETWEEN {lo} AND {hi}")];
        if let Some(s) = p.sample {
            let seed = self.bind(json!(s.seed as i64));
            let pct = self.bind(json!(s.percent));
            conds.push(format!("spectra_sample(t0._sample, {seed}) < {pct}"));
        }
        for f in &p.filters {
            let (e, d) = self.column(&ColumnRef::new(&f.alias, &f.field))?;
            conds.push(self.filter(&e, d, f.op, &f.value));
        }
        let cap = p.limits.max_result_rows;
        let mut text = String::new();
        let mut decodes = Vec::new();
        match &p.output {
            PlanOutput::Rows {
                columns,
                sort,
                limit,
            } => {
                let mut select = Vec::new();
                for c in columns {
                    let (e, d) = self.column(c)?;
                    select.push(e);
                    decodes.push(d);
                }
                let mut order = Vec::new();
                for s in sort {
                    let (e, _) = self.column(&s.column)?;
                    order.push(format!("{e}{}", if s.desc { " DESC" } else { "" }));
                }
                order.push("t0.day".into());
                order.push("t0.seq".into());
                for t in &expanding {
                    order.extend([format!("{t}.ts"), format!("{t}.day"), format!("{t}.seq")]);
                }
                let limit = self.bind(json!((*limit).min(cap)));
                let _ = write!(
                    text,
                    "SELECT {}\n{from}\nWHERE {}\nORDER BY {}\nLIMIT {limit}",
                    select.join(", "),
                    conds.join("\n  AND "),
                    order.join(", ")
                );
            }
            PlanOutput::Aggregate {
                measures,
                group_by,
                bucket,
            } => {
                let mut keys = Vec::new();
                if let Some(b) = bucket {
                    keys.push(bucket_start("t0.ts", *b));
                    decodes.push(Decode::Time);
                }
                for c in group_by {
                    let (e, d) = self.column(c)?;
                    keys.push(e);
                    decodes.push(d);
                }
                let mut select = keys.clone();
                for m in measures {
                    let (e, d) = self.measure(m)?;
                    select.push(e);
                    decodes.push(d);
                }
                let limit = self.bind(json!(cap));
                let grouping = if keys.is_empty() {
                    // No groups: an empty input gives no row, as in the reference.
                    "HAVING COUNT(*) > 0".to_string()
                } else {
                    format!("GROUP BY {0}\nORDER BY {0}", keys.join(", "))
                };
                let _ = write!(
                    text,
                    "SELECT {}\n{from}\nWHERE {}\n{grouping}\nLIMIT {limit}",
                    select.join(", "),
                    conds.join("\n  AND "),
                );
            }
            PlanOutput::Funnel { .. } | PlanOutput::Retention { .. } => {}
        }
        Ok(Sql {
            text,
            params: std::mem::take(&mut self.params),
            shape: Shape::Table(decodes),
            reads: std::mem::take(&mut self.reads),
        })
    }

    /// `e{k}`: one step's events as `(subject, ts)`, filtered and sampled by subject.
    fn step_cte(&mut self, k: usize, step: &ResolvedStep, lo: &str, hi: &str) -> Result<String> {
        let p = self.plan.plan();
        let table = self.table(&step.table)?;
        self.reads.push(Read {
            table: table.name.clone(),
            first: p.days.first,
            last: p.days.last,
        });
        let sa = format!("s{k}");
        let (subj, _) = field_expr(&sa, table, &step.subject_field)?;
        let mut conds = vec![
            format!("{sa}.day BETWEEN {lo} AND {hi}"),
            format!("{subj} IS NOT NULL"),
        ];
        for StepFilter { field, op, value } in &step.filters {
            let (expr, decode) = field_expr(&sa, table, field)?;
            conds.push(self.filter(&expr, decode, *op, value));
        }
        if let Some(sample) = p.sample {
            let seed = self.bind(json!(sample.seed as i64));
            let pct = self.bind(json!(sample.percent));
            conds.push(format!(
                "spectra_sample_key(CAST({subj} AS TEXT), {seed}) < {pct}"
            ));
        }
        Ok(format!(
            "e{k} AS (SELECT CAST({subj} AS TEXT) AS subject, {sa}.ts AS ts FROM {} AS {sa} WHERE {})",
            shard_table(&table.name)?,
            conds.join(" AND ")
        ))
    }

    fn funnel(&mut self, within: std::time::Duration) -> Result<Sql> {
        let p = self.plan.plan();
        let (lo, hi) = self.days(p.days.first, p.days.last);
        let steps = self.plan.steps().to_vec();
        let mut ctes = Vec::new();
        for (i, s) in steps.iter().enumerate() {
            ctes.push(self.step_cte(i + 1, s, &lo, &hi)?);
        }
        let span = self.bind(json!(duration_micros(within)));
        ctes.push("p1 AS (SELECT subject, ts AS t0, ts AS t FROM e1)".into());
        for k in 2..=steps.len() {
            let prev = k - 1;
            ctes.push(format!(
                "p{k} AS (SELECT subject, t0, t FROM (SELECT p{prev}.subject, p{prev}.t0, \
                 (SELECT MIN(e{k}.ts) FROM e{k} WHERE e{k}.subject = p{prev}.subject \
                 AND e{k}.ts > p{prev}.t AND e{k}.ts <= p{prev}.t0 + {span}) AS t FROM p{prev}) \
                 WHERE t IS NOT NULL)"
            ));
        }
        let counts: Vec<String> = (1..=steps.len())
            .map(|k| format!("(SELECT COUNT(DISTINCT subject) FROM p{k})"))
            .collect();
        let text = format!("WITH\n{}\nSELECT {}", ctes.join(",\n"), counts.join(", "));
        Ok(Sql {
            text,
            params: std::mem::take(&mut self.params),
            shape: Shape::Funnel(steps.iter().map(|s| s.table.clone()).collect()),
            reads: std::mem::take(&mut self.reads),
        })
    }

    fn retention(&mut self, period: Bucket, periods: u8) -> Result<Sql> {
        let p = self.plan.plan();
        let (lo, hi) = self.days(p.days.first, p.days.last);
        let steps = self.plan.steps().to_vec();
        let [cohort, returning] = steps.as_slice() else {
            return Err(Error::config(
                "retention needs a cohort and a returning step (operation=sqlite_warehouse_compile)",
            ));
        };
        let e1 = self.step_cte(1, cohort, &lo, &hi)?;
        let e2 = self.step_cte(2, returning, &lo, &hi)?;
        let n = self.bind(json!(periods));
        let from = add_periods("cb.cohort", period, "ks.k");
        let to = add_periods("cb.cohort", period, "ks.k + 1");
        let text = format!(
            "WITH RECURSIVE\n{e1},\n{e2},\n\
             cb AS (SELECT subject, {} AS cohort FROM (SELECT subject, MIN(ts) AS first_ts FROM e1 GROUP BY subject)),\n\
             ks(k) AS (SELECT 0 WHERE {n} > 0 UNION ALL SELECT k + 1 FROM ks WHERE k + 1 < {n})\n\
             SELECT cohort, -1, COUNT(*) FROM cb GROUP BY cohort\n\
             UNION ALL\n\
             SELECT cb.cohort, ks.k, COUNT(*) FROM cb CROSS JOIN ks WHERE EXISTS \
             (SELECT 1 FROM e2 WHERE e2.subject = cb.subject AND e2.ts >= {from} AND e2.ts < {to}) \
             GROUP BY cb.cohort, ks.k\n\
             ORDER BY 1, 2",
            bucket_start("first_ts", period)
        );
        Ok(Sql {
            text,
            params: std::mem::take(&mut self.params),
            shape: Shape::Retention(periods),
            reads: std::mem::take(&mut self.reads),
        })
    }
}

/// Compiles `plan` against the tables in `catalog`.
pub(super) fn compile(plan: &ValidatedPlan, catalog: &WarehouseCatalog) -> Result<Sql> {
    let mut c = Compiler {
        plan,
        catalog,
        params: Vec::new(),
        sql_alias: BTreeMap::new(),
        counts: BTreeMap::new(),
        reads: Vec::new(),
    };
    match &plan.plan().output {
        PlanOutput::Rows { .. } | PlanOutput::Aggregate { .. } => c.table_query(),
        PlanOutput::Funnel { within, .. } => c.funnel(*within),
        PlanOutput::Retention {
            period, periods, ..
        } => c.retention(*period, *periods),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use spectra_core::warehouse::plan::{RunLimits, Sample, WarehousePlan};
    use spectra_testkit::{warehouse_cases, warehouse_fixture_catalog, AllowAllTables};

    use super::*;

    fn case(name: &str) -> WarehousePlan {
        warehouse_cases()
            .into_iter()
            .find(|c| c.name == name)
            .map(|c| c.plan)
            .unwrap_or_else(|| panic!("no case {name}"))
    }

    async fn sql(plan: &WarehousePlan) -> Sql {
        let catalog = warehouse_fixture_catalog();
        let validated = plan
            .validate(&catalog, &AllowAllTables, &RunLimits::full())
            .await
            .expect("validates");
        compile(&validated, &catalog).expect("compiles")
    }

    /// Every parameter is used, numbered `?1..=?n`, and no bound text shows in the query.
    fn assert_bound(sql: &Sql) {
        let mut used = BTreeSet::new();
        let bytes = sql.text.as_bytes();
        for (i, b) in bytes.iter().enumerate() {
            if *b == b'?' {
                let digits: String = sql.text[i + 1..]
                    .chars()
                    .take_while(char::is_ascii_digit)
                    .collect();
                used.insert(digits.parse::<usize>().expect("numbered placeholder"));
            }
        }
        let want: BTreeSet<usize> = (1..=sql.params.len()).collect();
        assert_eq!(used, want, "placeholders in {}", sql.text);
        for p in &sql.params {
            if let Some(s) = p.as_str() {
                assert!(!sql.text.contains(s), "{s} shows in {}", sql.text);
            }
        }
    }

    #[tokio::test]
    async fn warehouse_compile_binds_every_value() {
        for c in warehouse_cases() {
            let sampled = c.plan.clone().with_sample(Sample {
                percent: 10,
                seed: 99,
            });
            assert_bound(&sql(&c.plan).await);
            assert_bound(&sql(&sampled).await);
        }
        let measures = sql(&case("measures by region")).await;
        assert!(measures.params.contains(&json!("paid")));
        assert!(!measures.text.contains("paid"));
    }

    #[tokio::test]
    async fn warehouse_compile_snapshot_measures() {
        let s = sql(&case("measures by region")).await;
        assert_eq!(s.text, SNAP_MEASURES);
        assert_eq!(
            s.params,
            vec![
                json!("2026-11-01"),
                json!("2026-11-03"),
                json!("paid"),
                json!(100_000)
            ]
        );
    }

    #[tokio::test]
    async fn warehouse_compile_snapshot_joins() {
        assert_eq!(sql(&case("inner join")).await.text, SNAP_INNER);
        assert_eq!(
            sql(&case("window first within 1h after")).await.text,
            SNAP_WINDOW_FIRST
        );
        let count = sql(&case("window count within 3h after")).await;
        assert_eq!(count.text, SNAP_WINDOW_COUNT);
        assert!(count.params.contains(&json!(3 * 3_600_000_000_i64)));
        assert_eq!(
            sql(&case("as-of rows (a deleted row is no match)"))
                .await
                .text,
            SNAP_AS_OF
        );
    }

    #[tokio::test]
    async fn warehouse_compile_snapshot_funnel_and_retention() {
        assert_eq!(sql(&case("funnel")).await.text, SNAP_FUNNEL);
        let retention = sql(&case("retention")).await;
        assert_eq!(retention.text, SNAP_RETENTION);
        assert_eq!(retention.shape, Shape::Retention(3));
    }

    #[tokio::test]
    async fn warehouse_compile_snapshot_sample() {
        let plan = case("count per day").with_sample(Sample {
            percent: 25,
            seed: 7,
        });
        let s = sql(&plan).await;
        assert_eq!(s.text, SNAP_SAMPLE);
        assert_eq!(&s.params[2..4], &[json!(7), json!(25)]);
    }

    const SNAP_MEASURES: &str = r#"SELECT t0."f_region", COUNT(*), (CASE WHEN COUNT(t0."f_amount_cents") = 0 THEN NULL ELSE TOTAL(t0."f_amount_cents") END), AVG(t0."f_amount_cents"), json_group_array(t0."f_amount_cents") FILTER (WHERE t0."f_amount_cents" IS NOT NULL), MAX(t0."f_amount_cents"), COUNT(DISTINCT t0."f_account_id")
FROM "wh_checkout_event" AS t0
WHERE t0.day BETWEEN ?1 AND ?2
  AND t0."f_status" = ?3
GROUP BY t0."f_region"
ORDER BY t0."f_region"
LIMIT ?4"#;
    const SNAP_INNER: &str = r#"SELECT t0."f_order_id", t1."f_provider"
FROM "wh_checkout_event" AS t0
JOIN "wh_payment_event" AS t1 ON t1.day BETWEEN ?1 AND ?2 AND t1."f_order_id" = t0."f_order_id"
WHERE t0.day BETWEEN ?3 AND ?4
ORDER BY t0."f_order_id", t1."f_provider", t0.day, t0.seq, t1.ts, t1.day, t1.seq
LIMIT ?5"#;
    const SNAP_WINDOW_FIRST: &str = r#"SELECT t0."f_order_id", t1."f_provider"
FROM "wh_checkout_event" AS t0
LEFT JOIN "wh_payment_event" AS t1 ON t1.seq = (SELECT w1.seq FROM "wh_payment_event" AS w1 WHERE w1.day BETWEEN ?1 AND ?2 AND w1."f_order_id" = t0."f_order_id" AND w1.ts > t0.ts AND w1.ts <= t0.ts + ?3 ORDER BY w1.ts ASC, w1.day ASC, w1.seq ASC LIMIT 1)
WHERE t0.day BETWEEN ?4 AND ?5
ORDER BY t0."f_order_id", t1."f_provider", t0.day, t0.seq
LIMIT ?6"#;
    const SNAP_WINDOW_COUNT: &str = r#"SELECT t0."f_order_id", (SELECT COUNT(*) FROM "wh_payment_event" AS w1 WHERE w1.day BETWEEN ?1 AND ?2 AND w1."f_order_id" = t0."f_order_id" AND w1.ts > t0.ts AND w1.ts <= t0.ts + ?3)
FROM "wh_checkout_event" AS t0
WHERE t0.day BETWEEN ?4 AND ?5
ORDER BY t0."f_order_id", t0.day, t0.seq
LIMIT ?6"#;
    const SNAP_AS_OF: &str = r#"SELECT t0."f_order_id", t1."f_plan"
FROM "wh_checkout_event" AS t0
LEFT JOIN "wh_accounts_export" AS t1 ON t1.seq = (SELECT w1.seq FROM "wh_accounts_export" AS w1 WHERE w1.day <= ?1 AND w1."f_account_id" = t0."f_account_id" AND w1.ts <= t0.ts ORDER BY w1.ts DESC, w1.day DESC, w1.seq DESC LIMIT 1) AND t1.deleted = 0
WHERE t0.day BETWEEN ?2 AND ?3
ORDER BY t0."f_order_id", t0.day, t0.seq
LIMIT ?4"#;
    const SNAP_FUNNEL: &str = r#"WITH
e1 AS (SELECT CAST(s1."f_account_id" AS TEXT) AS subject, s1.ts AS ts FROM "wh_signup_event" AS s1 WHERE s1.day BETWEEN ?1 AND ?2 AND s1."f_account_id" IS NOT NULL),
e2 AS (SELECT CAST(s2."f_account_id" AS TEXT) AS subject, s2.ts AS ts FROM "wh_checkout_event" AS s2 WHERE s2.day BETWEEN ?1 AND ?2 AND s2."f_account_id" IS NOT NULL),
e3 AS (SELECT CAST(s3."f_account_id" AS TEXT) AS subject, s3.ts AS ts FROM "wh_checkout_event" AS s3 WHERE s3.day BETWEEN ?1 AND ?2 AND s3."f_account_id" IS NOT NULL AND s3."f_status" = ?3),
p1 AS (SELECT subject, ts AS t0, ts AS t FROM e1),
p2 AS (SELECT subject, t0, t FROM (SELECT p1.subject, p1.t0, (SELECT MIN(e2.ts) FROM e2 WHERE e2.subject = p1.subject AND e2.ts > p1.t AND e2.ts <= p1.t0 + ?4) AS t FROM p1) WHERE t IS NOT NULL),
p3 AS (SELECT subject, t0, t FROM (SELECT p2.subject, p2.t0, (SELECT MIN(e3.ts) FROM e3 WHERE e3.subject = p2.subject AND e3.ts > p2.t AND e3.ts <= p2.t0 + ?4) AS t FROM p2) WHERE t IS NOT NULL)
SELECT (SELECT COUNT(DISTINCT subject) FROM p1), (SELECT COUNT(DISTINCT subject) FROM p2), (SELECT COUNT(DISTINCT subject) FROM p3)"#;
    const SNAP_RETENTION: &str = r#"WITH RECURSIVE
e1 AS (SELECT CAST(s1."f_account_id" AS TEXT) AS subject, s1.ts AS ts FROM "wh_signup_event" AS s1 WHERE s1.day BETWEEN ?1 AND ?2 AND s1."f_account_id" IS NOT NULL),
e2 AS (SELECT CAST(s2."f_account_id" AS TEXT) AS subject, s2.ts AS ts FROM "wh_checkout_event" AS s2 WHERE s2.day BETWEEN ?1 AND ?2 AND s2."f_account_id" IS NOT NULL),
cb AS (SELECT subject, (first_ts - (((first_ts % 86400000000) + 86400000000) % 86400000000)) AS cohort FROM (SELECT subject, MIN(ts) AS first_ts FROM e1 GROUP BY subject)),
ks(k) AS (SELECT 0 WHERE ?3 > 0 UNION ALL SELECT k + 1 FROM ks WHERE k + 1 < ?3)
SELECT cohort, -1, COUNT(*) FROM cb GROUP BY cohort
UNION ALL
SELECT cb.cohort, ks.k, COUNT(*) FROM cb CROSS JOIN ks WHERE EXISTS (SELECT 1 FROM e2 WHERE e2.subject = cb.subject AND e2.ts >= (cb.cohort + (ks.k) * 86400000000) AND e2.ts < (cb.cohort + (ks.k + 1) * 86400000000)) GROUP BY cb.cohort, ks.k
ORDER BY 1, 2"#;
    const SNAP_SAMPLE: &str = r#"SELECT (t0.ts - (((t0.ts % 86400000000) + 86400000000) % 86400000000)), COUNT(*)
FROM "wh_checkout_event" AS t0
WHERE t0.day BETWEEN ?1 AND ?2
  AND spectra_sample(t0._sample, ?3) < ?4
GROUP BY (t0.ts - (((t0.ts % 86400000000) + 86400000000) % 86400000000))
ORDER BY (t0.ts - (((t0.ts % 86400000000) + 86400000000) % 86400000000))
LIMIT ?5"#;
}
