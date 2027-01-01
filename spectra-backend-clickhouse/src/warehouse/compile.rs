//! Compiles a [`ValidatedPlan`] into one ClickHouse query.
//!
//! Every identifier comes from the catalog (checked with `validate_spectra_ident`) and every
//! value from the plan is bound as a server-side `{pN:Type}` parameter, so the query text
//! never contains a filter value. The shape:
//!
//! - **Base scan:** the base table's shards for the plan's days, with `SAMPLE` for previews.
//! - **Joins:** one nested level per join, in plan order. Inner and left joins are hash
//!   joins on the relation keys. As-of joins use `ASOF LEFT JOIN … AND row.ts >= joined.ts`
//!   and treat a `deleted` row as no match. Window joins group the target's rows by key
//!   into a time-sorted array, keep the ones inside the window with `arrayFilter`, then take
//!   the first, the last, the count, or every match (`LEFT ARRAY JOIN`).
//! - **Filters** apply after the joins. **Outputs:** rows with `ORDER BY`, aggregates with
//!   `GROUP BY`, funnels with `windowFunnel(…, 'strict_increase')`, and retention grids from
//!   each subject's first cohort period and their returning times.
//!
//! Each result row comes back as one JSON array, so the runner reads any output shape the
//! same way. Personal fields are masked inside ClickHouse: row values and `min`/`max` become
//! `***`, and group-by values become hashes that the runner turns into stand-in labels.

use std::fmt::Write as _;

use serde_json::{json, Value};
use spectra_core::warehouse::plan::{
    Bucket, ColumnRef, Direction, JoinKind, Measure, PlanOutput, ResolvedStep, StepFilter,
    ValidatedPlan, WindowPick,
};
use spectra_core::warehouse::relation::{ValueType, WarehouseCatalog};
use spectra_core::{validate_spectra_ident, Error, GridFilterOperator, Result, PII_MASK};

use super::ddl::{field_column, shard_table};

/// RFC 3339 to the second, in UTC, as every warehouse output shows a time.
const TS_FORMAT: &str = "'%Y-%m-%dT%H:%i:%SZ'";

/// A compiled query: text with `{pN:Type}` placeholders, and the values in `N` order.
pub(super) struct CompiledSql {
    pub text: String,
    pub params: Vec<Value>,
}

struct Compiler<'a> {
    plan: &'a ValidatedPlan,
    catalog: &'a WarehouseCatalog,
    database: &'a str,
    params: Vec<Value>,
}

/// One output column: its SQL, already formatted and masked.
struct OutCol {
    expr: String,
}

/// Compiles `plan` for the tables in `database`.
pub(super) fn compile(
    plan: &ValidatedPlan,
    catalog: &WarehouseCatalog,
    database: &str,
) -> Result<CompiledSql> {
    validate_spectra_ident(database)?;
    let mut c = Compiler {
        plan,
        catalog,
        database,
        params: Vec::new(),
    };
    let text = match &plan.plan().output {
        PlanOutput::Rows { .. } | PlanOutput::Aggregate { .. } => c.joined_output()?,
        PlanOutput::Funnel { within, .. } => c.funnel(within.as_millis() as u64)?,
        PlanOutput::Retention {
            period, periods, ..
        } => c.retention(*period, *periods)?,
    };
    Ok(CompiledSql {
        text,
        params: c.params,
    })
}

fn quoted(ident: &str) -> String {
    format!("`{ident}`")
}

fn check_alias(alias: &str) -> Result<()> {
    validate_spectra_ident(alias)
        .map_err(|_| Error::config(format!("plan alias {alias:?} is not an identifier")))
}

fn format_ts(expr: &str) -> String {
    format!("formatDateTime({expr}, {TS_FORMAT}, 'UTC')")
}

fn bucket_start(expr: &str, bucket: Bucket) -> String {
    match bucket {
        Bucket::Hour => format!("toStartOfHour({expr})"),
        Bucket::Day => format!("toStartOfDay({expr})"),
        Bucket::Week => format!("toDateTime(toMonday({expr}), 'UTC')"),
        Bucket::Month => format!("toDateTime(toStartOfMonth({expr}), 'UTC')"),
    }
}

fn add_periods(expr: &str, bucket: Bucket, n: u32) -> String {
    let f = match bucket {
        Bucket::Hour => "addHours",
        Bucket::Day => "addDays",
        Bucket::Week => "addWeeks",
        Bucket::Month => "addMonths",
    };
    format!("{f}({expr}, {n})")
}

/// Wraps output columns as one JSON array per row, ordered and limited in ClickHouse.
fn json_rows(inner: &str, outputs: usize, sorts: &[(usize, bool)], limit: u64) -> String {
    let cells = (0..outputs)
        .map(|i| format!("ifNull(toJSONString(o{i}), 'null')"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut sql =
        format!("SELECT concat('[', arrayStringConcat([{cells}], ','), ']') AS row FROM ({inner})");
    if !sorts.is_empty() {
        let keys = sorts
            .iter()
            .map(|(i, desc)| {
                if *desc {
                    format!("s{i} DESC NULLS LAST")
                } else {
                    format!("s{i} ASC NULLS FIRST")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let _ = write!(sql, " ORDER BY {keys}");
    }
    let _ = write!(sql, " LIMIT {limit}");
    sql
}

impl Compiler<'_> {
    fn bind(&mut self, value: Value, ty: &str) -> String {
        let i = self.params.len();
        self.params.push(value);
        format!("{{p{i}:{ty}}}")
    }

    fn bind_day(&mut self, day: chrono::NaiveDate) -> String {
        self.bind(json!(day.to_string()), "Date")
    }

    fn table(&self, table: &str) -> Result<String> {
        Ok(format!(
            "{}.{}",
            quoted(self.database),
            quoted(&shard_table(table)?)
        ))
    }

    fn fields(&self, table: &str) -> Result<Vec<(String, ValueType)>> {
        let t = self
            .catalog
            .table(table)
            .ok_or_else(|| Error::config(format!("table {table} is not in the catalog")))?;
        Ok(t.fields
            .iter()
            .map(|f| (f.name.clone(), f.value_type))
            .collect())
    }

    /// The column an alias's field has in the joined row.
    fn column(&self, c: &ColumnRef) -> Result<String> {
        check_alias(&c.alias)?;
        let resolved = self
            .plan
            .alias(&c.alias)
            .ok_or_else(|| Error::config(format!("plan alias {:?} is not in the plan", c.alias)))?;
        Ok(match c.field.as_str() {
            "ts" | "valid_from" => format!("{}__ts", c.alias),
            "count" if resolved.count_only => format!("{}__count", c.alias),
            f => format!("{}__{}", c.alias, field_column(f)?),
        })
    }

    fn value_type(&self, c: &ColumnRef) -> Result<Option<ValueType>> {
        let resolved = self
            .plan
            .alias(&c.alias)
            .ok_or_else(|| Error::config(format!("plan alias {:?} is not in the plan", c.alias)))?;
        Ok(match c.field.as_str() {
            "ts" | "valid_from" => Some(ValueType::Timestamp),
            "count" if resolved.count_only => Some(ValueType::Int),
            f => self
                .catalog
                .table(&resolved.table)
                .and_then(|t| t.value_type(f)),
        })
    }

    /// `alias.field` in the joined row, formatted for output (times as RFC 3339).
    fn output_value(&self, c: &ColumnRef) -> Result<String> {
        let col = format!("q.{}", quoted(&self.column(c)?));
        Ok(match self.value_type(c)? {
            Some(ValueType::Timestamp) => format_ts(&col),
            _ => col,
        })
    }

    /// SQL for `column op value`, with `value` bound. A null passes only `is_empty`.
    fn predicate(
        &mut self,
        column: &str,
        ty: Option<ValueType>,
        op: GridFilterOperator,
        value: &Value,
    ) -> String {
        use GridFilterOperator as Op;
        let is_text = matches!(ty, Some(ValueType::String) | None);
        let empty = if is_text {
            format!("({column} IS NULL OR {column} = '')")
        } else {
            format!("({column} IS NULL)")
        };
        let operand = |c: &mut Self| match ty {
            Some(ValueType::Int) if value.is_i64() || value.is_u64() => {
                c.bind(value.clone(), "Int64")
            }
            Some(ValueType::Int | ValueType::Float) => c.bind(value.clone(), "Float64"),
            Some(ValueType::Bool) => c.bind(value.clone(), "Bool"),
            Some(ValueType::Timestamp) => {
                let p = c.bind(value.clone(), "String");
                format!("parseDateTime64BestEffortOrNull({p}, 3, 'UTC')")
            }
            Some(ValueType::String) | None => c.bind(value.clone(), "String"),
        };
        match op {
            Op::IsEmpty => empty,
            Op::IsNotEmpty => format!("NOT {empty}"),
            Op::Equals => format!("{column} = {}", operand(self)),
            Op::DoesNotEqual => format!("{column} != {}", operand(self)),
            Op::Contains => format!("position({column}, {}) > 0", operand(self)),
            Op::StartsWith => format!("startsWith({column}, {})", operand(self)),
            Op::EndsWith => format!("endsWith({column}, {})", operand(self)),
            Op::GreaterThan => format!("{column} > {}", operand(self)),
            Op::GreaterThanOrEqual => format!("{column} >= {}", operand(self)),
            Op::LessThan => format!("{column} < {}", operand(self)),
            Op::LessThanOrEqual => format!("{column} <= {}", operand(self)),
        }
    }

    fn sample_clause(&self) -> String {
        match self.plan.plan().sample {
            Some(s) if s.percent < 100 => {
                let room = 100 - u64::from(s.percent);
                format!(
                    " SAMPLE {}/100 OFFSET {}/100",
                    s.percent,
                    s.seed % (room + 1)
                )
            }
            _ => String::new(),
        }
    }

    /// The base table's rows for the plan's days, as `alias__…` columns.
    fn base_scan(&mut self) -> Result<String> {
        let p = self.plan.plan();
        check_alias(&p.base.alias)?;
        let alias = &p.base.alias;
        let mut cols = vec![format!("ts AS {}", quoted(&format!("{alias}__ts")))];
        for (name, _) in self.fields(&p.base.table)? {
            let col = field_column(&name)?;
            cols.push(format!(
                "{} AS {}",
                quoted(&col),
                quoted(&format!("{alias}__{col}"))
            ));
        }
        let table = self.table(&p.base.table)?;
        let sample = self.sample_clause();
        let (d0, d1) = (self.bind_day(p.days.first), self.bind_day(p.days.last));
        Ok(format!(
            "SELECT {} FROM {table}{sample} WHERE day BETWEEN {d0} AND {d1}",
            cols.join(", ")
        ))
    }

    /// The key expressions for a join, as text when the two sides' types differ.
    fn join_keys(&self, k: usize, target: &str) -> Result<(String, String)> {
        let j = &self.plan.joins()[k];
        let from = ColumnRef::new(&j.from_alias, &j.from_field);
        let left = format!("prev.{}", quoted(&self.column(&from)?));
        let right = format!("{target}.{}", quoted(&field_column(&j.to_field)?));
        let to_type = self
            .catalog
            .table(&j.table)
            .and_then(|t| t.value_type(&j.to_field));
        if self.value_type(&from)? == to_type {
            Ok((left, right))
        } else {
            Ok((format!("toString({left})"), format!("toString({right})")))
        }
    }

    fn join_level(&mut self, prev: String, k: usize) -> Result<String> {
        let j = self.plan.joins()[k].clone();
        check_alias(&j.alias)?;
        let p = self.plan.plan();
        let (first, last) = (p.days.first, p.days.last);
        let table = self.table(&j.table)?;
        let fields = self.fields(&j.table)?;
        let alias = j.alias.clone();
        let out = |col: &str| quoted(&format!("{alias}__{col}"));
        match j.kind {
            JoinKind::Inner | JoinKind::Left => {
                let (d0, d1) = (self.bind_day(first), self.bind_day(last));
                let (lk, rk) = self.join_keys(k, "t")?;
                let mut cols = vec![format!("t.ts AS {}", out("ts"))];
                for (name, _) in &fields {
                    let col = field_column(name)?;
                    cols.push(format!("t.{} AS {}", quoted(&col), out(&col)));
                }
                let kind = if j.kind == JoinKind::Inner {
                    "INNER"
                } else {
                    "LEFT"
                };
                Ok(format!(
                    "SELECT prev.*, {} FROM ({prev}) AS prev {kind} JOIN \
                     (SELECT * FROM {table} WHERE day BETWEEN {d0} AND {d1}) AS t ON {lk} = {rk}",
                    cols.join(", ")
                ))
            }
            JoinKind::AsOf => {
                // An as-of target looks back to its latest change, however old.
                let d1 = self.bind_day(last);
                let (lk, rk) = self.join_keys(k, "t")?;
                let from_ts = quoted(&format!("{}__ts", j.from_alias));
                let live = |expr: String| format!("if(t.deleted = 1, NULL, {expr})");
                let mut cols = vec![format!("{} AS {}", live("t.ts".into()), out("ts"))];
                for (name, _) in &fields {
                    let col = field_column(name)?;
                    cols.push(format!(
                        "{} AS {}",
                        live(format!("t.{}", quoted(&col))),
                        out(&col)
                    ));
                }
                Ok(format!(
                    "SELECT prev.*, {} FROM ({prev}) AS prev ASOF LEFT JOIN \
                     (SELECT * FROM {table} WHERE day <= {d1}) AS t \
                     ON {lk} = {rk} AND assumeNotNull(prev.{from_ts}) >= t.ts",
                    cols.join(", ")
                ))
            }
            JoinKind::Window {
                within,
                direction,
                pick,
            } => {
                let pad = chrono::Days::new(within.as_secs().div_ceil(86_400));
                let d0 = self.bind_day(
                    first
                        .checked_sub_days(pad)
                        .unwrap_or(chrono::NaiveDate::MIN),
                );
                let d1 =
                    self.bind_day(last.checked_add_days(pad).unwrap_or(chrono::NaiveDate::MAX));
                let secs = self.bind(json!(within.as_secs()), "UInt64");
                let (lk, rk) = self.join_keys(k, "g")?;
                let rk = rk.replacen(
                    &format!("g.{}", quoted(&field_column(&j.to_field)?)),
                    "g.k",
                    1,
                );
                let key_col = quoted(&field_column(&j.to_field)?);
                let tuple = std::iter::once("ts".to_string())
                    .chain(
                        fields
                            .iter()
                            .map(|(n, _)| field_column(n).map(|c| quoted(&c)))
                            .collect::<Result<Vec<_>>>()?,
                    )
                    .collect::<Vec<_>>()
                    .join(", ");
                let from_ts = format!("prev.{}", quoted(&format!("{}__ts", j.from_alias)));
                let within_cond = match direction {
                    Direction::After => {
                        format!("x.1 > {from_ts} AND x.1 <= {from_ts} + toIntervalSecond({secs})")
                    }
                    Direction::Before => {
                        format!("x.1 >= {from_ts} - toIntervalSecond({secs}) AND x.1 < {from_ts}")
                    }
                };
                let hits = quoted(&format!("__w{k}"));
                let matched = format!(
                    "SELECT prev.*, arrayFilter(x -> {within_cond}, g.m) AS {hits} FROM ({prev}) AS prev \
                     LEFT JOIN (SELECT {key_col} AS k, arraySort(x -> x.1, groupArray(tuple({tuple}))) AS m \
                     FROM {table} WHERE day BETWEEN {d0} AND {d1} GROUP BY k) AS g ON {lk} = {rk}"
                );
                let element = |src: &str, i: usize| {
                    format!("if(empty({hits}), NULL, tupleElement({src}, {i}))")
                };
                let project = |src: &str| -> Result<String> {
                    let mut cols = vec![format!("{} AS {}", element(src, 1), out("ts"))];
                    for (i, (name, _)) in fields.iter().enumerate() {
                        let col = field_column(name)?;
                        cols.push(format!("{} AS {}", element(src, i + 2), out(&col)));
                    }
                    Ok(cols.join(", "))
                };
                Ok(match pick {
                    WindowPick::Count => format!(
                        "SELECT * EXCEPT ({hits}), length({hits}) AS {} FROM ({matched})",
                        out("count")
                    ),
                    WindowPick::First => format!(
                        "SELECT * EXCEPT ({hits}), {} FROM ({matched})",
                        project(&format!("{hits}[1]"))?
                    ),
                    WindowPick::Last => format!(
                        "SELECT * EXCEPT ({hits}), {} FROM ({matched})",
                        project(&format!("{hits}[-1]"))?
                    ),
                    WindowPick::All => {
                        let each = quoted(&format!("__e{k}"));
                        format!(
                            "SELECT * EXCEPT ({hits}, {each}), {} FROM ({matched}) LEFT ARRAY JOIN {hits} AS {each}",
                            project(&each)?
                        )
                    }
                })
            }
        }
    }

    /// The base scan with every join applied and the plan's filters as a `WHERE` clause.
    fn joined(&mut self) -> Result<(String, String)> {
        let mut sql = self.base_scan()?;
        for k in 0..self.plan.joins().len() {
            sql = self.join_level(sql, k)?;
        }
        let filters = self.plan.plan().filters.clone();
        let mut preds = Vec::new();
        for f in &filters {
            let c = ColumnRef::new(&f.alias, &f.field);
            let col = format!("q.{}", quoted(&self.column(&c)?));
            let ty = self.value_type(&c)?;
            preds.push(self.predicate(&col, ty, f.op, &f.value));
        }
        let where_clause = if preds.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", preds.join(" AND "))
        };
        Ok((sql, where_clause))
    }

    fn joined_output(&mut self) -> Result<String> {
        let (joined, where_clause) = self.joined()?;
        let p = self.plan.plan();
        let max_rows = u64::from(p.limits.max_result_rows);
        match &p.output {
            PlanOutput::Rows {
                columns,
                sort,
                limit,
            } => {
                let mut outs = Vec::new();
                for c in columns {
                    let v = self.output_value(c)?;
                    let expr = if self.plan.is_pii(c) {
                        format!("if(isNull({v}), NULL, '{PII_MASK}')")
                    } else {
                        v
                    };
                    outs.push(OutCol { expr });
                }
                let mut sorts = Vec::new();
                for s in sort {
                    sorts.push(format!("q.{}", quoted(&self.column(&s.column)?)));
                }
                let inner = select_list(&outs, &sorts, None);
                let inner = format!("{inner} FROM ({joined}) AS q{where_clause}");
                let order: Vec<(usize, bool)> =
                    sort.iter().enumerate().map(|(i, s)| (i, s.desc)).collect();
                Ok(json_rows(
                    &inner,
                    outs.len(),
                    &order,
                    u64::from(*limit).min(max_rows),
                ))
            }
            PlanOutput::Aggregate {
                measures,
                group_by,
                bucket,
            } => {
                let mut outs = Vec::new();
                let mut keys = Vec::new();
                if let Some(b) = bucket {
                    check_alias(&p.base.alias)?;
                    let ts = format!("q.{}", quoted(&format!("{}__ts", p.base.alias)));
                    let key = bucket_start(&ts, *b);
                    outs.push(OutCol {
                        expr: format_ts(&key),
                    });
                    keys.push(key);
                }
                for c in group_by {
                    let raw = format!("q.{}", quoted(&self.column(c)?));
                    if self.plan.is_pii(c) {
                        let hashed =
                            format!("if(isNull({raw}), NULL, toString(cityHash64({raw})))");
                        outs.push(OutCol {
                            expr: hashed.clone(),
                        });
                        keys.push(hashed);
                    } else {
                        outs.push(OutCol {
                            expr: self.output_value(c)?,
                        });
                        keys.push(raw);
                    }
                }
                let mut helpers = Vec::new();
                for m in measures {
                    let expr = self.measure(m, &mut helpers)?;
                    outs.push(OutCol { expr });
                }
                let inner = select_list(&outs, &keys, Some(&helpers));
                let group = if keys.is_empty() {
                    String::new()
                } else {
                    format!(
                        " GROUP BY {}",
                        (0..keys.len())
                            .map(|i| format!("s{i}"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                };
                // With no groups, mem returns no rows rather than one row of zeros.
                let inner =
                    format!("{inner} FROM ({joined}) AS q{where_clause}{group} HAVING count() > 0");
                let order: Vec<(usize, bool)> = (0..keys.len()).map(|i| (i, false)).collect();
                Ok(json_rows(&inner, outs.len(), &order, max_rows))
            }
            _ => Err(Error::internal(
                "joined_output on a funnel or retention plan",
            )),
        }
    }

    fn measure(&self, m: &Measure, helpers: &mut Vec<String>) -> Result<String> {
        let Some(c) = m.column() else {
            return Ok("count()".into());
        };
        let raw = format!("q.{}", quoted(&self.column(c)?));
        let pii = self.plan.is_pii(c);
        let timestamp = self.value_type(c)? == Some(ValueType::Timestamp);
        let extreme = |f: &str| {
            let v = format!("{f}({raw})");
            if pii {
                format!("if(isNull({v}), NULL, '{PII_MASK}')")
            } else if timestamp {
                format_ts(&v)
            } else {
                v
            }
        };
        let mut percentile = |p: f64| {
            let a = format!("__a{}", helpers.len());
            helpers.push(format!("arraySort(groupArray(toFloat64({raw}))) AS {a}"));
            format!(
                "if(empty({a}), NULL, {a}[toUInt64(greatest(1, least(length({a}), ceil({p} * length({a})))))])"
            )
        };
        Ok(match m {
            Measure::Count => "count()".into(),
            Measure::CountDistinct(_) => format!("uniqExact({raw})"),
            Measure::Sum(_) => format!("sumOrNull(toFloat64({raw}))"),
            Measure::Avg(_) => format!("avgOrNull(toFloat64({raw}))"),
            Measure::Min(_) => extreme("min"),
            Measure::Max(_) => extreme("max"),
            Measure::P50(_) => percentile(0.5),
            Measure::P90(_) => percentile(0.9),
            Measure::P99(_) => percentile(0.99),
        })
    }

    /// One step's rows: `subject` and `ts`, with the step's filters and subject sampling.
    fn step_rows(&mut self, step: &ResolvedStep, extra: &str) -> Result<String> {
        let p = self.plan.plan();
        let table = self.table(&step.table)?;
        let (d0, d1) = (self.bind_day(p.days.first), self.bind_day(p.days.last));
        let mut preds = vec![
            format!("day BETWEEN {d0} AND {d1}"),
            "subject != ''".to_string(),
        ];
        let types = self.fields(&step.table)?;
        for StepFilter { field, op, value } in &step.filters {
            let (col, ty) = if field == "ts" || field == "valid_from" {
                ("ts".to_string(), Some(ValueType::Timestamp))
            } else {
                let ty = types.iter().find(|(n, _)| n == field).map(|(_, t)| *t);
                (quoted(&field_column(field)?), ty)
            };
            preds.push(self.predicate(&col, ty, *op, value));
        }
        if let Some(s) = p.sample.filter(|s| s.percent < 100) {
            let seed = self.bind(json!(s.seed), "UInt64");
            let pct = self.bind(json!(s.percent), "UInt8");
            preds.push(format!("(cityHash64(subject) + {seed}) % 100 < {pct}"));
        }
        Ok(format!(
            "SELECT subject, ts{extra} FROM {table} WHERE {}",
            preds.join(" AND ")
        ))
    }

    fn funnel(&mut self, within_ms: u64) -> Result<String> {
        let steps = self.plan.steps().to_vec();
        let mut parts = Vec::new();
        for (i, step) in steps.iter().enumerate() {
            parts.push(self.step_rows(step, &format!(", {} AS s", i + 1))?);
        }
        let conds = (1..=steps.len())
            .map(|i| format!("s = {i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let window = self.bind(json!(within_ms), "UInt64");
        let inner = format!(
            "SELECT level AS o0, count() AS o1, level AS s0 FROM (\
             SELECT subject, windowFunnel({window}, 'strict_increase')\
             (toUInt64(toUnixTimestamp64Milli(ts)), {conds}) AS level \
             FROM ({}) GROUP BY subject) WHERE level > 0 GROUP BY level",
            parts.join(" UNION ALL ")
        );
        Ok(json_rows(&inner, 2, &[(0, false)], steps.len() as u64))
    }

    fn retention(&mut self, period: Bucket, periods: u8) -> Result<String> {
        let steps = self.plan.steps().to_vec();
        let [cohort, returning] = steps.as_slice() else {
            return Err(Error::internal(
                "a retention plan has a cohort and a returning step",
            ));
        };
        let cohort_rows = self.step_rows(cohort, "")?;
        let returning_rows = self.step_rows(returning, "")?;
        let mut outs = vec![format_ts("cohort"), "count()".to_string()];
        for k in 0..u32::from(periods) {
            outs.push(format!(
                "countIf(arrayExists(x -> x >= {} AND x < {}, rts))",
                add_periods("cohort", period, k),
                add_periods("cohort", period, k + 1)
            ));
        }
        let select = outs
            .iter()
            .enumerate()
            .map(|(i, e)| format!("{e} AS o{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let inner = format!(
            "SELECT {select}, cohort AS s0 FROM (\
             SELECT c.cohort AS cohort, r.rts AS rts FROM \
             (SELECT subject, {} AS cohort FROM ({cohort_rows}) GROUP BY subject) AS c \
             LEFT JOIN (SELECT subject, groupArray(ts) AS rts FROM ({returning_rows}) GROUP BY subject) AS r \
             ON c.subject = r.subject) GROUP BY cohort",
            bucket_start("min(ts)", period)
        );
        let max_rows = u64::from(self.plan.plan().limits.max_result_rows);
        Ok(json_rows(&inner, outs.len(), &[(0, false)], max_rows))
    }
}

/// `SELECT o0, …, s0, …` with optional helper columns.
fn select_list(outs: &[OutCol], sorts: &[String], helpers: Option<&[String]>) -> String {
    let mut cols: Vec<String> = Vec::new();
    if let Some(h) = helpers {
        cols.extend(h.iter().cloned());
    }
    cols.extend(
        outs.iter()
            .enumerate()
            .map(|(i, o)| format!("{} AS o{i}", o.expr)),
    );
    cols.extend(
        sorts
            .iter()
            .enumerate()
            .map(|(i, s)| format!("{s} AS s{i}")),
    );
    format!("SELECT {}", cols.join(", "))
}
