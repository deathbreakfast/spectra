//! Shared [`WarehouseBackend`] contract: fixed fixtures, plans and the exact results every
//! warehouse backend must return.
//!
//! The in-memory backend defines the answers; the SQLite and ClickHouse warehouses run the same
//! cases and must match them row for row (numbers compare by value, so `3500` and `3500.0` are
//! equal).
//!
//! ```no_run
//! # async fn demo() -> anyhow::Result<()> {
//! let wh = spectra::MemWarehouse::new();
//! spectra_testkit::run_warehouse_contract(&wh).await?;
//! # Ok(())
//! # }
//! ```

use std::time::Duration;

use anyhow::{bail, ensure, Context};
use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use serde_json::{json, Value};
use spectra::spectra_core::warehouse::plan::{
    Bucket, ColumnRef, DayRange, DeniedTable, Direction, FunnelStep, JoinKind, JoinStep, LimitKind,
    Measure, PlanAuthorizer, PlanFilter, PlanOutput, RelationRef, RunError, RunLimits, Sample,
    SortKey, TableAccess, TableRef, WarehousePlan, WindowPick,
};
use spectra::spectra_core::warehouse::relation::{
    CatalogTable, KeyKind, Relation, RelationKind, ValueType, WarehouseCatalog,
};
use spectra::spectra_core::warehouse::{
    StagedBucket, WarehouseBackend, WarehouseResult, WarehouseRow,
};
use spectra::spectra_core::{CoverageGap, PII_MASK};

/// Grants every table. For contract tests only; hosts check real grants.
pub struct AllowAllTables;

#[async_trait]
impl PlanAuthorizer for AllowAllTables {
    async fn check(&self, _: &[TableAccess]) -> Vec<DeniedTable> {
        Vec::new()
    }
}

/// Fixture day `n` of November 2026.
#[must_use]
pub fn fixture_day(n: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 11, n).unwrap_or(NaiveDate::MIN)
}

fn at(month: u32, day: u32, h: u32, m: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, month, day, h, m, 0)
        .single()
        .unwrap_or_default()
}

/// The catalog the fixtures follow: signups, checkouts, payments and an accounts export.
#[must_use]
pub fn warehouse_fixture_catalog() -> WarehouseCatalog {
    use KeyKind::{Code, Id, Pseudonymous};
    use ValueType::{Int, String as Str};
    WarehouseCatalog::new(true)
        .with_table(
            CatalogTable::events("signup_event")
                .in_warehouse()
                .key("account_id", Str, Pseudonymous)
                .subject("account_id", "account"),
        )
        .with_table(
            CatalogTable::events("checkout_event")
                .in_warehouse()
                .key("account_id", Str, Pseudonymous)
                .key("order_id", Str, Id)
                .key("region", Str, Code)
                .field("status", Str)
                .field("amount_cents", Int)
                .pii_field("customer_email", Str)
                .subject("account_id", "account")
                .relation(Relation::new(
                    "payment",
                    "checkout_event.order_id",
                    "payment_event.order_id",
                    RelationKind::Window,
                ))
                .relation(Relation::new(
                    "account",
                    "checkout_event.account_id",
                    "accounts_export.account_id",
                    RelationKind::AsOf,
                )),
        )
        .with_table(
            CatalogTable::events("payment_event")
                .in_warehouse()
                .key("order_id", Str, Id)
                .field("provider", Str)
                .relation(Relation::new(
                    "checkout",
                    "payment_event.order_id",
                    "checkout_event.order_id",
                    RelationKind::Window,
                )),
        )
        .with_table(
            CatalogTable::export("accounts_export")
                .key("account_id", Str, Pseudonymous)
                .field("plan", Str),
        )
}

async fn seal(
    wh: &dyn WarehouseBackend,
    table: &str,
    rows: Vec<(DateTime<Utc>, Value)>,
) -> anyhow::Result<()> {
    let mut days: Vec<NaiveDate> = rows.iter().map(|(ts, _)| ts.date_naive()).collect();
    days.sort();
    days.dedup();
    for day in days {
        let staged: Vec<WarehouseRow> = rows
            .iter()
            .filter(|(ts, _)| ts.date_naive() == day)
            .map(|(ts, f)| WarehouseRow::new(*ts, f.clone()))
            .collect();
        wh.stage_rows(table, day, &staged).await?;
        wh.swap_shard(table, day).await?;
    }
    Ok(())
}

/// Seals the fixtures into `wh`: November 1 to 3 for the event tables, and an accounts
/// export with history from October 25 (one day staged as an hourly bucket).
pub async fn seed_warehouse_fixtures(wh: &dyn WarehouseBackend) -> anyhow::Result<()> {
    seal(
        wh,
        "signup_event",
        vec![
            (at(11, 1, 9, 0), json!({"account_id": "a1"})),
            (at(11, 1, 10, 0), json!({"account_id": "a2"})),
            (at(11, 2, 8, 0), json!({"account_id": "a3"})),
            (at(11, 2, 12, 0), json!({"account_id": "a4"})),
        ],
    )
    .await?;
    let checkout = |a: &str, o: &str, s: &str, amt: i64, r: &str| json!({"account_id": a, "order_id": o, "status": s, "amount_cents": amt, "region": r, "customer_email": format!("{a}@example.com")});
    seal(
        wh,
        "checkout_event",
        vec![
            (at(11, 1, 10, 0), checkout("a1", "o1", "paid", 1000, "us")),
            (at(11, 2, 11, 0), checkout("a1", "o2", "failed", 500, "us")),
            (at(11, 1, 12, 0), checkout("a2", "o3", "paid", 2000, "eu")),
            (at(11, 3, 9, 0), checkout("a3", "o4", "paid", 1500, "eu")),
            (at(11, 3, 13, 0), checkout("a4", "o5", "failed", 700, "us")),
        ],
    )
    .await?;
    seal(
        wh,
        "payment_event",
        vec![
            (
                at(11, 1, 10, 5),
                json!({"order_id": "o1", "provider": "stripe"}),
            ),
            (
                at(11, 1, 12, 30),
                json!({"order_id": "o3", "provider": "stripe"}),
            ),
            (
                at(11, 1, 14, 0),
                json!({"order_id": "o3", "provider": "paypal"}),
            ),
            (
                at(11, 3, 9, 10),
                json!({"order_id": "o4", "provider": "stripe"}),
            ),
        ],
    )
    .await?;
    let account = |a: &str, plan: &str| json!({"account_id": a, "plan": plan});
    seal(
        wh,
        "accounts_export",
        vec![
            (at(10, 25, 0, 0), account("a1", "free")),
            (at(10, 25, 0, 0), account("a2", "pro")),
            (at(10, 25, 0, 0), account("a4", "team")),
            (at(11, 2, 0, 0), account("a1", "pro")),
            (
                at(11, 3, 12, 0),
                json!({"account_id": "a4", "plan": "team", "deleted": true}),
            ),
        ],
    )
    .await?;
    // A day with no rows is still sealed, as an empty shard.
    for (table, day) in [("payment_event", 2), ("signup_event", 3)] {
        let shard = wh.swap_shard(table, fixture_day(day)).await?;
        ensure!(shard.rows == 0, "{table} day {day} seals empty");
    }
    // November 1 of the export arrives as one hourly bucket.
    let bucket = StagedBucket {
        day: fixture_day(1),
        hour: 0,
    };
    wh.stage_bucket(
        "accounts_export",
        bucket,
        &[WarehouseRow::new(at(11, 1, 0, 0), account("a3", "free"))],
    )
    .await?;
    wh.swap_shard("accounts_export", fixture_day(1)).await?;
    Ok(())
}

/// One contract case: a plan and the exact table it must return.
pub struct WarehouseCase {
    /// Case name, for failure messages.
    pub name: &'static str,
    /// The plan to run.
    pub plan: WarehousePlan,
    /// Expected column labels.
    pub columns: Vec<&'static str>,
    /// Expected rows, in order.
    pub rows: Vec<Vec<Value>>,
}

fn base(table: &str, alias: &str, output: PlanOutput) -> WarehousePlan {
    WarehousePlan {
        base: TableRef::new(table, alias),
        days: DayRange::between(fixture_day(1), fixture_day(3)),
        joins: vec![],
        filters: vec![],
        output,
        sample: None,
        limits: RunLimits::full(),
    }
}

fn col(alias: &str, field: &str) -> ColumnRef {
    ColumnRef::new(alias, field)
}

fn sort(cols: &[(&str, &str)]) -> Vec<SortKey> {
    cols.iter()
        .map(|(a, f)| SortKey {
            column: col(a, f),
            desc: false,
        })
        .collect()
}

fn checkout_join(kind: JoinKind, columns: Vec<ColumnRef>, by: &[(&str, &str)]) -> WarehousePlan {
    let mut plan = base(
        "checkout_event",
        "c",
        PlanOutput::Rows {
            columns,
            sort: sort(by),
            limit: 100,
        },
    );
    plan.joins = vec![JoinStep {
        relation: RelationRef::new("c", "payment"),
        alias: "p".into(),
        kind,
    }];
    plan
}

fn window(hours: u64, direction: Direction, pick: WindowPick) -> JoinKind {
    JoinKind::Window {
        within: Duration::from_secs(hours * 3600),
        direction,
        pick,
    }
}

fn pairs(rows: &[(&str, Option<&str>)]) -> Vec<Vec<Value>> {
    rows.iter().map(|(a, b)| vec![json!(a), json!(b)]).collect()
}

fn as_of(output: PlanOutput) -> WarehousePlan {
    let mut plan = base("checkout_event", "c", output);
    plan.joins = vec![JoinStep {
        relation: RelationRef::new("c", "account"),
        alias: "a".into(),
        kind: JoinKind::AsOf,
    }];
    plan
}

/// Inner, left and window joins.
fn join_cases() -> Vec<WarehouseCase> {
    let order_provider = vec![col("c", "order_id"), col("p", "provider")];
    let by_order = [("c", "order_id"), ("p", "provider")];
    let mut before = base(
        "payment_event",
        "p",
        PlanOutput::Rows {
            columns: vec![col("p", "ts"), col("c", "order_id")],
            sort: sort(&[("p", "ts")]),
            limit: 100,
        },
    );
    before.joins = vec![JoinStep {
        relation: RelationRef::new("p", "checkout"),
        alias: "c".into(),
        kind: window(1, Direction::Before, WindowPick::First),
    }];
    vec![
        WarehouseCase {
            name: "inner join",
            plan: checkout_join(JoinKind::Inner, order_provider.clone(), &by_order),
            columns: vec!["c.order_id", "p.provider"],
            rows: pairs(&[
                ("o1", Some("stripe")),
                ("o3", Some("paypal")),
                ("o3", Some("stripe")),
                ("o4", Some("stripe")),
            ]),
        },
        WarehouseCase {
            name: "left join",
            plan: checkout_join(JoinKind::Left, order_provider.clone(), &by_order),
            columns: vec!["c.order_id", "p.provider"],
            rows: pairs(&[
                ("o1", Some("stripe")),
                ("o2", None),
                ("o3", Some("paypal")),
                ("o3", Some("stripe")),
                ("o4", Some("stripe")),
                ("o5", None),
            ]),
        },
        WarehouseCase {
            name: "window first within 1h after",
            plan: checkout_join(
                window(1, Direction::After, WindowPick::First),
                order_provider.clone(),
                &by_order,
            ),
            columns: vec!["c.order_id", "p.provider"],
            rows: pairs(&[
                ("o1", Some("stripe")),
                ("o2", None),
                ("o3", Some("stripe")),
                ("o4", Some("stripe")),
                ("o5", None),
            ]),
        },
        WarehouseCase {
            name: "window last within 3h after",
            plan: checkout_join(
                window(3, Direction::After, WindowPick::Last),
                order_provider.clone(),
                &by_order,
            ),
            columns: vec!["c.order_id", "p.provider"],
            rows: pairs(&[
                ("o1", Some("stripe")),
                ("o2", None),
                ("o3", Some("paypal")),
                ("o4", Some("stripe")),
                ("o5", None),
            ]),
        },
        WarehouseCase {
            name: "window all within 3h after",
            plan: checkout_join(
                window(3, Direction::After, WindowPick::All),
                order_provider,
                &by_order,
            ),
            columns: vec!["c.order_id", "p.provider"],
            rows: pairs(&[
                ("o1", Some("stripe")),
                ("o2", None),
                ("o3", Some("paypal")),
                ("o3", Some("stripe")),
                ("o4", Some("stripe")),
                ("o5", None),
            ]),
        },
        WarehouseCase {
            name: "window count within 3h after",
            plan: checkout_join(
                window(3, Direction::After, WindowPick::Count),
                vec![col("c", "order_id"), col("p", "count")],
                &[("c", "order_id")],
            ),
            columns: vec!["c.order_id", "p.count"],
            rows: [("o1", 1), ("o2", 0), ("o3", 2), ("o4", 1), ("o5", 0)]
                .iter()
                .map(|(o, n)| vec![json!(o), json!(n)])
                .collect(),
        },
        WarehouseCase {
            name: "window first within 1h before",
            plan: before,
            columns: vec!["p.ts", "c.order_id"],
            rows: vec![
                vec![json!("2026-11-01T10:05:00Z"), json!("o1")],
                vec![json!("2026-11-01T12:30:00Z"), json!("o3")],
                vec![json!("2026-11-01T14:00:00Z"), Value::Null],
                vec![json!("2026-11-03T09:10:00Z"), json!("o4")],
            ],
        },
    ]
}

/// As-of joins against the accounts export.
fn as_of_cases() -> Vec<WarehouseCase> {
    vec![
        WarehouseCase {
            name: "as-of rows (a deleted row is no match)",
            plan: as_of(PlanOutput::Rows {
                columns: vec![col("c", "order_id"), col("a", "plan")],
                sort: sort(&[("c", "order_id")]),
                limit: 100,
            }),
            columns: vec!["c.order_id", "a.plan"],
            rows: pairs(&[
                ("o1", Some("free")),
                ("o2", Some("pro")),
                ("o3", Some("pro")),
                ("o4", Some("free")),
                ("o5", None),
            ]),
        },
        WarehouseCase {
            name: "as-of aggregate",
            plan: as_of(PlanOutput::Aggregate {
                measures: vec![Measure::Count],
                group_by: vec![col("a", "plan")],
                bucket: None,
            }),
            columns: vec!["a.plan", "count"],
            rows: vec![
                vec![Value::Null, json!(1)],
                vec![json!("free"), json!(2)],
                vec![json!("pro"), json!(2)],
            ],
        },
    ]
}

/// Measures, buckets, funnels and retention.
fn output_cases() -> Vec<WarehouseCase> {
    let mut measures_plan = base(
        "checkout_event",
        "c",
        PlanOutput::Aggregate {
            measures: vec![
                Measure::Count,
                Measure::Sum(col("c", "amount_cents")),
                Measure::Avg(col("c", "amount_cents")),
                Measure::P50(col("c", "amount_cents")),
                Measure::Max(col("c", "amount_cents")),
                Measure::CountDistinct(col("c", "account_id")),
            ],
            group_by: vec![col("c", "region")],
            bucket: None,
        },
    );
    measures_plan.filters = vec![PlanFilter::eq("c", "status", "paid")];
    vec![
        WarehouseCase {
            name: "measures by region",
            plan: measures_plan,
            columns: vec![
                "c.region",
                "count",
                "sum(c.amount_cents)",
                "avg(c.amount_cents)",
                "p50(c.amount_cents)",
                "max(c.amount_cents)",
                "count_distinct(c.account_id)",
            ],
            rows: vec![
                vec![
                    json!("eu"),
                    json!(2),
                    json!(3500.0),
                    json!(1750.0),
                    json!(1500.0),
                    json!(2000),
                    json!(2),
                ],
                vec![
                    json!("us"),
                    json!(1),
                    json!(1000.0),
                    json!(1000.0),
                    json!(1000.0),
                    json!(1000),
                    json!(1),
                ],
            ],
        },
        WarehouseCase {
            name: "count per day",
            plan: base(
                "checkout_event",
                "c",
                PlanOutput::Aggregate {
                    measures: vec![Measure::Count],
                    group_by: vec![],
                    bucket: Some(Bucket::Day),
                },
            ),
            columns: vec!["bucket", "count"],
            rows: vec![
                vec![json!("2026-11-01T00:00:00Z"), json!(2)],
                vec![json!("2026-11-02T00:00:00Z"), json!(1)],
                vec![json!("2026-11-03T00:00:00Z"), json!(2)],
            ],
        },
        WarehouseCase {
            name: "funnel",
            plan: base(
                "signup_event",
                "s",
                PlanOutput::Funnel {
                    steps: vec![
                        FunnelStep::table("signup_event"),
                        FunnelStep::table("checkout_event"),
                        FunnelStep::table("checkout_event").where_eq("status", "failed"),
                    ],
                    within: Duration::from_secs(2 * 86_400),
                    by: col("s", "account_id"),
                },
            ),
            columns: vec!["step", "table", "subjects"],
            rows: vec![
                vec![json!(1), json!("signup_event"), json!(4)],
                vec![json!(2), json!("checkout_event"), json!(4)],
                vec![json!(3), json!("checkout_event"), json!(1)],
            ],
        },
        WarehouseCase {
            name: "retention",
            plan: base(
                "signup_event",
                "s",
                PlanOutput::Retention {
                    cohort: FunnelStep::table("signup_event"),
                    returning: FunnelStep::table("checkout_event"),
                    period: Bucket::Day,
                    periods: 3,
                    by: col("s", "account_id"),
                },
            ),
            columns: vec!["cohort", "subjects", "period_0", "period_1", "period_2"],
            rows: vec![
                vec![
                    json!("2026-11-01T00:00:00Z"),
                    json!(2),
                    json!(2),
                    json!(1),
                    json!(0),
                ],
                vec![
                    json!("2026-11-02T00:00:00Z"),
                    json!(2),
                    json!(0),
                    json!(2),
                    json!(0),
                ],
            ],
        },
    ]
}

/// Every contract case.
#[must_use]
pub fn warehouse_cases() -> Vec<WarehouseCase> {
    let mut cases = join_cases();
    cases.extend(as_of_cases());
    cases.extend(output_cases());
    cases
}

/// Validates, compiles and runs `plan` against the fixture catalog.
pub async fn run_fixture_plan(
    wh: &dyn WarehouseBackend,
    plan: &WarehousePlan,
) -> anyhow::Result<Result<WarehouseResult, RunError>> {
    let validated = plan
        .validate(
            &warehouse_fixture_catalog(),
            &AllowAllTables,
            &RunLimits::full(),
        )
        .await
        .context("fixture plan should validate")?;
    let compiled = wh.compile(&validated)?;
    Ok(wh.run(&compiled).await)
}

fn same_value(a: &Value, b: &Value) -> bool {
    match (a.as_f64(), b.as_f64()) {
        (Some(x), Some(y)) => (x - y).abs() < 1e-9,
        _ => a == b,
    }
}

fn same_rows(got: &[Vec<Value>], want: &[Vec<Value>]) -> bool {
    got.len() == want.len()
        && got
            .iter()
            .zip(want)
            .all(|(g, w)| g.len() == w.len() && g.iter().zip(w).all(|(x, y)| same_value(x, y)))
}

/// Runs every case, then coverage, limits, sampling, explain and deletion checks.
///
/// Seeds the fixtures first, so pass an empty warehouse. Deletes rows at the end.
pub async fn run_warehouse_contract(wh: &dyn WarehouseBackend) -> anyhow::Result<()> {
    seed_warehouse_fixtures(wh).await?;
    let manifest = wh.manifest("accounts_export").await?;
    ensure!(
        manifest
            .iter()
            .any(|s| s.day == fixture_day(1) && s.buckets == 1),
        "a staged bucket is counted in its shard: {manifest:?}"
    );

    for case in warehouse_cases() {
        let res = run_fixture_plan(wh, &case.plan)
            .await?
            .map_err(|e| anyhow::anyhow!("{}: {e}", case.name))?;
        ensure!(
            res.columns == case.columns,
            "{}: columns {:?}",
            case.name,
            res.columns
        );
        ensure!(
            same_rows(&res.rows, &case.rows),
            "{}: rows {:?}, want {:?}",
            case.name,
            res.rows,
            case.rows
        );
        ensure!(
            res.coverage.gaps.is_empty(),
            "{}: every day sealed",
            case.name
        );
    }

    // A day that isn't sealed shows in coverage, and the run still answers the sealed days.
    let mut unsealed = warehouse_cases().remove(0).plan;
    unsealed.days = DayRange::between(fixture_day(1), fixture_day(4));
    let res = run_fixture_plan(wh, &unsealed).await??;
    ensure!(
        res.coverage.gaps
            == vec![CoverageGap::NotSealedYet {
                days: vec![fixture_day(4)]
            }],
        "unsealed coverage: {:?}",
        res.coverage
    );
    ensure!(res.rows.len() == 4, "sealed days still answer");

    // Reading more than max_rows_scanned stops the run.
    let mut capped = warehouse_cases().remove(0).plan;
    capped.limits.max_rows_scanned = 3;
    match run_fixture_plan(wh, &capped).await? {
        Err(RunError::LimitReached {
            limit: LimitKind::RowsScanned,
            ..
        }) => {}
        other => bail!("expected LimitReached, got {other:?}"),
    }

    // The same seed reads the same rows; the result says it sampled.
    let sampled = base(
        "checkout_event",
        "c",
        PlanOutput::Rows {
            columns: vec![col("c", "order_id")],
            sort: sort(&[("c", "order_id")]),
            limit: 100,
        },
    )
    .with_sample(Sample {
        percent: 50,
        seed: 7,
    });
    let a = run_fixture_plan(wh, &sampled).await??;
    let b = run_fixture_plan(wh, &sampled).await??;
    ensure!(a.rows == b.rows, "sampling is stable for a seed");
    ensure!(
        a.rows.len() <= 5 && a.sample == sampled.sample,
        "sample reported"
    );

    check_masking(wh).await?;

    // The generated query never shows a bound value.
    let plan = warehouse_cases()
        .into_iter()
        .find(|c| c.name == "measures by region")
        .context("case")?
        .plan;
    let validated = plan
        .validate(
            &warehouse_fixture_catalog(),
            &AllowAllTables,
            &RunLimits::full(),
        )
        .await?;
    let compiled = wh.compile(&validated)?;
    ensure!(
        !compiled.explain().contains("paid"),
        "explain shows placeholders: {}",
        compiled.explain()
    );
    ensure!(
        compiled.params().contains(&json!("paid")),
        "values are bound"
    );

    // Deleting a subject removes their rows everywhere.
    let gone = wh
        .delete_subjects("checkout_event", "account_id", &["a1".to_string()])
        .await?;
    ensure!(gone == 2, "deleted {gone}");
    let count = base(
        "checkout_event",
        "c",
        PlanOutput::Aggregate {
            measures: vec![Measure::Count],
            group_by: vec![],
            bucket: None,
        },
    );
    let res = run_fixture_plan(wh, &count).await??;
    ensure!(
        res.rows.len() == 1 && same_value(&res.rows[0][0], &json!(3)),
        "count after delete: {:?}",
        res.rows
    );
    Ok(())
}

/// Personal fields never come back raw: rows and `max` show the mask, and group-by values
/// are stand-in labels in place of the emails.
async fn check_masking(wh: &dyn WarehouseBackend) -> anyhow::Result<()> {
    let email = || col("c", "customer_email");
    let rows = base(
        "checkout_event",
        "c",
        PlanOutput::Rows {
            columns: vec![col("c", "order_id"), email()],
            sort: sort(&[("c", "order_id")]),
            limit: 100,
        },
    );
    let res = run_fixture_plan(wh, &rows).await??;
    ensure!(
        res.rows.len() == 5 && res.rows.iter().all(|r| r[1] == json!(PII_MASK)),
        "personal rows masked: {:?}",
        res.rows
    );
    let grouped = base(
        "checkout_event",
        "c",
        PlanOutput::Aggregate {
            measures: vec![Measure::Count, Measure::Max(email())],
            group_by: vec![email()],
            bucket: None,
        },
    );
    let res = run_fixture_plan(wh, &grouped).await??;
    let total: f64 = res.rows.iter().filter_map(|r| r[1].as_f64()).sum();
    ensure!(
        res.rows.len() == 4 && same_value(&json!(total), &json!(5)),
        "one group per person: {:?}",
        res.rows
    );
    for r in &res.rows {
        let label = r[0].as_str().unwrap_or_default();
        ensure!(
            !label.contains('@') && !label.is_empty(),
            "stand-in label: {label}"
        );
        ensure!(
            r[2] == json!(PII_MASK),
            "max of a personal field masked: {:?}",
            r[2]
        );
    }
    Ok(())
}
