//! Serde round trips and one validator test per refusal, against a hand-built catalog.

use std::time::Duration;

use async_trait::async_trait;
use chrono::NaiveDate;
use serde_json::json;

use super::*;
use crate::query::GridFilterOperator;
use crate::warehouse::relation::{
    CatalogTable, KeyKind, Relation, RelationKind, ValueType, WarehouseCatalog,
};

struct AllowAll;

#[async_trait]
impl PlanAuthorizer for AllowAll {
    async fn check(&self, _: &[TableAccess]) -> Vec<DeniedTable> {
        Vec::new()
    }
}

struct Deny(&'static [&'static str]);

#[async_trait]
impl PlanAuthorizer for Deny {
    async fn check(&self, wants: &[TableAccess]) -> Vec<DeniedTable> {
        wants
            .iter()
            .filter(|w| self.0.contains(&w.table.as_str()))
            .map(|w| DeniedTable {
                table: w.table.clone(),
                need: w.need,
            })
            .collect()
    }
}

fn catalog() -> WarehouseCatalog {
    use KeyKind::{Id, Pseudonymous};
    use ValueType::{Bool, Int, String as Str};
    WarehouseCatalog::new(true)
        .with_table(
            CatalogTable::events("checkout_event")
                .in_warehouse()
                .key("account_id", Str, Pseudonymous)
                .key("order_id", Str, Id)
                .field("status", Str)
                .field("amount_cents", Int)
                .field("paid", Bool)
                .pii_field("customer_name", Str)
                .subject("account_id", "account")
                .relation(Relation::new(
                    "account",
                    "checkout_event.account_id",
                    "accounts_export.account_id",
                    RelationKind::AsOf,
                ))
                .relation(Relation::new(
                    "payment",
                    "checkout_event.order_id",
                    "payment_event.order_id",
                    RelationKind::Window,
                ))
                .relation(Relation::new(
                    "by_status",
                    "checkout_event.status",
                    "payment_event.order_id",
                    RelationKind::Inner,
                ))
                .relation(Relation::new(
                    "to_provider",
                    "checkout_event.order_id",
                    "payment_event.provider",
                    RelationKind::Inner,
                ))
                .relation(Relation::new(
                    "page",
                    "checkout_event.order_id",
                    "page_view.order_id",
                    RelationKind::Inner,
                )),
        )
        .with_table(
            CatalogTable::events("payment_event")
                .in_warehouse()
                .key("order_id", Str, Id)
                .key("account_id", Str, Pseudonymous)
                .field("provider", Str)
                .subject("account_id", "account"),
        )
        .with_table(
            CatalogTable::export("accounts_export")
                .key("account_id", Str, Pseudonymous)
                .field("plan", Str),
        )
        .with_table(
            CatalogTable::events("signup_event")
                .in_warehouse()
                .key("account_id", Str, Pseudonymous)
                .subject("account_id", "user"),
        )
        .with_table(CatalogTable::events("page_view").key("order_id", Str, Id))
        .with_table(CatalogTable::counter("cache_hits"))
}

fn d(day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 11, day).unwrap()
}

fn rows(table: &str) -> WarehousePlan {
    WarehousePlan {
        base: TableRef::new(table, "c"),
        days: DayRange::between(d(1), d(3)),
        joins: vec![],
        filters: vec![],
        output: PlanOutput::Rows {
            columns: vec![ColumnRef::new("c", "ts")],
            sort: vec![],
            limit: 10,
        },
        sample: None,
        limits: RunLimits::preview(),
    }
}

fn as_of_plan() -> WarehousePlan {
    WarehousePlan {
        joins: vec![JoinStep {
            relation: RelationRef::new("c", "account"),
            alias: "a".into(),
            kind: JoinKind::AsOf,
        }],
        filters: vec![PlanFilter::eq("c", "status", "failed")],
        output: PlanOutput::Aggregate {
            measures: vec![
                Measure::Count,
                Measure::Sum(ColumnRef::new("c", "amount_cents")),
            ],
            group_by: vec![ColumnRef::new("a", "plan")],
            bucket: Some(Bucket::Day),
        },
        ..rows("checkout_event")
    }
}

fn funnel(steps: Vec<FunnelStep>) -> WarehousePlan {
    WarehousePlan {
        output: PlanOutput::Funnel {
            steps,
            within: Duration::from_secs(86_400),
            by: ColumnRef::new("c", "account_id"),
        },
        ..rows("checkout_event")
    }
}

fn join(kind: JoinKind, relation: &str) -> WarehousePlan {
    WarehousePlan {
        joins: vec![JoinStep {
            relation: RelationRef::new("c", relation),
            alias: "p".into(),
            kind,
        }],
        ..rows("checkout_event")
    }
}

async fn check(plan: &WarehousePlan) -> Result<ValidatedPlan, PlanError> {
    plan.validate(&catalog(), &AllowAll, &RunLimits::preview())
        .await
}

async fn refusal(plan: &WarehousePlan) -> PlanError {
    check(plan).await.expect_err("plan should be refused")
}

// ---- happy paths ----

#[tokio::test]
async fn as_of_aggregate_validates_and_resolves_keys() {
    let v = check(&as_of_plan()).await.unwrap();
    assert_eq!(v.tables(), vec!["accounts_export", "checkout_event"]);
    assert_eq!(v.joins()[0].from_field, "account_id");
    assert_eq!(v.joins()[0].to_field, "account_id");
    assert!(v.alias("a").unwrap().has_valid_from);
    assert_eq!(v.base().table, "checkout_event");
}

#[tokio::test]
async fn funnel_and_retention_resolve_steps() {
    let f = funnel(vec![
        FunnelStep::table("checkout_event"),
        FunnelStep::table("payment_event").where_eq("provider", "stripe"),
    ]);
    let v = check(&f).await.unwrap();
    assert_eq!(v.steps().len(), 2);
    assert_eq!(v.steps()[1].subject_field, "account_id");
    let r = WarehousePlan {
        output: PlanOutput::Retention {
            cohort: FunnelStep::table("checkout_event"),
            returning: FunnelStep::table("payment_event"),
            period: Bucket::Week,
            periods: 4,
            by: ColumnRef::new("c", "account_id"),
        },
        ..rows("checkout_event")
    };
    assert_eq!(check(&r).await.unwrap().steps().len(), 2);
}

#[tokio::test]
async fn window_count_exposes_only_count() {
    let mut p = join(
        JoinKind::Window {
            within: Duration::from_secs(3600),
            direction: Direction::After,
            pick: WindowPick::Count,
        },
        "payment",
    );
    p.output = PlanOutput::Rows {
        columns: vec![ColumnRef::new("p", "count")],
        sort: vec![],
        limit: 5,
    };
    check(&p).await.unwrap();
    p.output = PlanOutput::Rows {
        columns: vec![ColumnRef::new("p", "provider")],
        sort: vec![],
        limit: 5,
    };
    assert!(matches!(refusal(&p).await, PlanError::UnknownField { .. }));
}

// ---- one test per PlanError variant ----

#[tokio::test]
async fn not_in_warehouse_names_each_reason() {
    use NotInWarehouseReason::*;
    for (table, reason) in [
        ("page_view", EventsOnly),
        ("cache_hits", Counter),
        ("nope", Unknown),
    ] {
        assert_eq!(
            refusal(&rows(table)).await,
            PlanError::NotInWarehouse {
                table: table.into(),
                reason
            }
        );
    }
    let mut no_wh = catalog();
    no_wh.warehouse_enabled = false;
    let err = rows("checkout_event")
        .validate(&no_wh, &AllowAll, &RunLimits::preview())
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::NotInWarehouse {
            reason: NoWarehouse,
            ..
        }
    ));
    // A join target that's events-only is refused the same way.
    assert!(matches!(
        refusal(&join(JoinKind::Inner, "page")).await,
        PlanError::NotInWarehouse {
            reason: EventsOnly,
            ..
        }
    ));
}

#[tokio::test]
async fn unknown_relation() {
    assert_eq!(
        refusal(&join(JoinKind::Inner, "refund")).await,
        PlanError::UnknownRelation {
            from: "c".into(),
            name: "refund".into()
        }
    );
}

#[tokio::test]
async fn unknown_field() {
    let mut p = rows("checkout_event");
    p.filters = vec![PlanFilter::eq("c", "colour", "red")];
    assert_eq!(
        refusal(&p).await,
        PlanError::UnknownField {
            alias: "c".into(),
            field: "colour".into()
        }
    );
}

#[tokio::test]
async fn not_a_key_on_either_side_or_funnel_by() {
    assert_eq!(
        refusal(&join(JoinKind::Inner, "by_status")).await,
        PlanError::NotAKey {
            alias: "c".into(),
            field: "status".into()
        }
    );
    assert_eq!(
        refusal(&join(JoinKind::Inner, "to_provider")).await,
        PlanError::NotAKey {
            alias: "p".into(),
            field: "provider".into()
        }
    );
    let mut f = funnel(vec![
        FunnelStep::table("checkout_event"),
        FunnelStep::table("payment_event"),
    ]);
    if let PlanOutput::Funnel { by, .. } = &mut f.output {
        *by = ColumnRef::new("c", "status");
    }
    assert!(matches!(refusal(&f).await, PlanError::NotAKey { .. }));
}

#[tokio::test]
async fn type_mismatch_for_filters_and_measures() {
    let mut p = rows("checkout_event");
    p.filters = vec![PlanFilter {
        alias: "c".into(),
        field: "amount_cents".into(),
        op: GridFilterOperator::Contains,
        value: json!("10"),
    }];
    assert_eq!(
        refusal(&p).await,
        PlanError::TypeMismatch {
            alias: "c".into(),
            field: "amount_cents".into(),
            op: "contains".into()
        }
    );
    p.filters = vec![PlanFilter::eq("c", "paid", "yes")];
    assert!(matches!(refusal(&p).await, PlanError::TypeMismatch { .. }));
    p.filters = vec![];
    p.output = PlanOutput::Aggregate {
        measures: vec![Measure::Sum(ColumnRef::new("c", "status"))],
        group_by: vec![],
        bucket: None,
    };
    assert_eq!(
        refusal(&p).await,
        PlanError::TypeMismatch {
            alias: "c".into(),
            field: "status".into(),
            op: "sum".into()
        }
    );
}

#[tokio::test]
async fn denied_names_each_table_and_role() {
    let err = as_of_plan()
        .validate(
            &catalog(),
            &Deny(&["accounts_export"]),
            &RunLimits::preview(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        err,
        PlanError::Denied {
            tables: vec![DeniedTable {
                table: "accounts_export".into(),
                need: AccessNeed::View
            }]
        }
    );
    assert!(err.to_string().contains("Can read rows on accounts_export"));
}

#[tokio::test]
async fn over_limit_against_the_ceiling() {
    let p = rows("checkout_event").with_limits(RunLimits::full());
    assert_eq!(
        refusal(&p).await,
        PlanError::OverLimit {
            limit: LimitKind::RowsScanned,
            asked: 500_000_000,
            ceiling: 20_000_000
        }
    );
    let mut p = rows("checkout_event");
    p.output = PlanOutput::Rows {
        columns: vec![ColumnRef::new("c", "ts")],
        sort: vec![],
        limit: 5_000,
    };
    assert!(matches!(
        refusal(&p).await,
        PlanError::OverLimit {
            limit: LimitKind::ResultRows,
            ..
        }
    ));
}

#[tokio::test]
async fn unknown_alias() {
    let mut p = join(JoinKind::Inner, "payment");
    p.joins[0].relation.from_alias = "x".into();
    assert_eq!(
        refusal(&p).await,
        PlanError::UnknownAlias { alias: "x".into() }
    );
}

#[tokio::test]
async fn duplicate_alias() {
    let mut p = join(JoinKind::Inner, "payment");
    p.joins[0].alias = "c".into();
    assert_eq!(
        refusal(&p).await,
        PlanError::DuplicateAlias { alias: "c".into() }
    );
}

#[tokio::test]
async fn join_not_allowed_for_kind() {
    assert!(matches!(
        refusal(&join(JoinKind::AsOf, "payment")).await,
        PlanError::JoinNotAllowed { .. }
    ));
    let window = JoinKind::Window {
        within: Duration::from_secs(60),
        direction: Direction::Before,
        pick: WindowPick::First,
    };
    assert!(matches!(
        refusal(&join(window, "account")).await,
        PlanError::JoinNotAllowed { .. }
    ));
}

#[tokio::test]
async fn subject_mismatch_across_steps() {
    let f = funnel(vec![
        FunnelStep::table("checkout_event"),
        FunnelStep::table("signup_event"),
    ]);
    assert_eq!(
        refusal(&f).await,
        PlanError::SubjectMismatch {
            table: "signup_event".into()
        }
    );
}

#[tokio::test]
async fn invalid_shape() {
    let one_step = funnel(vec![FunnelStep::table("checkout_event")]);
    assert!(matches!(
        refusal(&one_step).await,
        PlanError::InvalidShape { .. }
    ));
    let mut reversed = rows("checkout_event");
    reversed.days = DayRange::between(d(3), d(1));
    assert!(matches!(
        refusal(&reversed).await,
        PlanError::InvalidShape { .. }
    ));
    let bad_sample = rows("checkout_event").with_sample(Sample {
        percent: 0,
        seed: 1,
    });
    assert!(matches!(
        refusal(&bad_sample).await,
        PlanError::InvalidShape { .. }
    ));
}

// ---- serde ----

fn round_trip(plan: &WarehousePlan) {
    let json = serde_json::to_string(plan).unwrap();
    let back: WarehousePlan = serde_json::from_str(&json).unwrap();
    assert_eq!(&back, plan, "{json}");
}

#[test]
fn every_output_and_join_kind_round_trips() {
    round_trip(&as_of_plan());
    round_trip(&rows("checkout_event").with_sample(Sample::auto(1_000_000, 3)));
    for pick in [
        WindowPick::First,
        WindowPick::Last,
        WindowPick::All,
        WindowPick::Count,
    ] {
        round_trip(&join(
            JoinKind::Window {
                within: Duration::from_secs(7 * 86_400),
                direction: Direction::After,
                pick,
            },
            "payment",
        ));
    }
    round_trip(&join(JoinKind::Inner, "payment"));
    round_trip(&join(JoinKind::Left, "payment"));
    round_trip(&funnel(vec![
        FunnelStep::table("checkout_event").where_eq("status", "paid"),
        FunnelStep::table("payment_event"),
    ]));
    let measures = vec![
        Measure::Count,
        Measure::CountDistinct(ColumnRef::new("c", "account_id")),
        Measure::Avg(ColumnRef::new("c", "amount_cents")),
        Measure::Min(ColumnRef::new("c", "amount_cents")),
        Measure::Max(ColumnRef::new("c", "amount_cents")),
        Measure::P50(ColumnRef::new("c", "amount_cents")),
        Measure::P90(ColumnRef::new("c", "amount_cents")),
        Measure::P99(ColumnRef::new("c", "amount_cents")),
    ];
    round_trip(&WarehousePlan {
        output: PlanOutput::Aggregate {
            measures,
            group_by: vec![],
            bucket: Some(Bucket::Month),
        },
        ..rows("checkout_event")
    });
    round_trip(&WarehousePlan {
        output: PlanOutput::Retention {
            cohort: FunnelStep::table("checkout_event"),
            returning: FunnelStep::table("payment_event"),
            period: Bucket::Day,
            periods: 7,
            by: ColumnRef::new("c", "account_id"),
        },
        ..rows("checkout_event")
    });
}

#[test]
fn durations_serialize_as_seconds() {
    let kind = JoinKind::Window {
        within: Duration::from_secs(3600),
        direction: Direction::After,
        pick: WindowPick::First,
    };
    assert_eq!(
        serde_json::to_value(kind).unwrap(),
        json!({"kind": "window", "within": 3600, "direction": "after", "pick": "first"})
    );
    assert_eq!(
        serde_json::to_value(RunLimits::preview()).unwrap()["timeout"],
        json!(10)
    );
}

#[test]
fn sample_auto_targets_a_hundred_thousand_rows() {
    assert_eq!(Sample::auto(0, 1).percent, 100);
    assert_eq!(Sample::auto(50_000, 1).percent, 100);
    assert_eq!(Sample::auto(2_000_000, 1).percent, 5);
    assert_eq!(Sample::auto(10_000_000, 1).percent, 1);
    assert_eq!(Sample::auto(1_000_000_000, 1).percent, 1);
}

#[test]
fn day_range_helpers() {
    let r = DayRange::last_days_from(d(22), 7);
    assert_eq!((r.first, r.last), (d(16), d(22)));
    assert_eq!(r.iter().count(), 7);
    assert!(r.contains(d(16)) && !r.contains(d(15)));
    assert_eq!(DayRange::last_days_from(d(22), 0).first, d(22));
}

#[test]
fn measure_labels() {
    assert_eq!(Measure::Count.label(), "count");
    assert_eq!(
        Measure::P90(ColumnRef::new("c", "amount_cents")).label(),
        "p90(c.amount_cents)"
    );
}
