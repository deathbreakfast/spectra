//! The shared warehouse contract, parity with the in-memory reference, limits and storage for
//! the SQLite warehouse.

use std::time::Duration;

use chrono::{TimeZone, Utc};
use serde_json::json;
use spectra_backend_mem::MemWarehouse;
use spectra_backend_sqlite::SqliteWarehouse;
use spectra_core::warehouse::plan::{
    ColumnRef, DayRange, FunnelStep, LimitKind, Measure, PlanOutput, RunError, Sample, SortKey,
    TableRef, WarehousePlan,
};
use spectra_core::warehouse::{WarehouseBackend, WarehouseRow};
use spectra_core::CoverageGap;
use spectra_testkit::{
    fixture_day, run_fixture_plan, run_warehouse_contract, seed_warehouse_fixtures,
    warehouse_cases, warehouse_fixture_catalog,
};
use tempfile::TempDir;

fn open(dir: &TempDir) -> SqliteWarehouse {
    SqliteWarehouse::open(
        dir.path().join("spectra_warehouse.db"),
        warehouse_fixture_catalog(),
    )
    .unwrap_or_else(|e| panic!("open sqlite warehouse: {e}"))
}

fn checkout_rows(limit: u32) -> WarehousePlan {
    WarehousePlan {
        base: TableRef::new("checkout_event", "c"),
        days: DayRange::between(fixture_day(1), fixture_day(3)),
        joins: vec![],
        filters: vec![],
        output: PlanOutput::Rows {
            columns: vec![ColumnRef::new("c", "order_id")],
            sort: vec![SortKey {
                column: ColumnRef::new("c", "order_id"),
                desc: false,
            }],
            limit,
        },
        sample: None,
        limits: spectra_core::warehouse::plan::RunLimits::full(),
    }
}

#[tokio::test]
async fn sqlite_warehouse_contract() {
    let dir = TempDir::new().expect("tempdir");
    run_warehouse_contract(&open(&dir))
        .await
        .expect("sqlite warehouse contract");
}

/// Every fixture plan gives the reference's columns, rows and scanned-row count.
#[tokio::test]
async fn sqlite_warehouse_matches_mem() {
    let dir = TempDir::new().expect("tempdir");
    let sqlite = open(&dir);
    let mem = MemWarehouse::new();
    seed_warehouse_fixtures(&sqlite).await.expect("seed sqlite");
    seed_warehouse_fixtures(&mem).await.expect("seed mem");

    let mut plans: Vec<(String, WarehousePlan)> = warehouse_cases()
        .into_iter()
        .map(|c| (c.name.to_string(), c.plan))
        .collect();
    // Funnels and retention sample by subject the same way as the reference.
    for case in warehouse_cases() {
        if matches!(
            case.plan.output,
            PlanOutput::Funnel { .. } | PlanOutput::Retention { .. }
        ) {
            plans.push((
                format!("{} sampled", case.name),
                case.plan.with_sample(Sample {
                    percent: 50,
                    seed: 3,
                }),
            ));
        }
    }

    for (name, plan) in plans {
        let want = run_fixture_plan(&mem, &plan)
            .await
            .expect(&name)
            .expect(&name);
        let got = run_fixture_plan(&sqlite, &plan)
            .await
            .expect(&name)
            .expect(&name);
        assert_eq!(got.columns, want.columns, "{name}: columns");
        assert_eq!(got.rows, want.rows, "{name}: rows");
        assert_eq!(got.rows_scanned, want.rows_scanned, "{name}: rows scanned");
        assert_eq!(got.coverage, want.coverage, "{name}: coverage");
    }
}

#[tokio::test]
async fn sqlite_warehouse_refuses_past_its_limits() {
    let dir = TempDir::new().expect("tempdir");
    let wh = open(&dir);
    seed_warehouse_fixtures(&wh).await.expect("seed");

    // A plan that has run out of time stops with the timeout limit.
    let mut late = checkout_rows(100);
    late.limits.timeout = Duration::ZERO;
    match run_fixture_plan(&wh, &late).await.expect("validates") {
        Err(RunError::LimitReached {
            limit: LimitKind::Timeout,
            ..
        }) => {}
        other => panic!("expected the timeout limit, got {other:?}"),
    }

    // The warehouse's own ceiling applies even when the plan allows more.
    let capped = open(&dir).with_max_rows_scanned(4);
    assert_eq!(capped.ceiling().max_rows_scanned, 4);
    match run_fixture_plan(&capped, &checkout_rows(100))
        .await
        .expect("validates")
    {
        Err(RunError::LimitReached {
            limit: LimitKind::RowsScanned,
            scanned: 5,
        }) => {}
        other => panic!("expected the rows-scanned limit, got {other:?}"),
    }
    assert_eq!(
        SqliteWarehouse::open(dir.path().join("other.db"), warehouse_fixture_catalog())
            .expect("open")
            .ceiling()
            .max_rows_scanned,
        20_000_000
    );

    // Results are cut to max_result_rows.
    let mut cut = checkout_rows(100);
    cut.limits.max_result_rows = 2;
    let res = run_fixture_plan(&wh, &cut)
        .await
        .expect("validates")
        .expect("runs");
    assert_eq!(res.rows, vec![vec![json!("o1")], vec![json!("o2")]]);
    let mut grouped = checkout_rows(100);
    grouped.output = PlanOutput::Aggregate {
        measures: vec![Measure::Count],
        group_by: vec![ColumnRef::new("c", "order_id")],
        bucket: None,
    };
    grouped.limits.max_result_rows = 3;
    let res = run_fixture_plan(&wh, &grouped)
        .await
        .expect("validates")
        .expect("runs");
    assert_eq!(res.rows.len(), 3);
}

#[tokio::test]
async fn sqlite_warehouse_stages_swaps_and_deletes() {
    let dir = TempDir::new().expect("tempdir");
    let wh = open(&dir);
    let day = fixture_day(1);
    let at = |h: u32| {
        Utc.with_ymd_and_hms(2026, 11, 1, h, 0, 0)
            .single()
            .expect("time")
    };
    let row = |h: u32, a: &str, o: &str| {
        WarehouseRow::new(
            at(h),
            json!({"account_id": a, "order_id": o, "status": "paid"}),
        )
    };
    let mut plan = checkout_rows(100);
    plan.days = DayRange::between(day, day);

    // Staged rows stay invisible until the swap.
    wh.stage_rows(
        "checkout_event",
        day,
        &[row(9, "a1", "o1"), row(8, "a2", "o2")],
    )
    .await
    .expect("stage");
    assert_eq!(
        wh.manifest("checkout_event").await.expect("manifest"),
        Vec::new()
    );
    let res = run_fixture_plan(&wh, &plan)
        .await
        .expect("validates")
        .expect("runs");
    assert_eq!(res.rows, Vec::<Vec<serde_json::Value>>::new());
    assert_eq!(
        res.coverage.gaps,
        vec![CoverageGap::NotSealedYet { days: vec![day] }]
    );

    let shard = wh.swap_shard("checkout_event", day).await.expect("swap");
    assert_eq!(shard.rows, 2);
    let res = run_fixture_plan(&wh, &plan)
        .await
        .expect("validates")
        .expect("runs");
    assert_eq!(res.rows, vec![vec![json!("o1")], vec![json!("o2")]]);
    assert_eq!(res.coverage.gaps, Vec::new());

    // A reseal replaces the shard with what was staged since.
    wh.stage_rows("checkout_event", day, &[row(10, "a3", "o3")])
        .await
        .expect("stage");
    assert_eq!(
        wh.swap_shard("checkout_event", day)
            .await
            .expect("swap")
            .rows,
        1
    );

    // Shards survive reopening the file.
    drop(wh);
    let wh = open(&dir);
    let manifest = wh.manifest("checkout_event").await.expect("manifest");
    assert_eq!(manifest.len(), 1);
    assert_eq!(manifest[0].rows, 1);

    // Deleting a subject removes staged and sealed rows, and the manifest count follows.
    wh.stage_rows("checkout_event", fixture_day(2), &[row(11, "a3", "o4")])
        .await
        .expect("stage");
    let gone = wh
        .delete_subjects("checkout_event", "account_id", &["a3".to_string()])
        .await
        .expect("delete");
    assert_eq!(gone, 2);
    assert_eq!(
        wh.manifest("checkout_event").await.expect("manifest")[0].rows,
        0
    );
    assert_eq!(
        wh.swap_shard("checkout_event", fixture_day(2))
            .await
            .expect("swap")
            .rows,
        0
    );

    // Dropping a shard reports whether one existed.
    assert!(wh.drop_shard("checkout_event", day).await.expect("drop"));
    assert!(!wh.drop_shard("checkout_event", day).await.expect("drop"));

    // A table outside the catalog is refused.
    assert!(wh.stage_rows("not_a_table", day, &[]).await.is_err());
}

#[tokio::test]
async fn sqlite_warehouse_funnel_with_filters() {
    let dir = TempDir::new().expect("tempdir");
    let sqlite = open(&dir);
    let mem = MemWarehouse::new();
    seed_warehouse_fixtures(&sqlite).await.expect("seed sqlite");
    seed_warehouse_fixtures(&mem).await.expect("seed mem");
    let mut plan = checkout_rows(100);
    plan.output = PlanOutput::Funnel {
        steps: vec![
            FunnelStep::table("checkout_event").where_eq("status", "paid"),
            FunnelStep::table("checkout_event").where_eq("status", "failed"),
        ],
        within: Duration::from_secs(86_400),
        by: ColumnRef::new("c", "account_id"),
    };
    let want = run_fixture_plan(&mem, &plan)
        .await
        .expect("mem")
        .expect("mem");
    let got = run_fixture_plan(&sqlite, &plan)
        .await
        .expect("sqlite")
        .expect("sqlite");
    assert_eq!(got.rows, want.rows);
}
