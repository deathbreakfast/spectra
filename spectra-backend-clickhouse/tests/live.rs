//! Contract tests against a running ClickHouse: the warehouse gives the mem fixtures' answers,
//! retention drops day partitions, the old text-`ts` tables migrate, and the reader can't
//! write.
//!
//! ```text
//! docker compose -f docker-compose.dev.yml up -d --wait clickhouse
//! SPECTRA_CLICKHOUSE_URL=http://127.0.0.1:8123 SPECTRA_ALLOW_INSECURE_REMOTE=1 \
//!     cargo test -p spectra-backend-clickhouse --features live --test live
//! ```
//!
//! or `scripts/with-clickhouse.sh cargo test …`, which starts the server itself. Every test
//! works in its own database and drops it at the end.
#![cfg(feature = "live")]

use std::sync::atomic::{AtomicU32, Ordering};

use chrono::{DateTime, Duration, TimeZone, Utc};
use serde_json::json;
use spectra_backend_clickhouse::warehouse::{
    ClickHouseCredentials, ClickHouseWarehouse, ClickHouseWarehouseConfig,
};
use spectra_backend_clickhouse::{ClickHouseEventsBackend, ClickHouseMetricsBackend};
use spectra_backend_remote_common::{http_client_for, RemoteTls, RemoteTransportSecurity};
use spectra_core::{
    EventStorageBackend, EventWriteRow, EventsQueryFilter, MetricWriteRow, MetricsQueryRange,
    MetricsStorageBackend,
};
use spectra_testkit::{run_warehouse_contract, warehouse_fixture_catalog};

fn url() -> String {
    std::env::var("SPECTRA_CLICKHOUSE_URL")
        .expect("the live tests need SPECTRA_CLICKHOUSE_URL (see scripts/with-clickhouse.sh)")
}

fn security() -> RemoteTransportSecurity {
    RemoteTransportSecurity::AllowInsecurePlaintext
}

/// A database name no other test run uses.
fn unique(prefix: &str) -> String {
    static N: AtomicU32 = AtomicU32::new(0);
    format!(
        "{prefix}_{}_{}_{}",
        std::process::id(),
        Utc::now().timestamp_millis(),
        N.fetch_add(1, Ordering::Relaxed)
    )
}

fn admin() -> clickhouse::Client {
    http_client_for(&url(), security(), &RemoteTls::default(), None).expect("admin client")
}

async fn drop_database(name: &str) {
    let _ = admin()
        .query(&format!("DROP DATABASE IF EXISTS `{name}`"))
        .execute()
        .await;
}

fn at(day: u32, hour: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, day, hour, 0, 0)
        .single()
        .expect("fixture time")
}

fn warehouse_config(database: &str) -> ClickHouseWarehouseConfig {
    let mut config = ClickHouseWarehouseConfig::new(
        url(),
        database,
        ClickHouseCredentials::new("spectra_writer", "spectra-dev-writer"),
        ClickHouseCredentials::new("spectra_reader", "spectra-dev-reader"),
    );
    config.security = security();
    config
}

#[tokio::test]
async fn warehouse_matches_the_mem_fixtures() {
    let db = unique("spectra_wh_contract");
    let wh = ClickHouseWarehouse::connect(warehouse_config(&db), warehouse_fixture_catalog())
        .await
        .expect("connect");
    let result = run_warehouse_contract(&wh).await;
    drop_database(&db).await;
    result.expect("clickhouse warehouse contract");
}

#[tokio::test]
async fn reader_user_cannot_write() {
    let db = unique("spectra_wh_reader");
    let _wh = ClickHouseWarehouse::connect(warehouse_config(&db), warehouse_fixture_catalog())
        .await
        .expect("connect");
    let reader = http_client_for(&url(), security(), &RemoteTls::default(), Some(&db))
        .expect("client")
        .with_user("spectra_reader")
        .with_password("spectra-dev-reader");
    let insert = reader
        .query("INSERT INTO wh_signup_event (day, ts) VALUES ('2026-11-01', '2026-11-01 00:00:00')")
        .execute()
        .await;
    let drop = reader.query("DROP TABLE wh_signup_event").execute().await;
    drop_database(&db).await;
    let err = insert.expect_err("reader insert refused").to_string();
    assert!(err.contains("readonly"), "{err}");
    assert!(drop.is_err(), "reader drop refused");
}

async fn partitions(db: &str, table: &str) -> Vec<String> {
    admin()
        .query(
            "SELECT DISTINCT partition FROM system.parts \
             WHERE database = ? AND table = ? AND active ORDER BY partition",
        )
        .bind(db)
        .bind(table)
        .fetch_all::<String>()
        .await
        .expect("parts")
}

#[tokio::test]
async fn event_prune_drops_whole_day_partitions() {
    let store = unique("prune_ev");
    let db = format!("spectra_{store}");
    let events = ClickHouseEventsBackend::connect_in_store(&url(), &store)
        .await
        .expect("connect");
    let mut rows = Vec::new();
    for day in 1..=5 {
        for (table, hour) in [("keep_me", 6), ("prune_me", 6), ("prune_me", 18)] {
            rows.push(EventWriteRow {
                table: table.into(),
                fields: json!({"day": day}),
                ts: at(day, hour),
                correlation_id: None,
            });
        }
    }
    events.append_rows_batch(&rows).await.expect("append");
    let before = partitions(&db, "spectra_events").await;
    // Cutoff mid-morning on day 3: days 1 and 2 go whole, day 3's 06:00 row goes by delete.
    let outcome = events
        .prune_before("prune_me", at(3, 12), 10)
        .await
        .expect("prune");
    let after = partitions(&db, "spectra_events").await;
    let left = events
        .query_rows(EventsQueryFilter {
            table: "prune_me".into(),
            ..Default::default()
        })
        .await
        .expect("rows");
    let kept = events
        .query_rows(EventsQueryFilter {
            table: "keep_me".into(),
            ..Default::default()
        })
        .await
        .expect("rows");
    drop_database(&db).await;
    assert_eq!(outcome.deleted, 5, "two whole days and one morning row");
    assert_eq!(
        before.len(),
        10,
        "one partition per table and day: {before:?}"
    );
    assert_eq!(after.len(), 8, "prune_me's days 1 and 2 dropped: {after:?}");
    assert!(after
        .iter()
        .all(|p| !p.contains("20261101") || p.contains("keep_me")));
    assert_eq!(left.len(), 5, "day 3 evening plus days 4 and 5");
    assert!(left.iter().all(|r| r.ts >= at(3, 12)));
    assert_eq!(kept.len(), 5, "other tables keep their rows");
}

#[tokio::test]
async fn metric_prune_drops_day_partitions() {
    let store = unique("prune_m");
    let db = format!("spectra_{store}");
    let metrics = ClickHouseMetricsBackend::connect_in_store(&url(), &store)
        .await
        .expect("connect");
    let rows: Vec<MetricWriteRow> = (1..=4)
        .map(|day| MetricWriteRow {
            name: "req_total".into(),
            kind: "counter".into(),
            value: json!(1),
            labels: json!({}),
            ts: at(day, 9),
            correlation_id: None,
        })
        .collect();
    metrics.record_metrics_batch(&rows).await.expect("record");
    let outcome = metrics.prune_before(at(3, 0), 10).await.expect("prune");
    let after = partitions(&db, "spectra_metrics").await;
    let points = metrics
        .query_range(MetricsQueryRange {
            metric_name: "req_total".into(),
            start: at(1, 0),
            end: at(5, 0),
            label_matchers: Vec::new(),
        })
        .await
        .expect("range");
    drop_database(&db).await;
    assert_eq!(outcome.deleted, 2);
    assert_eq!(after, vec!["20261103".to_string(), "20261104".to_string()]);
    assert_eq!(points.len(), 2);
}

#[tokio::test]
async fn text_ts_tables_migrate_to_day_partitions() {
    let store = unique("migrate");
    let db = format!("spectra_{store}");
    let admin = admin();
    admin
        .query(&format!("CREATE DATABASE `{db}`"))
        .execute()
        .await
        .expect("db");
    // The layout before day partitions: text `ts`, no PARTITION BY.
    for sql in [
        "CREATE TABLE spectra_events (table_name String, fields String, ts String, \
         correlation_id Nullable(String)) ENGINE = MergeTree() ORDER BY (table_name, ts)",
        "INSERT INTO spectra_events VALUES \
         ('req', '{\"n\":1}', '2026-11-01T10:00:00+00:00', NULL), \
         ('req', '{\"n\":2}', '2026-11-02T11:30:00.250+00:00', 'c2')",
        "CREATE TABLE spectra_metrics (name String, kind String, value Float64, labels String, \
         ts String, correlation_id Nullable(String)) ENGINE = MergeTree() ORDER BY (name, ts)",
        "INSERT INTO spectra_metrics VALUES ('hits', 'counter', 3, '{}', '2026-11-01T10:00:00+00:00', NULL)",
    ] {
        admin
            .clone()
            .with_database(db.clone())
            .query(sql)
            .execute()
            .await
            .expect(sql);
    }
    let events = ClickHouseEventsBackend::connect_in_store(&url(), &store)
        .await
        .expect("connect migrates events");
    let metrics = ClickHouseMetricsBackend::connect_in_store(&url(), &store)
        .await
        .expect("connect migrates metrics");
    let rows = events
        .query_rows(EventsQueryFilter {
            table: "req".into(),
            sort_desc: false,
            ..Default::default()
        })
        .await
        .expect("rows");
    let points = metrics
        .query_range(MetricsQueryRange {
            metric_name: "hits".into(),
            start: at(1, 0),
            end: at(2, 0),
            label_matchers: Vec::new(),
        })
        .await
        .expect("points");
    let types = admin
        .query(
            "SELECT type FROM system.columns WHERE database = ? AND name = 'ts' \
             AND table IN ('spectra_events', 'spectra_metrics')",
        )
        .bind(&db)
        .fetch_all::<String>()
        .await
        .expect("types");
    // A second connect finds nothing to do.
    let again = ClickHouseEventsBackend::connect_in_store(&url(), &store).await;
    let leftovers = admin
        .query("SELECT count() FROM system.tables WHERE database = ? AND name LIKE '%_v2'")
        .bind(&db)
        .fetch_one::<u64>()
        .await
        .expect("tables");
    drop_database(&db).await;
    assert_eq!(rows.len(), 2);
    let mut times: Vec<_> = rows.iter().map(|r| r.ts).collect();
    times.sort();
    assert_eq!(
        times,
        vec![
            at(1, 10),
            at(2, 11) + Duration::minutes(30) + Duration::milliseconds(250)
        ]
    );
    assert_eq!(points.len(), 1);
    assert!(
        types.iter().all(|t| t == "DateTime64(3, 'UTC')"),
        "{types:?}"
    );
    assert!(again.is_ok());
    assert_eq!(leftovers, 0);
}
