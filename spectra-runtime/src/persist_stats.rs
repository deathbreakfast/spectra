//! Keeps each table's [`TableStats`](spectra_core::TableStats) row current from the write path.
//!
//! After every batch the persist queue writes, it bumps each table's (or metric's) stats with
//! one delta: a row count and a newest/oldest timestamp, with no read. On first boot each
//! registered table and metric is seeded from one count of its store, so `first_row` and
//! `newest_row` survive a restart of the in-memory stats store. Stats failures are logged and
//! never fail a write.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use spectra_core::{
    EventWriteRow, LoggingKind, MetricWriteRow, SchemaRegistry, SpectraRouter, StatsDelta,
};

async fn record(router: &SpectraRouter, deltas: HashMap<String, StatsDelta>) {
    if deltas.is_empty() {
        return;
    }
    let deltas: Vec<StatsDelta> = deltas.into_values().collect();
    if let Err(e) = router.table_stats().record_batch(&deltas, Utc::now()).await {
        tracing::warn!(error = %e, "spectra table stats update failed");
    }
}

/// Bumps stats for a written batch of metric points.
pub(crate) async fn record_metric_rows(router: &SpectraRouter, rows: &[MetricWriteRow]) {
    let mut deltas = HashMap::new();
    for row in rows {
        StatsDelta::fold(&mut deltas, &row.name, row.ts);
    }
    record(router, deltas).await;
}

/// Bumps stats for a written batch of event rows.
pub(crate) async fn record_event_rows(router: &SpectraRouter, rows: &[EventWriteRow]) {
    let mut deltas = HashMap::new();
    for row in rows {
        StatsDelta::fold(&mut deltas, &row.table, row.ts);
    }
    record(router, deltas).await;
}

/// Bumps stats for one written row or point.
pub(crate) async fn record_one(router: &SpectraRouter, name: &str, ts: DateTime<Utc>) {
    let mut deltas = HashMap::new();
    StatsDelta::fold(&mut deltas, name, ts);
    record(router, deltas).await;
}

/// Seeds the stats row of every schema in `registry` that has none, from one count of its
/// store. Returns how many rows it seeded.
pub(crate) async fn backfill_table_stats(
    router: &SpectraRouter,
    registry: &SchemaRegistry,
) -> usize {
    let stats = router.table_stats();
    let mut seeded = 0;
    for name in registry.list_schemas() {
        let Some(meta) = registry.get_schema(name) else {
            continue;
        };
        let counted = match meta.logging_kind {
            LoggingKind::Event => router.event_stats(name).await,
            LoggingKind::Metric => router.metric_stats(name).await,
        };
        let result = match counted {
            Ok(counted) => stats.seed(name, &counted, Utc::now()).await,
            Err(e) => Err(e),
        };
        match result {
            Ok(true) => seeded += 1,
            Ok(false) => {}
            Err(e) => {
                tracing::warn!(table = name, error = %e, "spectra table stats backfill failed")
            }
        }
    }
    seeded
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::Duration;
    use serde_json::json;
    use spectra_backend_mem::{MemEventsBackend, MemMetricsBackend};
    use spectra_core::{EventStorageBackend, SchemaMetadata};

    use super::*;

    fn router_with(events: Arc<MemEventsBackend>) -> SpectraRouter {
        SpectraRouter::with_defaults(Arc::new(MemMetricsBackend::new()), events)
    }

    #[tokio::test]
    async fn stats_event_batch_moves_newest_row_and_rows_24h() {
        let router = router_with(Arc::new(MemEventsBackend::new()));
        let now = Utc::now();
        let row = |ts| EventWriteRow {
            table: "checkout_event".into(),
            fields: json!({}),
            ts,
            correlation_id: None,
        };
        record_event_rows(&router, &[row(now - Duration::minutes(3)), row(now)]).await;
        let st = router
            .table_stats()
            .get("checkout_event", Utc::now())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(st.rows_24h, 2);
        assert_eq!(st.newest_row, Some(now));
        assert_eq!(st.first_row, Some(now - Duration::minutes(3)));
        record_one(&router, "checkout_event", now + Duration::seconds(1)).await;
        let st = router
            .table_stats()
            .get("checkout_event", Utc::now())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (st.rows_24h, st.newest_row),
            (3, Some(now + Duration::seconds(1)))
        );
    }

    #[tokio::test]
    async fn stats_metric_never_written_has_no_first_row() {
        let router = router_with(Arc::new(MemEventsBackend::new()));
        let mut registry = SchemaRegistry::new();
        registry.register(Box::leak(Box::new(SchemaMetadata {
            table_or_metric: "never_written_total".into(),
            logging_kind: LoggingKind::Metric,
            ..SchemaMetadata::default()
        })));
        assert_eq!(backfill_table_stats(&router, &registry).await, 0);
        let st = router
            .table_stats()
            .get("never_written_total", Utc::now())
            .await
            .unwrap();
        assert!(st.and_then(|s| s.first_row).is_none());
        let point = MetricWriteRow {
            name: "written_total".into(),
            kind: "counter",
            value: json!(1),
            labels: json!({}),
            ts: Utc::now(),
            correlation_id: None,
        };
        record_metric_rows(&router, &[point]).await;
        let all = router.table_stats().list(Utc::now()).await.unwrap();
        assert_eq!(
            all.len(),
            1,
            "the catalog read is one call over every table"
        );
        assert_eq!(all[0].table, "written_total");
    }

    #[tokio::test]
    async fn stats_backfill_seeds_once_from_one_count() {
        let events = Arc::new(MemEventsBackend::new());
        let old = Utc::now() - Duration::days(2);
        events
            .append_row("backfilled_event", &json!({}), old, None)
            .await
            .unwrap();
        let router = router_with(events);
        let mut registry = SchemaRegistry::new();
        registry.register(Box::leak(Box::new(SchemaMetadata {
            table_or_metric: "backfilled_event".into(),
            logging_kind: LoggingKind::Event,
            ..SchemaMetadata::default()
        })));
        assert_eq!(backfill_table_stats(&router, &registry).await, 1);
        assert_eq!(backfill_table_stats(&router, &registry).await, 0);
        let st = router
            .table_stats()
            .get("backfilled_event", Utc::now())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(st.first_row, Some(old));
        assert_eq!(st.rows_24h, 0);
    }

    #[tokio::test]
    async fn stats_feed_aggregate_freshness_and_coverage() {
        use spectra_core::{
            EventExploreView, EventMeasure, EventsAggregateFilter, Freshness, GridFilterModel,
        };
        let router = router_with(Arc::new(MemEventsBackend::new()));
        let now = Utc::now();
        record_one(&router, "fresh_event", now).await;
        let res = router
            .query_event_aggregate(EventsAggregateFilter {
                table: "fresh_event".into(),
                start: now - Duration::hours(1),
                end: now,
                partition: None,
                filter: GridFilterModel::default(),
                measure: EventMeasure::Count,
                measure_field: None,
                time_bucket_secs: None,
                group_by_field: None,
                row_fields: vec![],
                pivot_field: None,
                view: EventExploreView::TimeSeries,
            })
            .await
            .unwrap();
        assert!(matches!(
            res.freshness,
            Some(Freshness::Ingested { newest_row: Some(t), .. }) if t == now
        ));
        let coverage = res.coverage.expect("coverage");
        assert!(
            coverage.gaps.is_empty(),
            "no declared retention covers the window"
        );
        assert!(matches!(
            router.metric_freshness("m"),
            Freshness::Live { .. }
        ));
    }
}
