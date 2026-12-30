//! Query DTO serialization and mapping tests.

use chrono::Utc;
use spectra_core::{
    event_query_to_filter, metrics_query_to_range, EventQuery, GridFilterModel,
    GridPaginationModel, GridSortDirection, GridSortItem, MetricsQuery,
};

#[test]
fn event_query_maps_to_filter() {
    let now = Utc::now();
    let q = EventQuery {
        table: "platform_smoke_event".into(),
        start: now - chrono::Duration::hours(1),
        end: now,
        partition: None,
        pagination: GridPaginationModel {
            page: 1,
            page_size: 25,
        },
        sort: vec![GridSortItem {
            field: "ts".into(),
            sort: GridSortDirection::Desc,
        }],
        filter: GridFilterModel::default(),
    };
    let f = event_query_to_filter(&q);
    assert_eq!(f.table, "platform_smoke_event");
    assert_eq!(f.limit, Some(25));
    assert_eq!(f.offset, Some(25));
    assert!(f.sort_desc);
}

#[test]
fn metrics_query_maps_to_range() {
    let now = Utc::now();
    let q = MetricsQuery {
        metric: "request_count".into(),
        start: now - chrono::Duration::hours(1),
        end: now,
        step_secs: Some(60),
        label_matchers: vec![],
        aggregation: None,
    };
    let r = metrics_query_to_range(&q);
    assert_eq!(r.metric_name, "request_count");
}

#[allow(clippy::expect_used)]
fn point(secs: i64, value: f64) -> spectra_core::MetricPoint {
    spectra_core::MetricPoint {
        ts: chrono::DateTime::from_timestamp(secs, 0).expect("valid timestamp"),
        value,
        labels: serde_json::json!({}),
    }
}

#[test]
fn aggregation_reduces_each_step_bucket() {
    use spectra_core::{aggregate_metric_points, MetricAggregation as A};
    let pts = || vec![point(1, 2.0), point(5, 6.0), point(9, 4.0), point(12, 10.0)];
    let run = |a| {
        aggregate_metric_points(pts(), Some(10), Some(a))
            .iter()
            .map(|p| (p.ts.timestamp(), p.value))
            .collect::<Vec<_>>()
    };
    assert_eq!(run(A::Avg), vec![(0, 4.0), (10, 10.0)]);
    assert_eq!(run(A::Sum), vec![(0, 12.0), (10, 10.0)]);
    assert_eq!(run(A::Max), vec![(0, 6.0), (10, 10.0)]);
    assert_eq!(run(A::Min), vec![(0, 2.0), (10, 10.0)]);
    assert_eq!(run(A::Last), vec![(0, 4.0), (10, 10.0)]);
}

#[test]
fn aggregation_passes_through_without_step_or_choice() {
    use spectra_core::{aggregate_metric_points, MetricAggregation as A};
    let pts = vec![point(1, 2.0), point(2, 3.0)];
    assert_eq!(
        aggregate_metric_points(pts.clone(), None, Some(A::Sum)).len(),
        2
    );
    assert_eq!(
        aggregate_metric_points(pts.clone(), Some(10), None).len(),
        2
    );
    assert_eq!(aggregate_metric_points(pts, Some(0), Some(A::Sum)).len(), 2);
    assert!(aggregate_metric_points(vec![], Some(10), Some(A::Sum)).is_empty());
}

#[test]
fn aggregation_keys_parse() {
    use spectra_core::MetricAggregation as A;
    assert_eq!(A::from_key("avg"), Some(A::Avg));
    assert_eq!(A::from_key("last"), Some(A::Last));
    assert_eq!(A::from_key("count"), None);
}
