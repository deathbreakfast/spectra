//! Resolves event tables and metric names to storage backends for reads and writes.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use parking_lot::RwLock;

use chrono::{DateTime, Utc};

use crate::error::Result;
use crate::query::{EventAggregateResult, GridFilterModel};
use crate::stats::{InMemoryTableStats, SharedTableStats};
use crate::storage::{
    EventsAggregateFilter, EventsQueryFilter, MetricsQueryRange, NoOpEventBackend,
    NoOpMetricsBackend, SharedEventBackend, SharedMetricsBackend,
};
use crate::tier::{Coverage, Freshness, TimeRange};

static GLOBAL_ROUTER: OnceLock<Arc<SpectraRouter>> = OnceLock::new();

/// Resolves event tables and metric names to storage backends.
///
/// A runtime installs default metrics and events backends, then registers schema-specific
/// routes. Queries use a named route when present and otherwise fall back to the corresponding
/// default backend. Most applications access this through `Spectra::router()`.
///
/// # Examples
///
/// ```no_run
/// use chrono::{Duration, Utc};
/// use spectra_core::{MetricsQueryRange, SpectraRouter};
///
/// # async fn example() -> spectra_core::Result<()> {
/// let router = SpectraRouter::new();
/// let now = Utc::now();
/// let points = router.query_metrics(MetricsQueryRange {
///     metric_name: "cache_hits".into(),
///     start: now - Duration::minutes(5),
///     end: now,
///     label_matchers: vec![],
/// }).await?;
///
/// // A new router uses no-op defaults, so no rows are returned.
/// assert!(points.is_empty());
/// # Ok(())
/// # }
/// ```
pub struct SpectraRouter {
    events: RwLock<HashMap<String, SharedEventBackend>>,
    metrics: RwLock<HashMap<String, SharedMetricsBackend>>,
    default_events: SharedEventBackend,
    default_metrics: SharedMetricsBackend,
    stats: RwLock<SharedTableStats>,
}

impl Default for SpectraRouter {
    fn default() -> Self {
        Self::new()
    }
}

impl SpectraRouter {
    /// Creates a router with no-op default backends.
    pub fn new() -> Self {
        Self {
            events: RwLock::new(HashMap::new()),
            metrics: RwLock::new(HashMap::new()),
            default_events: Arc::new(NoOpEventBackend),
            default_metrics: Arc::new(NoOpMetricsBackend),
            stats: RwLock::new(Arc::new(InMemoryTableStats::new())),
        }
    }

    /// Create a router with default backends for unregistered schema names.
    pub fn with_defaults(
        default_metrics: SharedMetricsBackend,
        default_events: SharedEventBackend,
    ) -> Self {
        Self {
            events: RwLock::new(HashMap::new()),
            metrics: RwLock::new(HashMap::new()),
            default_events,
            default_metrics,
            stats: RwLock::new(Arc::new(InMemoryTableStats::new())),
        }
    }

    /// The per-table stats store the write path bumps and query results read.
    ///
    /// A new router starts with an [`InMemoryTableStats`].
    pub fn table_stats(&self) -> SharedTableStats {
        Arc::clone(&self.stats.read())
    }

    /// Replaces the per-table stats store.
    pub fn set_table_stats(&self, store: SharedTableStats) {
        *self.stats.write() = store;
    }

    /// How current an events-tier read of `table` is: the newest row in its stats.
    ///
    /// Returns `None` when the stats store can't be read, which the UI shows as "Unknown".
    pub async fn event_freshness(&self, table: &str) -> Option<Freshness> {
        let now = Utc::now();
        match self.table_stats().get(table, now).await {
            Ok(stats) => Some(Freshness::Ingested {
                newest_row: stats.and_then(|s| s.newest_row),
                as_of: now,
            }),
            Err(e) => {
                tracing::warn!(error = %e, "spectra table stats unreadable");
                None
            }
        }
    }

    /// How current a counters read is: always live, as of now.
    pub fn metric_freshness(&self, _name: &str) -> Freshness {
        Freshness::Live { as_of: Utc::now() }
    }

    /// Which part of `start..=end` an events-tier read of `table` covers.
    ///
    /// Time older than the schema's declared retention comes back as a
    /// [`crate::CoverageGap::BeforeRetention`] gap. A table with no registered schema or no
    /// declared retention covers the whole window.
    pub fn event_coverage(
        &self,
        table: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Coverage {
        let retention = crate::SchemaRegistry::global()
            .get_schema(table)
            .and_then(crate::SchemaMetadata::effective_retention_days);
        Coverage::for_events(TimeRange::new(start, end), retention, Utc::now())
    }

    /// Registers a storage backend for an event table.
    pub fn register_event_backend(&self, table: impl Into<String>, backend: SharedEventBackend) {
        self.events.write().insert(table.into(), backend);
    }

    /// Registers a storage backend for a metric family.
    pub fn register_metrics_backend(&self, name: impl Into<String>, backend: SharedMetricsBackend) {
        self.metrics.write().insert(name.into(), backend);
    }

    /// Resolves the backend for an event table, falling back to the default.
    pub fn resolve_event(&self, table: &str) -> SharedEventBackend {
        self.events
            .read()
            .get(table)
            .cloned()
            .unwrap_or_else(|| Arc::clone(&self.default_events))
    }

    /// Resolves the backend for a metric family, falling back to the default.
    pub fn resolve_metrics(&self, name: &str) -> SharedMetricsBackend {
        self.metrics
            .read()
            .get(name)
            .cloned()
            .unwrap_or_else(|| Arc::clone(&self.default_metrics))
    }

    /// Queries event rows through the resolved backend.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::Config`] when the table name, sort field, or any grid filter
    /// field fails [`crate::validate_spectra_ident`].
    pub async fn query_events(
        &self,
        filter: EventsQueryFilter,
    ) -> Result<Vec<crate::storage::EventRow>> {
        validate_events_query(&filter)?;
        let backend = self.resolve_event(&filter.table);
        backend.query_rows(filter).await
    }

    /// Queries metric points through the resolved backend.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::Config`] when `metric_name` is not a valid Spectra identifier.
    pub async fn query_metrics(
        &self,
        query: MetricsQueryRange,
    ) -> Result<Vec<crate::storage::MetricPoint>> {
        crate::validate_spectra_ident(&query.metric_name)?;
        let backend = self.resolve_metrics(&query.metric_name);
        backend.query_range(query).await
    }

    /// Returns row count and time range for an event table through the resolved backend.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::Config`] when the table name is not a valid Spectra identifier,
    /// or the backend's error when it cannot be read.
    pub async fn event_stats(&self, table: &str) -> Result<crate::storage::StorageStats> {
        crate::validate_spectra_ident(table)?;
        self.resolve_event(table).event_stats(table).await
    }

    /// Returns sample count and time range for a metric family through the resolved backend.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::Config`] when the metric name is not a valid Spectra identifier,
    /// or the backend's error when it cannot be read.
    pub async fn metric_stats(&self, name: &str) -> Result<crate::storage::StorageStats> {
        crate::validate_spectra_ident(name)?;
        self.resolve_metrics(name).metric_stats(name).await
    }

    /// Queries aggregated chart data through the resolved backend.
    ///
    /// The result carries [`Freshness::Ingested`] from the table's stats and the
    /// [`Coverage`] of the asked window ([`Self::event_coverage`]).
    ///
    /// When the table's registered schema classifies a `group_by_field`, `row_fields` entry
    /// or `pivot_field` as PII, its values come back as stand-in labels (`Email 1`,
    /// `Email 2`, …) from [`crate::mask_aggregate_labels`], salted fresh for each call. To get
    /// labels another view can reproduce with [`crate::stand_in_labels`], call
    /// [`Self::query_event_aggregate_with_salt`] instead.
    pub async fn query_event_aggregate(
        &self,
        filter: EventsAggregateFilter,
    ) -> Result<EventAggregateResult> {
        let salt = std::hash::BuildHasher::hash_one(
            &std::collections::hash_map::RandomState::new(),
            &filter.table,
        );
        self.query_event_aggregate_with_salt(filter, salt).await
    }

    /// Like [`Self::query_event_aggregate`], with stand-in labels salted by `salt`.
    ///
    /// A dashboard that draws several charts from one query passes the same salt here and to
    /// [`crate::stand_in_labels`], so a value gets the same `Customer N` label in each. Use a
    /// fresh random salt per dashboard load; reusing one forever lets the labels be linked
    /// across loads.
    pub async fn query_event_aggregate_with_salt(
        &self,
        filter: EventsAggregateFilter,
        salt: u64,
    ) -> Result<EventAggregateResult> {
        crate::validate_spectra_ident(&filter.table)?;
        if let Some(ref field) = filter.group_by_field {
            crate::validate_spectra_ident(field)?;
        }
        for item in &filter.filter.items {
            if item.field != "ts" {
                crate::validate_spectra_ident(&item.field)?;
            }
        }
        let table = filter.table.clone();
        let coverage = self.event_coverage(&table, filter.start, filter.end);
        let backend = self.resolve_event(&table);
        let data = match crate::SchemaRegistry::global().get_schema(&table) {
            None => backend.query_aggregate(filter).await?,
            Some(schema) => {
                let data = backend.query_aggregate(filter.clone()).await?;
                crate::mask_aggregate_labels(data, &filter, schema, salt)
            }
        };
        let freshness = self.event_freshness(&table).await;
        Ok(EventAggregateResult::new(data).with_tier_info(freshness, Some(coverage)))
    }

    /// Deletes up to `max_rows` rows of `table` matching `filter` through the resolved
    /// backend, oldest first. Loop while [`crate::PruneOutcome::more`] is set.
    ///
    /// Use it to delete one person's rows on request:
    ///
    /// ```rust
    /// # async fn demo(router: &spectra_core::SpectraRouter) -> spectra_core::Result<()> {
    /// use spectra_core::{GridFilterItem, GridFilterModel, GridFilterOperator};
    ///
    /// let filter = GridFilterModel {
    ///     items: vec![GridFilterItem {
    ///         field: "viewer_key".into(),
    ///         operator: GridFilterOperator::Equals,
    ///         value: "user-123".into(),
    ///     }],
    ///     ..Default::default()
    /// };
    /// while router
    ///     .delete_events("uf_apps_page_view_log", &filter, 5000)
    ///     .await?
    ///     .more
    /// {}
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::Config`] when the table or a filter field is not a valid
    /// Spectra identifier, or when `filter` has no items and no quick-filter values (that
    /// would delete the whole table; use [`crate::EventStorageBackend::prune_before`] for
    /// age-based cleanup). Otherwise returns the backend's error, including the default
    /// "not supported" error from a backend that cannot delete by filter.
    pub async fn delete_events(
        &self,
        table: &str,
        filter: &GridFilterModel,
        max_rows: u32,
    ) -> Result<crate::PruneOutcome> {
        crate::validate_spectra_ident(table)?;
        for item in &filter.items {
            if item.field != "ts" {
                crate::validate_spectra_ident(&item.field)?;
            }
        }
        if filter.items.is_empty() && filter.quick_filter_values.is_empty() {
            return Err(crate::Error::Config(format!(
                "delete_events on {table} needs a filter; an empty one would delete every row"
            )));
        }
        self.resolve_event(table)
            .delete_where(table, filter, max_rows)
            .await
    }

    /// Installs a router as the process-global instance (call once).
    pub fn set_global(router: Arc<Self>) {
        let _ = GLOBAL_ROUTER.set(router);
    }

    /// Returns the process-global router (panics if not installed).
    ///
    /// **Do not call from library code.** Prefer [`Self::try_global`], or hold an
    /// [`Arc`] from [`Self::set_global`] / `Spectra::router()`. This panicking accessor is
    /// reserved for hosts and examples after a successful install.
    ///
    /// # Panics
    ///
    /// Panics if [`Self::set_global`] was not called.
    pub fn global() -> Arc<Self> {
        // Host/example convenience after install — libraries must use `try_global`.
        #[allow(clippy::expect_used)]
        GLOBAL_ROUTER
            .get()
            .cloned()
            .expect("SpectraRouter::set_global was not called")
    }

    /// Returns the process-global router if installed (panic-free; prefer in libraries).
    pub fn try_global() -> Option<Arc<Self>> {
        GLOBAL_ROUTER.get().cloned()
    }
}

fn validate_events_query(filter: &EventsQueryFilter) -> Result<()> {
    crate::validate_spectra_ident(&filter.table)?;
    if let Some(ref field) = filter.sort_field {
        if field != "ts" {
            crate::validate_spectra_ident(field)?;
        }
    }
    for item in &filter.filter.items {
        if item.field != "ts" {
            crate::validate_spectra_ident(&item.field)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{EventStorageBackend, EventsQueryFilter};
    use async_trait::async_trait;
    use chrono::Utc;
    use serde_json::json;
    use std::sync::atomic::{AtomicU32, Ordering};

    struct CountingEventBackend {
        appends: AtomicU32,
    }

    #[async_trait]
    impl EventStorageBackend for CountingEventBackend {
        fn engine_type(&self) -> crate::storage::StorageEngineType {
            crate::storage::StorageEngineType::NoOp
        }

        async fn append_row(
            &self,
            _: &str,
            _: &serde_json::Value,
            _: chrono::DateTime<Utc>,
            _: Option<&str>,
        ) -> crate::error::Result<()> {
            self.appends.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[test]
    fn router_noop_default() {
        let router = SpectraRouter::new();
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        let rows = rt
            .block_on(router.query_events(EventsQueryFilter {
                table: "missing".into(),
                ..Default::default()
            }))
            .expect("query");
        assert!(rows.is_empty());
    }

    #[test]
    fn router_stats_default_empty_and_validated() {
        let router = SpectraRouter::new();
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        let stats = rt.block_on(router.event_stats("missing")).expect("stats");
        assert_eq!(stats, crate::storage::StorageStats::default());
        let stats = rt.block_on(router.metric_stats("missing")).expect("stats");
        assert_eq!(stats.rows, 0);
        assert!(rt.block_on(router.event_stats("bad name;")).is_err());
        assert!(rt.block_on(router.metric_stats("bad name;")).is_err());
    }

    #[test]
    fn router_resolve_event_backend() {
        let router = SpectraRouter::new();
        let counting = Arc::new(CountingEventBackend {
            appends: AtomicU32::new(0),
        });
        let backend: SharedEventBackend = Arc::clone(&counting) as SharedEventBackend;
        router.register_event_backend("t1", backend);
        let resolved = router.resolve_event("t1");
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        rt.block_on(async {
            resolved
                .append_row("t1", &json!({}), Utc::now(), None)
                .await
                .expect("append");
        });
        assert_eq!(counting.appends.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn query_events_rejects_bad_filter_field() {
        use crate::error::Error;
        use crate::{GridFilterItem, GridFilterModel, GridFilterOperator};

        let router = SpectraRouter::new();
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        let err = rt
            .block_on(router.query_events(EventsQueryFilter {
                table: "req_log".into(),
                filter: GridFilterModel {
                    items: vec![GridFilterItem {
                        field: "msg; DROP".into(),
                        operator: GridFilterOperator::Equals,
                        value: json!("x"),
                    }],
                    ..Default::default()
                },
                ..Default::default()
            }))
            .expect_err("invalid filter field");
        assert!(matches!(err, Error::Config(_)));
    }

    fn viewer_filter(field: &str) -> crate::GridFilterModel {
        crate::GridFilterModel {
            items: vec![crate::GridFilterItem {
                field: field.into(),
                operator: crate::GridFilterOperator::Equals,
                value: json!("user-a"),
            }],
            ..Default::default()
        }
    }

    #[test]
    fn delete_events_refuses_an_empty_filter_sad() {
        let router = SpectraRouter::new();
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        let err = rt
            .block_on(router.delete_events("req_log", &crate::GridFilterModel::default(), 10))
            .expect_err("empty filter must not delete the table");
        assert!(err.to_string().contains("needs a filter"), "{err}");
    }

    #[test]
    fn delete_events_rejects_bad_table_and_field_sad() {
        let router = SpectraRouter::new();
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        assert!(rt
            .block_on(router.delete_events("bad name;", &viewer_filter("viewer_key"), 10))
            .is_err());
        assert!(rt
            .block_on(router.delete_events("req_log", &viewer_filter("msg; DROP"), 10))
            .is_err());
    }

    #[test]
    fn delete_events_reports_a_backend_that_cannot_delete_sad() {
        let router = SpectraRouter::new();
        router.register_event_backend(
            "req_log",
            Arc::new(CountingEventBackend {
                appends: AtomicU32::new(0),
            }),
        );
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        let err = rt
            .block_on(router.delete_events("req_log", &viewer_filter("viewer_key"), 10))
            .expect_err("default delete_where must not pretend to delete");
        assert!(err.to_string().contains("not supported"), "{err}");
    }

    #[test]
    fn delete_events_on_the_noop_default_deletes_nothing_happy_path() {
        let router = SpectraRouter::new();
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        let outcome = rt
            .block_on(router.delete_events("req_log", &viewer_filter("viewer_key"), 10))
            .expect("noop delete");
        assert_eq!(outcome, crate::PruneOutcome::default());
    }
}
