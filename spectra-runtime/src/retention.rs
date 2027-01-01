//! Scheduled, bounded retention prune for Spectra stores.
//!
//! [`RetentionConfig`] says how long to keep metrics and each event table. Event tables whose
//! `spectra_schema!` declares `retention_days` (at table level or on a field's classification)
//! keep rows no longer than that: host config can shorten it but never extend it. See
//! [`RetentionPruner::with_schema_days`].
//! [`RetentionPruner::prune_once`] deletes rows older than that in capped batches, and
//! [`RetentionPruner::spawn`] repeats it on an interval. Hosts that already have a scheduler
//! can skip `spawn` and call `prune_once` from a job.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use spectra_core::{
    LoggingKind, PruneOutcome, SchemaRegistry, SharedMetricsBackend, SpectraRouter,
};
use tokio::task::JoinHandle;

/// What to keep and how hard each prune run may work.
///
/// For an event table whose schema declares retention
/// ([`spectra_core::SchemaMetadata::effective_retention_days`]), that value is a ceiling: a
/// shorter `table_days` entry applies, a longer one is ignored with a warning, and
/// `default_event_days` doesn't apply. Other tables use `table_days`, then
/// `default_event_days`. With none of those and no `metrics_days`, nothing is pruned.
///
/// Schema retention only runs once the host enables pruning, through
/// [`crate::SpectraBuilder::retention`] or its own [`RetentionPruner`] job.
///
/// [`Self::from_schemas`] builds a config from what the schemas declare; `cap_days` then lets
/// a host keep less than that everywhere, never more.
///
/// TensorBase stores are never pruned: its `BaseStorage` engine has no `ALTER TABLE … DELETE`
/// mutation, so its backends keep the storage trait's no-op `prune_before`.
#[derive(Debug, Clone)]
pub struct RetentionConfig {
    /// Time between scheduled runs (default 1 hour).
    pub interval: Duration,
    /// Rows deleted per backend call (default 5000).
    pub batch_rows: u32,
    /// Backend calls per target in one run (default 20), so one run is bounded even when a
    /// store is far behind. Leftover rows go in the next run.
    pub max_batches: u32,
    /// Days of metrics to keep, store-wide. `None` keeps all metrics.
    pub metrics_days: Option<u32>,
    /// Days to keep for every registered event table without a `table_days` entry.
    pub default_event_days: Option<u32>,
    /// Days to keep per event table, overriding `default_event_days`. For a table whose schema
    /// declares retention this can only shorten it.
    pub table_days: HashMap<String, u32>,
    /// Host ceiling in days for every event table and for metrics. It only lowers: a value
    /// above what a table keeps changes nothing. `None` applies no ceiling.
    pub cap_days: Option<u32>,
}

impl RetentionConfig {
    /// Builds a config from the schemas in `registry`, with the defaults for the rest.
    ///
    /// - Every event table gets a `table_days` entry: its schema's
    ///   [`effective_retention_days`](spectra_core::SchemaMetadata::effective_retention_days)
    ///   (30 when the schema was registered by hand without one).
    /// - `metrics_days` is the longest `retention_days` any metric declares. Metrics are
    ///   pruned store-wide, so no metric loses points before its declared window; metric
    ///   labels can't be personal, so a shorter-lived metric kept longer only costs storage.
    /// - `cap_days` is kept as given and applied at prune time.
    ///
    /// # Examples
    ///
    /// ```
    /// use spectra_core::{LoggingKind, SchemaMetadata, SchemaRegistry};
    /// use spectra_runtime::RetentionConfig;
    ///
    /// let mut registry = SchemaRegistry::new();
    /// registry.register(Box::leak(Box::new(SchemaMetadata {
    ///     table_or_metric: "checkout_event".into(),
    ///     logging_kind: LoggingKind::Event,
    ///     retention_days: Some(60),
    ///     ..SchemaMetadata::default()
    /// })));
    /// let config = RetentionConfig::from_schemas(&registry, Some(45));
    /// assert_eq!(config.table_days["checkout_event"], 60);
    /// assert_eq!(config.cap_days, Some(45));
    /// ```
    #[must_use]
    pub fn from_schemas(registry: &SchemaRegistry, cap_days: Option<u32>) -> Self {
        let schemas = registry
            .list_schemas()
            .into_iter()
            .filter_map(|name| registry.get_schema(name));
        let mut config = Self {
            cap_days,
            ..Self::default()
        };
        for meta in schemas {
            match meta.logging_kind {
                LoggingKind::Event => {
                    let days = meta
                        .effective_retention_days()
                        .unwrap_or(SCHEMA_DEFAULT_DAYS);
                    config.table_days.insert(meta.table_or_metric.clone(), days);
                }
                LoggingKind::Metric => {
                    let days = meta.retention_days.unwrap_or(SCHEMA_DEFAULT_DAYS);
                    config.metrics_days = Some(config.metrics_days.map_or(days, |d| d.max(days)));
                }
            }
        }
        config
    }

    fn capped(&self, days: u32) -> u32 {
        self.cap_days.map_or(days, |cap| days.min(cap))
    }
}

/// Days a schema keeps data when it declares none; matches the schema macros' default.
const SCHEMA_DEFAULT_DAYS: u32 = 30;

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(3600),
            batch_rows: 5000,
            max_batches: 20,
            metrics_days: None,
            default_event_days: None,
            table_days: HashMap::new(),
            cap_days: None,
        }
    }
}

/// Rows deleted by one [`RetentionPruner::prune_once`] run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PruneReport {
    /// Metric points deleted across all metrics backends.
    pub metrics_deleted: u64,
    /// Event rows deleted, by table.
    pub events_deleted: HashMap<String, u64>,
    /// Targets whose prune call failed; the rest of the run still happened.
    pub failures: u32,
}

/// Prunes the configured stores. Cheap to clone; share it with the scheduler.
#[derive(Clone)]
pub struct RetentionPruner {
    config: RetentionConfig,
    router: Arc<SpectraRouter>,
    metrics_backends: Vec<SharedMetricsBackend>,
    event_tables: Vec<String>,
    schema_days: HashMap<String, u32>,
}

impl RetentionPruner {
    /// Builds a pruner over `metrics_backends` (one entry per distinct metrics store) and
    /// `event_tables`, each resolved to its store through `router`.
    #[must_use]
    pub fn new(
        config: RetentionConfig,
        router: Arc<SpectraRouter>,
        metrics_backends: Vec<SharedMetricsBackend>,
        event_tables: Vec<String>,
    ) -> Self {
        Self {
            config,
            router,
            metrics_backends,
            event_tables,
            schema_days: HashMap::new(),
        }
    }

    /// Sets the retention each event table's schema declares, keyed by table.
    ///
    /// Each value is a ceiling for its table: `RetentionConfig::table_days` may shorten it, and
    /// a longer `table_days` entry is ignored with a warning, so host config can't keep data
    /// past what the schema (often a PII field's classification) allows.
    /// [`crate::SpectraBuilder::retention`] fills these from the schema registry; call this when
    /// building a pruner by hand.
    #[must_use]
    pub fn with_schema_days(mut self, schema_days: HashMap<String, u32>) -> Self {
        for (table, &ceiling) in &schema_days {
            if let Some(&days) = self.config.table_days.get(table) {
                if days > ceiling {
                    tracing::warn!(
                        table = %table,
                        table_days = days,
                        schema_days = ceiling,
                        "spectra retention: table_days is longer than the schema allows; \
                         keeping the schema's retention"
                    );
                }
            }
        }
        self.schema_days = schema_days;
        self
    }

    fn event_days(&self, table: &str) -> Option<u32> {
        let configured = self.config.table_days.get(table).copied();
        let days = match self.schema_days.get(table).copied() {
            Some(ceiling) => Some(configured.map_or(ceiling, |days| days.min(ceiling))),
            None => configured.or(self.config.default_event_days),
        };
        days.map(|d| self.config.capped(d))
    }

    /// Runs one bounded prune pass as of `now`.
    pub async fn prune_once(&self, now: DateTime<Utc>) -> PruneReport {
        let mut report = PruneReport::default();

        if let Some(days) = self.config.metrics_days.map(|d| self.config.capped(d)) {
            let before = now - chrono::Duration::days(i64::from(days));
            let mut seen: Vec<usize> = Vec::new();
            for backend in &self.metrics_backends {
                let id = Arc::as_ptr(backend).cast::<()>() as usize;
                if seen.contains(&id) {
                    continue;
                }
                seen.push(id);
                let result = self
                    .run_batches(|rows| backend.prune_before(before, rows))
                    .await;
                match result {
                    Ok(n) => report.metrics_deleted += n,
                    Err(e) => {
                        report.failures += 1;
                        tracing::warn!(error = %e, "spectra retention: metrics prune failed");
                    }
                }
            }
        }

        let mut tables: Vec<&String> = self
            .event_tables
            .iter()
            .chain(self.config.table_days.keys())
            .chain(self.schema_days.keys())
            .collect();
        tables.sort();
        tables.dedup();
        for table in tables {
            let Some(days) = self.event_days(table) else {
                continue;
            };
            let before = now - chrono::Duration::days(i64::from(days));
            let backend = self.router.resolve_event(table);
            let result = self
                .run_batches(|rows| backend.prune_before(table, before, rows))
                .await;
            match result {
                Ok(n) => {
                    report.events_deleted.insert(table.clone(), n);
                }
                Err(e) => {
                    report.failures += 1;
                    tracing::warn!(table = %table, error = %e, "spectra retention: event prune failed");
                }
            }
        }

        tracing::info!(
            metrics_deleted = report.metrics_deleted,
            event_tables = report.events_deleted.len(),
            failures = report.failures,
            "spectra retention: prune run finished"
        );
        report
    }

    async fn run_batches<F, Fut>(&self, mut call: F) -> spectra_core::Result<u64>
    where
        F: FnMut(u32) -> Fut,
        Fut: std::future::Future<Output = spectra_core::Result<PruneOutcome>>,
    {
        let mut total = 0;
        for _ in 0..self.config.max_batches {
            let outcome = call(self.config.batch_rows).await?;
            total += outcome.deleted;
            if !outcome.more {
                break;
            }
        }
        Ok(total)
    }

    /// Spawns the scheduled loop on the current tokio runtime. The first run happens after
    /// one `interval`. Dropping the returned handle stops the loop.
    #[must_use]
    pub fn spawn(self) -> RetentionHandle {
        let interval = self.config.interval;
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                self.prune_once(Utc::now()).await;
            }
        });
        RetentionHandle { task }
    }
}

/// Stops the scheduled prune loop when dropped.
pub struct RetentionHandle {
    task: JoinHandle<()>,
}

impl Drop for RetentionHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use spectra_backend_mem::{MemEventsBackend, MemMetricsBackend};
    use spectra_core::{EventStorageBackend, EventsQueryFilter, MetricsStorageBackend};

    fn setup(
        config: RetentionConfig,
    ) -> (
        RetentionPruner,
        Arc<MemEventsBackend>,
        Arc<MemMetricsBackend>,
    ) {
        let events = Arc::new(MemEventsBackend::new());
        let metrics = Arc::new(MemMetricsBackend::new());
        let router = Arc::new(SpectraRouter::with_defaults(
            metrics.clone() as SharedMetricsBackend,
            events.clone() as spectra_core::SharedEventBackend,
        ));
        let pruner = RetentionPruner::new(
            config,
            router,
            vec![metrics.clone() as SharedMetricsBackend],
            vec!["audit".into(), "debug".into()],
        );
        (pruner, events, metrics)
    }

    async fn count(events: &MemEventsBackend, table: &str) -> usize {
        events
            .query_rows(EventsQueryFilter {
                table: table.into(),
                ..Default::default()
            })
            .await
            .expect("query")
            .len()
    }

    #[tokio::test]
    async fn prunes_per_table_and_leaves_unconfigured_tables() {
        let mut config = RetentionConfig::default();
        config.table_days.insert("debug".into(), 7);
        let (pruner, events, _) = setup(config);
        let now = Utc::now();
        let old = now - chrono::Duration::days(30);
        for table in ["audit", "debug"] {
            events
                .append_row(table, &json!({}), old, None)
                .await
                .expect("w");
            events
                .append_row(table, &json!({}), now, None)
                .await
                .expect("w");
        }
        let report = pruner.prune_once(now).await;
        assert_eq!(report.events_deleted.get("debug"), Some(&1));
        assert!(!report.events_deleted.contains_key("audit"));
        assert_eq!(count(&events, "debug").await, 1);
        assert_eq!(count(&events, "audit").await, 2);
    }

    #[tokio::test]
    async fn schema_days_cap_table_days_and_replace_default() {
        let mut config = RetentionConfig {
            default_event_days: Some(60),
            ..Default::default()
        };
        // audit asks for longer than its schema allows; short asks for less.
        config.table_days.insert("audit".into(), 90);
        config.table_days.insert("short".into(), 10);
        let (pruner, events, _) = setup(config);
        let pruner = pruner.with_schema_days(HashMap::from([
            ("audit".to_string(), 7),
            ("debug".to_string(), 7),
            ("short".to_string(), 60),
        ]));
        let now = Utc::now();
        let old = now - chrono::Duration::days(30);
        for table in ["audit", "debug", "short"] {
            events
                .append_row(table, &json!({}), old, None)
                .await
                .expect("w");
        }
        let report = pruner.prune_once(now).await;
        // audit: the schema's 7 caps table_days 90. debug: the schema's 7, not the 60-day
        // default. short: table_days 10 shortens the schema's 60.
        for table in ["audit", "debug", "short"] {
            assert_eq!(report.events_deleted.get(table), Some(&1), "{table}");
            assert_eq!(count(&events, table).await, 0, "{table}");
        }
    }

    #[tokio::test]
    async fn one_run_is_bounded_by_max_batches() {
        let config = RetentionConfig {
            batch_rows: 2,
            max_batches: 2,
            default_event_days: Some(1),
            ..Default::default()
        };
        let (pruner, events, _) = setup(config);
        let now = Utc::now();
        let old = now - chrono::Duration::days(5);
        for _ in 0..7 {
            events
                .append_row("audit", &json!({}), old, None)
                .await
                .expect("w");
        }
        assert_eq!(pruner.prune_once(now).await.events_deleted["audit"], 4);
        assert_eq!(pruner.prune_once(now).await.events_deleted["audit"], 3);
        assert_eq!(count(&events, "audit").await, 0);
    }

    #[tokio::test]
    async fn prunes_metrics_and_noops_without_config() {
        let (idle, _, metrics) = setup(RetentionConfig::default());
        let now = Utc::now();
        let old = now - chrono::Duration::days(40);
        metrics
            .record_counter("hits", &json!({}), 1, old)
            .await
            .expect("w");
        assert_eq!(idle.prune_once(now).await, PruneReport::default());

        let config = RetentionConfig {
            metrics_days: Some(30),
            ..Default::default()
        };
        let (pruner, _, metrics) = setup(config);
        metrics
            .record_counter("hits", &json!({}), 1, old)
            .await
            .expect("w");
        metrics
            .record_counter("hits", &json!({}), 1, now)
            .await
            .expect("w");
        assert_eq!(pruner.prune_once(now).await.metrics_deleted, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn spawned_loop_prunes_on_interval_and_stops_on_drop() {
        let config = RetentionConfig {
            interval: Duration::from_secs(60),
            default_event_days: Some(1),
            ..Default::default()
        };
        let (pruner, events, _) = setup(config);
        let old = Utc::now() - chrono::Duration::days(5);
        events
            .append_row("audit", &json!({}), old, None)
            .await
            .expect("w");
        let handle = pruner.spawn();
        tokio::time::sleep(Duration::from_secs(61)).await;
        assert_eq!(count(&events, "audit").await, 0);
        drop(handle);
        events
            .append_row("audit", &json!({}), old, None)
            .await
            .expect("w");
        tokio::time::sleep(Duration::from_secs(120)).await;
        assert_eq!(count(&events, "audit").await, 1);
    }

    fn leak(meta: spectra_core::SchemaMetadata) -> &'static spectra_core::SchemaMetadata {
        Box::leak(Box::new(meta))
    }

    fn registry() -> SchemaRegistry {
        use spectra_core::SchemaMetadata;
        let mut registry = SchemaRegistry::new();
        let event = |name: &str, days| SchemaMetadata {
            table_or_metric: name.into(),
            logging_kind: LoggingKind::Event,
            retention_days: days,
            ..SchemaMetadata::default()
        };
        let metric = |name: &str, days| SchemaMetadata {
            table_or_metric: name.into(),
            logging_kind: LoggingKind::Metric,
            retention_days: days,
            ..SchemaMetadata::default()
        };
        registry.register(leak(event("audit", Some(60))));
        registry.register(leak(event("debug", None)));
        registry.register(leak(metric("hits", Some(14))));
        registry.register(leak(metric("latency", Some(45))));
        registry
    }

    #[test]
    fn retention_from_schemas_fills_tables_and_longest_metric_happy() {
        let config = RetentionConfig::from_schemas(&registry(), None);
        assert_eq!(config.table_days["audit"], 60);
        assert_eq!(config.table_days["debug"], 30);
        assert_eq!(config.metrics_days, Some(45));
        assert_eq!(config.cap_days, None);
        assert_eq!(config.default_event_days, None);
    }

    #[test]
    fn retention_from_schemas_empty_registry_keeps_everything_sad() {
        let config = RetentionConfig::from_schemas(&SchemaRegistry::new(), Some(10));
        assert!(config.table_days.is_empty());
        assert_eq!(config.metrics_days, None);
    }

    #[tokio::test]
    async fn retention_cap_days_lowers_tables_and_metrics_happy() {
        let config = RetentionConfig::from_schemas(&registry(), Some(20));
        let (pruner, events, metrics) = setup(config);
        let now = Utc::now();
        let old = now - chrono::Duration::days(25);
        events
            .append_row("audit", &json!({}), old, None)
            .await
            .expect("w");
        metrics
            .record_counter("latency", &json!({}), 1, old)
            .await
            .expect("w");
        let report = pruner.prune_once(now).await;
        // 60-day table and 45-day metrics, both capped at 20.
        assert_eq!(report.events_deleted.get("audit"), Some(&1));
        assert_eq!(report.metrics_deleted, 1);
    }

    #[tokio::test]
    async fn retention_cap_days_never_raises_sad() {
        let config = RetentionConfig::from_schemas(&registry(), Some(80));
        let (pruner, events, metrics) = setup(config);
        let now = Utc::now();
        let old = now - chrono::Duration::days(70);
        events
            .append_row("audit", &json!({}), old, None)
            .await
            .expect("w");
        metrics
            .record_counter("latency", &json!({}), 1, old)
            .await
            .expect("w");
        let report = pruner.prune_once(now).await;
        // A cap of 80 leaves audit at 60 and metrics at 45, so the 70-day rows go.
        assert_eq!(report.events_deleted.get("audit"), Some(&1));
        assert_eq!(report.metrics_deleted, 1);
    }
}
