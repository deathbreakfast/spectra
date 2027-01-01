//! Remote metrics storage backend (ClickHouse-compatible protocol).

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use spectra_core::{
    MetricPoint, MetricWriteRow, MetricsQueryRange, MetricsStorageBackend, PruneOutcome, Result,
    StorageEngineType, StorageStats,
};

use crate::client::{
    datetime_to_ch_ts, map_remote, parse_rfc3339_ts, MetricInsertRow, RemoteClient,
    TypedMetricInsertRow,
};
use crate::mem_store::MemStore;
use crate::partitions::prune_day_partitions;
use crate::query_sql::{self, TsColumn};

#[derive(Clone)]
enum MetricsInner {
    Remote(Arc<RemoteClient>),
    Mem(Arc<MemStore>),
}

/// Parameterized remote metrics backend shared by ClickHouse and TensorBase adapters.
pub struct RemoteMetricsBackend {
    inner: MetricsInner,
    engine: StorageEngineType,
}

impl RemoteMetricsBackend {
    /// Connect to a remote engine and ensure the metrics table exists.
    pub async fn connect(url: &str, engine: StorageEngineType, metrics_ddl: &str) -> Result<Self> {
        let client = Arc::new(RemoteClient::connect(url).await?);
        client.execute(metrics_ddl).await?;
        Ok(Self {
            inner: MetricsInner::Remote(client),
            engine,
        })
    }

    /// Connect scoped to one database, creating it first if needed — physical per-store
    /// isolation (a distinct database per `store:` name rather than one shared database).
    ///
    /// Two-phase: an unscoped bootstrap connection issues `CREATE DATABASE IF NOT EXISTS`
    /// (a client already scoped to a not-yet-existing database can fail on any query,
    /// including the one that would create it), then a database-scoped connection is
    /// reused for the metrics table DDL and every subsequent read/write.
    ///
    /// # Errors
    ///
    /// Returns [`spectra_core::Error::Config`] when `database` is not a valid Spectra
    /// identifier, or a storage error when connect, `CREATE DATABASE`, or table DDL fails.
    pub async fn connect_in_database(
        url: &str,
        database: &str,
        engine: StorageEngineType,
        metrics_ddl: &str,
    ) -> Result<Self> {
        spectra_core::validate_spectra_ident(database)?;
        let bootstrap = RemoteClient::connect(url).await?;
        bootstrap
            .execute(&format!("CREATE DATABASE IF NOT EXISTS {database}"))
            .await?;
        let client = Arc::new(RemoteClient::connect_scoped(url, database).await?);
        client.execute(metrics_ddl).await?;
        Ok(Self {
            inner: MetricsInner::Remote(client),
            engine,
        })
    }

    /// The remote client, for engine-specific maintenance such as schema migrations.
    /// `None` for the in-memory test backend.
    #[must_use]
    pub fn remote_client(&self) -> Option<&RemoteClient> {
        match &self.inner {
            MetricsInner::Remote(client) => Some(client),
            MetricsInner::Mem(_) => None,
        }
    }

    /// In-memory backend for unit tests (no remote server required).
    pub fn in_memory_for_test(engine: StorageEngineType) -> Self {
        Self {
            inner: MetricsInner::Mem(Arc::new(MemStore::new())),
            engine,
        }
    }

    /// ClickHouse stores `ts` as `DateTime64(3, 'UTC')`, partitioned by day; other engines
    /// keep RFC 3339 text.
    fn ts_column(&self) -> TsColumn {
        match self.engine {
            StorageEngineType::ClickHouse => TsColumn::DateTime64,
            _ => TsColumn::Text,
        }
    }

    /// Writes `(name, kind, value, labels, ts, correlation_id)` rows.
    async fn insert_remote(
        &self,
        client: &RemoteClient,
        rows: Vec<MetricInsertParts>,
    ) -> Result<()> {
        if self.ts_column() == TsColumn::DateTime64 {
            let mut insert = client
                .insert_into::<TypedMetricInsertRow>("spectra_metrics")
                .await?;
            for (name, kind, value, labels, ts, correlation_id) in rows {
                insert
                    .write(&TypedMetricInsertRow {
                        name,
                        kind: kind.into(),
                        value,
                        labels,
                        ts,
                        correlation_id,
                    })
                    .await?;
            }
            return insert.end().await;
        }
        let mut insert = client.insert_metrics().await?;
        for (name, kind, value, labels, ts, correlation_id) in rows {
            insert
                .write(&MetricInsertRow {
                    name,
                    kind: kind.into(),
                    value,
                    labels,
                    ts: datetime_to_ch_ts(ts),
                    correlation_id,
                })
                .await
                .map_err(map_remote)?;
        }
        insert.end().await.map_err(map_remote)
    }
}

type MetricInsertParts = (
    String,
    &'static str,
    f64,
    String,
    DateTime<Utc>,
    Option<String>,
);

#[async_trait]
impl MetricsStorageBackend for RemoteMetricsBackend {
    fn engine_type(&self) -> StorageEngineType {
        self.engine
    }

    async fn record_counter(
        &self,
        name: &str,
        labels: &Value,
        delta: i64,
        ts: DateTime<Utc>,
    ) -> Result<()> {
        match &self.inner {
            MetricsInner::Mem(store) => store.record_counter(name, labels, delta, ts),
            MetricsInner::Remote(client) => {
                let row = (
                    name.to_string(),
                    "counter",
                    delta as f64,
                    labels.to_string(),
                    ts,
                    None,
                );
                self.insert_remote(client, vec![row]).await
            }
        }
    }

    async fn record_gauge(
        &self,
        name: &str,
        labels: &Value,
        value: f64,
        ts: DateTime<Utc>,
    ) -> Result<()> {
        match &self.inner {
            MetricsInner::Mem(store) => store.record_gauge(name, labels, value, ts),
            MetricsInner::Remote(client) => {
                let row = (
                    name.to_string(),
                    "gauge",
                    value,
                    labels.to_string(),
                    ts,
                    None,
                );
                self.insert_remote(client, vec![row]).await
            }
        }
    }

    async fn metric_stats(&self, name: &str) -> Result<StorageStats> {
        spectra_core::validate_spectra_ident(name)?;
        match &self.inner {
            MetricsInner::Mem(store) => Ok(store.metric_stats(name)),
            MetricsInner::Remote(client) => {
                let sql = format!(
                    "SELECT toString(count()) AS c0, toString(min(ts)) AS c1, toString(max(ts)) AS c2 \
                     FROM spectra_metrics WHERE name = '{}'",
                    query_sql::escape_str(name)?
                );
                client.query_stats(&sql).await
            }
        }
    }

    async fn record_metrics_batch(&self, rows: &[MetricWriteRow]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        match &self.inner {
            MetricsInner::Mem(store) => {
                for row in rows {
                    if row.kind == "counter" {
                        let delta = row.value.as_i64().unwrap_or(0);
                        store.record_counter(&row.name, &row.labels, delta, row.ts)?;
                    } else {
                        let value = row.value.as_f64().unwrap_or(0.0);
                        store.record_gauge(&row.name, &row.labels, value, row.ts)?;
                    }
                }
                Ok(())
            }
            MetricsInner::Remote(client) => {
                let parts = rows
                    .iter()
                    .map(|row| {
                        let (kind, value) = if row.kind == "counter" {
                            ("counter", row.value.as_i64().unwrap_or(0) as f64)
                        } else {
                            ("gauge", row.value.as_f64().unwrap_or(0.0))
                        };
                        (
                            row.name.clone(),
                            kind,
                            value,
                            row.labels.to_string(),
                            row.ts,
                            row.correlation_id.clone(),
                        )
                    })
                    .collect();
                self.insert_remote(client, parts).await
            }
        }
    }

    async fn prune_before(&self, before: DateTime<Utc>, max_rows: u32) -> Result<PruneOutcome> {
        match &self.inner {
            MetricsInner::Mem(store) => Ok(PruneOutcome::capped(
                store.prune_metrics(before, max_rows),
                max_rows,
            )),
            MetricsInner::Remote(client) if self.ts_column() == TsColumn::DateTime64 => {
                // Whole days go by dropping their partition; `max_rows` doesn't apply.
                let deleted = prune_day_partitions(client, "spectra_metrics", "1", before).await?;
                Ok(PruneOutcome {
                    deleted,
                    more: false,
                })
            }
            MetricsInner::Remote(_) => {
                // TensorBase SQL has no DELETE, so a text-`ts` store can't enforce retention.
                tracing::warn!(
                    engine = ?self.engine,
                    "spectra.prune.unsupported: this store has no row delete; retention is not enforced"
                );
                Ok(PruneOutcome::default())
            }
        }
    }

    async fn query_range(&self, query: MetricsQueryRange) -> Result<Vec<MetricPoint>> {
        match &self.inner {
            MetricsInner::Mem(store) => store.query_range(query),
            MetricsInner::Remote(client) => {
                spectra_core::validate_spectra_ident(&query.metric_name)?;
                let ts_column = self.ts_column();
                let sql = format!(
                    "SELECT value, labels, toString(ts) AS ts_text FROM spectra_metrics \
                     WHERE name = '{}' AND ts >= {} AND ts <= {} ORDER BY ts ASC",
                    query_sql::escape_str(&query.metric_name)?,
                    ts_column.literal(query.start)?,
                    ts_column.literal(query.end)?
                );
                let rows = client.query_metric_rows(&sql).await?;
                let mut out = Vec::new();
                for (value, labels, ts) in rows {
                    out.push(MetricPoint {
                        ts: parse_rfc3339_ts(&ts)?,
                        value,
                        labels: serde_json::from_str(&labels)?,
                    });
                }
                if !query.label_matchers.is_empty() {
                    out.retain(|p| {
                        query.label_matchers.iter().all(|m| {
                            p.labels
                                .get(&m.key)
                                .and_then(|v| v.as_str())
                                .map(|v| v == m.value)
                                .unwrap_or(false)
                        })
                    });
                }
                Ok(out)
            }
        }
    }
}
