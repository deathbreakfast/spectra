//! ClickHouse warehouse: sealed daily shards of opted-in tables, queried with typed plans.
//!
//! [`ClickHouseWarehouse`] implements [`WarehouseBackend`] for fleet hosts. It gives the same
//! answers as the in-memory reference warehouse in `spectra-backend-mem` for every plan.
//!
//! # Storage
//!
//! One typed table per logical table (`wh_<table>`, a column per catalog field),
//! `PARTITION BY day ORDER BY (subject, ts, _sample) SAMPLE BY _sample`, plus a
//! `wh_<table>__staging` table of the same shape. A seal stages a day's rows, then
//! [`WarehouseBackend::swap_shard`] moves them in with `REPLACE PARTITION` in one step.
//! `spectra_wh_shards` records every sealed day, including days with no rows.
//!
//! # Two users
//!
//! The **writer** creates tables, stages, swaps, drops and deletes. The **reader** runs plans
//! and nothing else: provision it with a `readonly = 2` profile (reads, plus per-query
//! settings) and `max_rows_to_read` / `max_execution_time` constraints at the host's ceiling.
//! Each run sets `max_rows_to_read`, `max_execution_time` and `max_result_rows` from the
//! plan's [`RunLimits`](spectra_core::warehouse::plan::RunLimits); a run over a limit stops with
//! [`RunError::LimitReached`]. `readonly = 1` would refuse those per-run settings.
//!
//! # Transport
//!
//! HTTPS only, with the server certificate checked against the host's roots or a pinned CA
//! ([`RemoteTls`]). Plain `http://` is refused outside builds with the `insecure-plaintext`
//! feature.
//!
//! # Examples
//!
//! ```no_run
//! use spectra_backend_clickhouse::warehouse::{
//!     ClickHouseCredentials, ClickHouseWarehouse, ClickHouseWarehouseConfig,
//! };
//! use spectra_core::warehouse::relation::WarehouseCatalog;
//!
//! # async fn demo(catalog: WarehouseCatalog) -> spectra_core::Result<()> {
//! let config = ClickHouseWarehouseConfig::new(
//!     "https://clickhouse.example:8443",
//!     "spectra_warehouse",
//!     ClickHouseCredentials::new("spectra_writer", "writer-secret"),
//!     ClickHouseCredentials::new("spectra_reader", "reader-secret"),
//! );
//! let warehouse = ClickHouseWarehouse::connect(config, catalog).await?;
//! # let _ = warehouse;
//! # Ok(())
//! # }
//! ```

mod compile;
mod ddl;
mod shard;

use std::collections::BTreeSet;
use std::fmt;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{NaiveDate, Utc};
use serde_json::{json, Value};
use spectra_backend_remote_common::{
    datetime64_text, http_client_for, redact_url_credentials, RemoteTls, RemoteTransportSecurity,
};
use spectra_core::tier::Coverage;
use spectra_core::warehouse::plan::{
    cmp_total, mask_output, BackendErrorClass, CompiledPlan, LimitKind, Measure, PlanOutput,
    RunError, ValidatedPlan,
};
use spectra_core::warehouse::relation::{CatalogTable, TableTier, WarehouseCatalog};
use spectra_core::warehouse::{
    ShardInfo, StagedBucket, WarehouseBackend, WarehouseResult, WarehouseRow,
};
use spectra_core::{validate_spectra_ident, Error, Result, StorageEngineType};

use ddl::{partition_id, shard_table, staging_table, SHARDS};
use shard::WHOLE_DAY;

/// A ClickHouse user and password. `Debug` never prints the password.
#[derive(Clone, PartialEq, Eq)]
pub struct ClickHouseCredentials {
    /// User name.
    pub user: String,
    /// Password.
    pub password: String,
}

impl ClickHouseCredentials {
    /// Creates credentials.
    #[must_use]
    pub fn new(user: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            user: user.into(),
            password: password.into(),
        }
    }
}

impl fmt::Debug for ClickHouseCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClickHouseCredentials")
            .field("user", &self.user)
            .field("password", &"***")
            .finish()
    }
}

/// Where the warehouse lives and who reads and writes it.
#[derive(Debug, Clone)]
pub struct ClickHouseWarehouseConfig {
    /// `https://host:8443`. Credentials in the URL are ignored in favour of the users below.
    pub url: String,
    /// Database holding the warehouse tables, created if missing.
    pub database: String,
    /// Creates tables, seals, rewrites and deletes.
    pub writer: ClickHouseCredentials,
    /// Runs plans. Provision it with a `readonly = 2` profile.
    pub reader: ClickHouseCredentials,
    /// How the server certificate is checked.
    pub tls: RemoteTls,
    /// Transport policy; plaintext only in builds with the `insecure-plaintext` feature.
    pub security: RemoteTransportSecurity,
}

impl ClickHouseWarehouseConfig {
    /// A config checking certificates against the host's roots.
    #[must_use]
    pub fn new(
        url: impl Into<String>,
        database: impl Into<String>,
        writer: ClickHouseCredentials,
        reader: ClickHouseCredentials,
    ) -> Self {
        Self {
            url: url.into(),
            database: database.into(),
            writer,
            reader,
            tls: RemoteTls::default(),
            security: RemoteTransportSecurity::from_env(),
        }
    }

    /// The same config with `tls`.
    #[must_use]
    pub fn with_tls(mut self, tls: RemoteTls) -> Self {
        self.tls = tls;
        self
    }
}

/// The ClickHouse [`WarehouseBackend`].
pub struct ClickHouseWarehouse {
    writer: clickhouse::Client,
    reader: clickhouse::Client,
    database: String,
    catalog: WarehouseCatalog,
}

fn storage(e: clickhouse::error::Error) -> Error {
    Error::storage(redact_url_credentials(&e.to_string()))
}

impl ClickHouseWarehouse {
    /// Connects with the writer, creates the database and every warehouse table in
    /// `catalog` if missing, and keeps a reader client for plans.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] for a database name that isn't an identifier, a plaintext URL
    /// the build refuses, or TLS roots that can't be loaded; a storage error when DDL fails.
    pub async fn connect(
        config: ClickHouseWarehouseConfig,
        catalog: WarehouseCatalog,
    ) -> Result<Self> {
        validate_spectra_ident(&config.database)?;
        let client = |c: &ClickHouseCredentials| -> Result<clickhouse::Client> {
            Ok(
                http_client_for(&config.url, config.security, &config.tls, None)?
                    .with_user(c.user.clone())
                    .with_password(c.password.clone()),
            )
        };
        let bootstrap = client(&config.writer)?;
        bootstrap
            .query(&format!(
                "CREATE DATABASE IF NOT EXISTS `{}`",
                config.database
            ))
            .execute()
            .await
            .map_err(storage)?;
        let writer = bootstrap.with_database(config.database.clone());
        let reader = client(&config.reader)?.with_database(config.database.clone());
        writer
            .query(&ddl::shards_ddl())
            .execute()
            .await
            .map_err(storage)?;
        for table in catalog.tables().filter(|t| t.tier == TableTier::Warehouse) {
            for sql in ddl::warehouse_ddl(table)? {
                writer.query(&sql).execute().await.map_err(storage)?;
            }
        }
        Ok(Self {
            writer,
            reader,
            database: config.database,
            catalog,
        })
    }

    fn table(&self, name: &str) -> Result<&CatalogTable> {
        self.catalog
            .table(name)
            .filter(|t| t.tier == TableTier::Warehouse)
            .ok_or_else(|| Error::config(format!("{name} is not a warehouse table in the catalog")))
    }

    async fn exec(&self, sql: &str) -> Result<()> {
        self.writer.query(sql).execute().await.map_err(storage)
    }

    async fn staged_counts(&self, table: &str, day: NaiveDate) -> Result<(u64, u16)> {
        #[derive(clickhouse::Row, serde::Deserialize)]
        struct Counts {
            rows: u64,
            buckets: u64,
        }
        let staging = staging_table(table)?;
        let counts = self
            .writer
            .query(&format!(
                "SELECT count() AS rows, uniqExactIf(bucket_hour, bucket_hour >= 0) AS buckets \
                 FROM `{staging}` WHERE day = {{day:Date}}"
            ))
            .param("day", day.to_string())
            .fetch_one::<Counts>()
            .await
            .map_err(storage)?;
        Ok((counts.rows, counts.buckets as u16))
    }

    async fn sealed_days(
        &self,
        table: &str,
        first: NaiveDate,
        last: NaiveDate,
    ) -> Result<BTreeSet<NaiveDate>> {
        let days = self
            .reader
            .query(&format!(
                "SELECT toString(day) FROM {SHARDS} FINAL WHERE table_name = {{t:String}} \
                 AND day BETWEEN {{a:Date}} AND {{b:Date}}"
            ))
            .param("t", table)
            .param("a", first.to_string())
            .param("b", last.to_string())
            .fetch_all::<String>()
            .await
            .map_err(storage)?;
        Ok(days.iter().filter_map(|d| d.parse().ok()).collect())
    }

    fn backend_error(&self, e: &clickhouse::error::Error) -> RunError {
        run_error(&self.database, e)
    }
}

/// Compiles `plan` into the query [`ClickHouseWarehouse`] runs against `database`, without a
/// connection. For the "generated query" view and for checking what a plan compiles to.
///
/// # Errors
///
/// Returns [`Error::Config`] when a table, field or alias isn't a valid identifier.
pub fn compile_plan(
    plan: &ValidatedPlan,
    catalog: &WarehouseCatalog,
    database: &str,
) -> Result<CompiledPlan> {
    let sql = compile::compile(plan, catalog, database)?;
    Ok(CompiledPlan::new(
        plan.clone(),
        StorageEngineType::ClickHouse,
        sql.text,
        sql.params,
    ))
}

/// The ClickHouse error code in a response, `Code: 158. DB::Exception: …`.
fn error_code(message: &str) -> Option<u32> {
    let rest = &message[message.find("Code: ")? + 6..];
    rest.split(|c: char| !c.is_ascii_digit())
        .next()?
        .parse()
        .ok()
}

/// Rows read so far, from `…, current rows: 5.00` in a limit error.
fn rows_in_limit_error(message: &str) -> u64 {
    message
        .find("current rows: ")
        .map(|i| &message[i + 14..])
        .and_then(|rest| {
            rest.split(|c: char| !(c.is_ascii_digit() || c == '.'))
                .next()
        })
        .and_then(|n| n.parse::<f64>().ok())
        .map_or(0, |n| n as u64)
}

fn run_error(store: &str, e: &clickhouse::error::Error) -> RunError {
    use clickhouse::error::Error as E;
    let backend = |class| RunError::Backend {
        store: store.to_string(),
        class,
    };
    match e {
        E::Network(_) => backend(BackendErrorClass::Unreachable),
        E::TimedOut => backend(BackendErrorClass::Timeout),
        E::BadResponse(message) => {
            let limit = |limit| RunError::LimitReached {
                limit,
                scanned: rows_in_limit_error(message),
            };
            match error_code(message) {
                // TOO_MANY_ROWS: max_rows_to_read.
                Some(158) => limit(LimitKind::RowsScanned),
                // TOO_MANY_ROWS_OR_BYTES: max_result_rows.
                Some(396) => limit(LimitKind::ResultRows),
                // TIMEOUT_EXCEEDED, TOO_SLOW.
                Some(159 | 160) => limit(LimitKind::Timeout),
                _ => {
                    tracing::warn!(
                        error = %redact_url_credentials(message),
                        "spectra.warehouse.run.rejected"
                    );
                    backend(BackendErrorClass::Rejected)
                }
            }
        }
        other => {
            tracing::warn!(error = %redact_url_credentials(&other.to_string()), "spectra.warehouse.run.failed");
            backend(BackendErrorClass::Rejected)
        }
    }
}

/// Shapes what ClickHouse returned into the plan's output, matching the mem warehouse.
fn shape_output(plan: &ValidatedPlan, mut rows: Vec<Vec<Value>>) -> (Vec<String>, Vec<Vec<Value>>) {
    let p = plan.plan();
    let limit = p.limits.max_result_rows as usize;
    let columns = match &p.output {
        PlanOutput::Rows { columns, .. } => columns.iter().map(|c| c.label()).collect(),
        PlanOutput::Aggregate {
            measures,
            group_by,
            bucket,
        } => {
            let keys = usize::from(bucket.is_some()) + group_by.len();
            rows.sort_by(|a, b| {
                a[..keys]
                    .iter()
                    .zip(&b[..keys])
                    .map(|(x, y)| cmp_total(x, y))
                    .find(|o| o.is_ne())
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            let mut columns: Vec<String> = Vec::new();
            if bucket.is_some() {
                columns.push("bucket".into());
            }
            columns.extend(group_by.iter().map(|c| c.label()));
            columns.extend(measures.iter().map(Measure::label));
            columns
        }
        PlanOutput::Funnel { steps, .. } => {
            let mut reached = vec![0_u64; steps.len()];
            for r in &rows {
                let level = r.first().and_then(Value::as_u64).unwrap_or(0) as usize;
                let n = r.get(1).and_then(Value::as_u64).unwrap_or(0);
                for slot in reached.iter_mut().take(level) {
                    *slot += n;
                }
            }
            rows = reached
                .iter()
                .enumerate()
                .map(|(i, n)| vec![json!(i + 1), json!(steps[i].table), json!(n)])
                .collect();
            vec!["step".into(), "table".into(), "subjects".into()]
        }
        PlanOutput::Retention { periods, .. } => {
            let mut columns = vec!["cohort".to_string(), "subjects".to_string()];
            columns.extend((0..*periods).map(|k| format!("period_{k}")));
            columns
        }
    };
    rows.truncate(limit);
    mask_output(plan, &mut rows);
    (columns, rows)
}

#[async_trait]
impl WarehouseBackend for ClickHouseWarehouse {
    fn engine_type(&self) -> StorageEngineType {
        StorageEngineType::ClickHouse
    }

    async fn stage_rows(&self, table: &str, day: NaiveDate, rows: &[WarehouseRow]) -> Result<()> {
        let meta = self.table(table)?;
        if rows.is_empty() {
            return Ok(());
        }
        let body = shard::json_each_row(meta, day, WHOLE_DAY, rows)?;
        let mut insert = self.writer.insert_formatted_with(format!(
            "INSERT INTO `{}` FORMAT JSONEachRow",
            staging_table(table)?
        ));
        insert.send(Bytes::from(body)).await.map_err(storage)?;
        insert.end().await.map_err(storage)
    }

    async fn stage_bucket(
        &self,
        table: &str,
        bucket: StagedBucket,
        rows: &[WarehouseRow],
    ) -> Result<()> {
        let meta = self.table(table)?;
        let staging = staging_table(table)?;
        self.writer
            .query(&format!(
                "ALTER TABLE `{staging}` DELETE WHERE day = {{day:Date}} AND bucket_hour = {{hour:Int16}} \
                 SETTINGS mutations_sync = 2"
            ))
            .param("day", bucket.day.to_string())
            .param("hour", i16::from(bucket.hour))
            .execute()
            .await
            .map_err(storage)?;
        if rows.is_empty() {
            return Ok(());
        }
        let body = shard::json_each_row(meta, bucket.day, i16::from(bucket.hour), rows)?;
        let mut insert = self
            .writer
            .insert_formatted_with(format!("INSERT INTO `{staging}` FORMAT JSONEachRow"));
        insert.send(Bytes::from(body)).await.map_err(storage)?;
        insert.end().await.map_err(storage)
    }

    async fn swap_shard(&self, table: &str, day: NaiveDate) -> Result<ShardInfo> {
        self.table(table)?;
        let (main, staging) = (shard_table(table)?, staging_table(table)?);
        let id = partition_id(day);
        let (rows, buckets) = self.staged_counts(table, day).await?;
        if rows == 0 {
            // Nothing staged: the day becomes an empty shard.
            self.exec(&format!("ALTER TABLE `{main}` DROP PARTITION ID '{id}'"))
                .await?;
        } else {
            self.exec(&format!(
                "ALTER TABLE `{main}` REPLACE PARTITION ID '{id}' FROM `{staging}`"
            ))
            .await?;
            self.exec(&format!("ALTER TABLE `{staging}` DROP PARTITION ID '{id}'"))
                .await?;
        }
        self.writer
            .query(&format!(
                "INSERT INTO {SHARDS} (table_name, day, buckets, sealed_at) \
                 VALUES ({{t:String}}, {{day:Date}}, {{b:UInt16}}, toDateTime64({{at:String}}, 3, 'UTC'))"
            ))
            .param("t", table)
            .param("day", day.to_string())
            .param("b", buckets)
            .param("at", datetime64_text(Utc::now()))
            .execute()
            .await
            .map_err(storage)?;
        tracing::debug!(table, %day, rows, buckets, "spectra.warehouse.swap_shard");
        Ok(ShardInfo {
            table: table.to_string(),
            day,
            rows,
            buckets,
        })
    }

    async fn drop_shard(&self, table: &str, day: NaiveDate) -> Result<bool> {
        self.table(table)?;
        let existed = self.sealed_days(table, day, day).await?.contains(&day);
        let id = partition_id(day);
        for t in [shard_table(table)?, staging_table(table)?] {
            self.exec(&format!("ALTER TABLE `{t}` DROP PARTITION ID '{id}'"))
                .await?;
        }
        self.writer
            .query(&format!(
                "ALTER TABLE {SHARDS} DELETE WHERE table_name = {{t:String}} AND day = {{day:Date}} \
                 SETTINGS mutations_sync = 2"
            ))
            .param("t", table)
            .param("day", day.to_string())
            .execute()
            .await
            .map_err(storage)?;
        Ok(existed)
    }

    fn compile(&self, plan: &ValidatedPlan) -> Result<CompiledPlan> {
        compile_plan(plan, &self.catalog, &self.database)
    }

    async fn run(&self, compiled: &CompiledPlan) -> std::result::Result<WarehouseResult, RunError> {
        let plan = compiled.plan();
        let p = plan.plan();
        let coverage_table = plan
            .steps()
            .first()
            .map_or(p.base.table.as_str(), |s| s.table.as_str());
        let sealed = self
            .sealed_days(coverage_table, p.days.first, p.days.last)
            .await
            .map_err(|e| {
                tracing::warn!(error = %e, "spectra.warehouse.coverage.failed");
                RunError::Backend {
                    store: self.database.clone(),
                    class: BackendErrorClass::Unreachable,
                }
            })?;
        let coverage = Coverage::for_days(p.days.first, p.days.last, |d| sealed.contains(&d));

        let mut query = self
            .reader
            .query(compiled.explain())
            .with_setting("wait_end_of_query", "1")
            .with_setting("max_rows_to_read", p.limits.max_rows_scanned.to_string())
            .with_setting("read_overflow_mode", "throw")
            .with_setting(
                "max_execution_time",
                p.limits.timeout.as_secs().max(1).to_string(),
            )
            .with_setting("timeout_overflow_mode", "throw")
            .with_setting("max_result_rows", p.limits.max_result_rows.to_string())
            .with_setting("result_overflow_mode", "throw")
            .with_setting("join_use_nulls", "1")
            .with_setting("output_format_json_quote_64bit_integers", "0");
        for (i, v) in compiled.params().iter().enumerate() {
            query = query.param(&format!("p{i}"), v);
        }
        let mut cursor = query
            .fetch::<String>()
            .map_err(|e| self.backend_error(&e))?;
        let mut rows = Vec::new();
        while let Some(line) = cursor.next().await.map_err(|e| self.backend_error(&e))? {
            let row: Vec<Value> = serde_json::from_str(&line).map_err(|e| {
                tracing::warn!(error = %e, "spectra.warehouse.run.decode_failed");
                RunError::Backend {
                    store: self.database.clone(),
                    class: BackendErrorClass::Rejected,
                }
            })?;
            rows.push(row);
        }
        let scanned = cursor.summary().and_then(|s| s.read_rows()).unwrap_or(0);
        let (columns, rows) = shape_output(plan, rows);
        tracing::debug!(
            tables = ?plan.tables(),
            output_kind = p.output.kind_name(),
            rows_scanned = scanned,
            "spectra.warehouse.run"
        );
        Ok(WarehouseResult::new(
            columns, rows, scanned, p.sample, coverage,
        ))
    }

    async fn delete_subjects(
        &self,
        table: &str,
        subject_field: &str,
        subject_ids: &[String],
    ) -> Result<u64> {
        let meta = self.table(table)?;
        if meta.field_named(subject_field).is_none() {
            return Err(Error::config(format!(
                "{subject_field} is not a field of warehouse table {table}"
            )));
        }
        if subject_ids.is_empty() {
            return Ok(0);
        }
        let col = ddl::field_column(subject_field)?;
        let mut deleted = 0;
        for t in [shard_table(table)?, staging_table(table)?] {
            let matching = format!("toString(`{col}`) IN {{ids:Array(String)}}");
            deleted += self
                .writer
                .query(&format!("SELECT count() FROM `{t}` WHERE {matching}"))
                .param("ids", subject_ids)
                .fetch_one::<u64>()
                .await
                .map_err(storage)?;
            self.writer
                .query(&format!(
                    "ALTER TABLE `{t}` DELETE WHERE {matching} SETTINGS mutations_sync = 2"
                ))
                .param("ids", subject_ids)
                .execute()
                .await
                .map_err(storage)?;
        }
        Ok(deleted)
    }

    async fn manifest(&self, table: &str) -> Result<Vec<ShardInfo>> {
        #[derive(clickhouse::Row, serde::Deserialize)]
        struct Entry {
            day: String,
            buckets: u16,
            rows: u64,
        }
        let main = shard_table(table)?;
        let entries = self
            .writer
            .query(&format!(
                "SELECT toString(s.day) AS day, s.buckets AS buckets, ifNull(r.rows, 0) AS rows \
                 FROM (SELECT day, buckets FROM {SHARDS} FINAL WHERE table_name = {{t:String}}) AS s \
                 LEFT JOIN (SELECT day, count() AS rows FROM `{main}` GROUP BY day) AS r ON s.day = r.day \
                 ORDER BY s.day"
            ))
            .param("t", table)
            .with_setting("join_use_nulls", "1")
            .fetch_all::<Entry>()
            .await
            .map_err(storage)?;
        entries
            .into_iter()
            .map(|e| {
                Ok(ShardInfo {
                    table: table.to_string(),
                    day: e.day.parse().map_err(|err| {
                        Error::internal(format!("invalid shard day {:?}: {err}", e.day))
                    })?,
                    rows: e.rows,
                    buckets: e.buckets,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limit_errors_map_to_limit_reached() {
        let msg = "Code: 158. DB::Exception: Limit for rows (controlled by 'max_rows_to_read' \
                   setting) exceeded, max rows: 3.00, current rows: 5.00. (TOO_MANY_ROWS)";
        let e = clickhouse::error::Error::BadResponse(msg.into());
        assert_eq!(
            run_error("wh", &e),
            RunError::LimitReached {
                limit: LimitKind::RowsScanned,
                scanned: 5
            }
        );
        let e = clickhouse::error::Error::BadResponse("Code: 159. DB::Exception: Timeout".into());
        assert!(matches!(
            run_error("wh", &e),
            RunError::LimitReached {
                limit: LimitKind::Timeout,
                ..
            }
        ));
        let e = clickhouse::error::Error::BadResponse("Code: 62. Syntax error".into());
        assert_eq!(
            run_error("wh", &e),
            RunError::Backend {
                store: "wh".into(),
                class: BackendErrorClass::Rejected
            }
        );
    }

    #[test]
    fn credentials_debug_hides_the_password() {
        let c = ClickHouseCredentials::new("reader", "hunter2");
        assert!(!format!("{c:?}").contains("hunter2"));
    }
}
