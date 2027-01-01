//! Shared remote storage logic for ClickHouse-protocol Spectra backends.
//!
//! **Internal** — used by `spectra-backend-clickhouse` and `spectra-backend-tensorbase`;
//! not re-exported from the public `spectra` crate.
//!
//! # Stack position
//!
//! Internal library between `spectra_core` storage traits and engine-specific adapter crates.
//! Provides HTTP/native client wiring, DDL execution, and shared insert/query paths.
//!
//! # Entry points
//!
//! - [`RemoteClient::connect`] — ClickHouse-protocol client wrapper
//! - [`RemoteMetricsBackend::connect`] / [`RemoteEventsBackend::connect`] — parameterized backends
//! - [`MetricInsertRow`] / [`EventInsertRow`] — row shapes for streaming inserts
//! - [`redact_url_credentials`] — scrub connection secrets from error text
//! - [`RemoteTransportSecurity`] — TLS-required remote URL policy (`SPECTRA_ALLOW_INSECURE_REMOTE`)
//! - [`RemoteTls`] / [`https_client`] — certificate checks against system roots or a pinned CA
//! - [`query_sql`] helpers — validated SQL fragments (`escape_str`, `scope_clause`, …)
//!
//! # Prerequisites and gotchas
//!
//! - Expects canonical table names from `spectra_core` (`spectra_metrics`, `spectra_events`).
//! - Query builders validate metric/table/field identifiers and clamp event `limit`/`offset`
//!   (`spectra_core::MAX_EVENT_QUERY_LIMIT`).
//! - Storage errors pass through [`redact_url_credentials`] so URL userinfo is not echoed.
//! - Remote connect refuses plaintext `http://` / `tcp://`. Only builds with the
//!   `insecure-plaintext` feature (local development, live tests, benchmarks) may use them,
//!   and only with `SPECTRA_ALLOW_INSECURE_REMOTE=1`. `https://` always verifies the server
//!   certificate.
//! - ClickHouse stores `ts` as `DateTime64(3, 'UTC')` in tables partitioned by day, so
//!   `prune_before` drops whole partitions; TensorBase keeps text `ts` and prunes by mutation.
//! - `query_aggregate` runs one `GROUP BY` query per chart ([`query_sql::aggregate_sql`]) and
//!   returns at most [`query_sql::AGGREGATE_GROUP_LIMIT`] groups.
//! - Label filtering on metric range queries happens client-side after fetch.
//!
//! See also: the `spectra` crate documentation map (`cargo doc -p uf-spectra --open`).

mod client;
mod events;
mod mem_store;
mod metrics;
mod partitions;
pub mod query_sql;
mod remote_security;
mod tls;

pub use client::{
    datetime64_text, datetime_to_ch_ts, http_client_for, parse_rfc3339_ts, redact_url_credentials,
    EventInsertRow, MetricInsertRow, RemoteClient, TypedEventInsertRow, TypedMetricInsertRow,
};
pub use events::RemoteEventsBackend;
pub use metrics::RemoteMetricsBackend;
pub use remote_security::{RemoteTransportSecurity, ALLOW_INSECURE_REMOTE_ENV, PLAINTEXT_BUILD};
pub use tls::{https_client, RemoteTls};
