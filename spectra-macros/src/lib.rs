//! Proc macros for Spectra event and metric schema DSL.
//!
//! Compile-time only: expands into `SchemaMetadata` registration (via `inventory`), typed
//! emit helpers (`*Logger` / `*Recorder`), and transport topic DTOs through the `spectra`
//! crate. Use via the `spectra` re-export or depend on this crate directly.
//!
//! # Defining schemas
//!
//! A metric schema declares a named measurement family. An event schema declares a typed
//! structured-log table. Put declarations in modules you link into the binary:
//!
//! ```text
//! src/schemas/
//! ├── mod.rs          // pub mod cache_hits; pub mod request_log;
//! ├── cache_hits.rs
//! └── request_log.rs
//! ```
//!
//! The schema identifier determines the generated helper name:
//!
//! | Declaration | Generated helper | Storage/query key |
//! |-------------|------------------|-------------------|
//! | `CacheHits` | `CacheHitsRecorder` | metric `name` (`cache_hits`) |
//! | `RequestLog` | `RequestLogLogger` | event `table` (`request_log`) |
//!
//! Each `spectra_schema!` / `spectra_metric!` expansion also emits a `*Payload` transport DTO
//! and `*_TOPIC` constant for publish-consume adapters.
//!
//! # Schema DSL features
//!
//! Declared on the schema (defaults applied at emit time; overridable at runtime via
//! `SpectraConfig` / `SPECTRA_LEVEL`, `SPECTRA_SAMPLE_*`, TOML):
//!
//! - **`level`** — verbosity tier (`Error` / `Warn` / `Info` / `Debug` / `Trace`; default `Info`)
//! - **`default_sample_rate`** — keep probability `0.0`–`1.0` (default `1.0`)
//! - **`coalesce_ms`** — gauge coalescing window (metrics only)
//! - **`retention_days`** — days to keep rows or points: 2 to 90 on tables, 1 to 90 on
//!   metrics, 30 when left out
//! - **`subject`**, **`warehouse`**, **`relations`** — who a row is about, the warehouse keep
//!   window, and join references to other tables (events only)
//! - **`classification`** — per-field `pii` / `safe_for_console` / `retention_days` / `key` /
//!   `purpose` on event fields, and per-label `pii: false` / `safe_for_console` on metric `labels`
//!
//! See [`spectra_schema!`] and [`spectra_metric!`] for full field tables and examples.
//!
//! Link schema modules so `inventory` collects registrations:
//!
//! ```ignore
//! // src/schemas/mod.rs
//! pub mod cache_hits;
//! pub mod request_log;
//! ```

mod codegen;
mod parse;

use proc_macro::TokenStream;

/// Declare a structured event log schema.
///
/// Expands to inventory registration, a typed payload struct, `*Logger`, and a transport
/// `*Payload` / `*_TOPIC` pair.
///
/// # DSL fields
///
/// | Field | Required | Description |
/// |-------|----------|-------------|
/// | `store` | yes | Logical store name for routing |
/// | `table` | yes | Event table name (registry key) |
/// | `version` | yes | Schema version string |
/// | `description` | no | Human-readable summary |
/// | `level` | no | Emit verbosity: `Error`, `Warn`, `Info` (default), `Debug`, or `Trace` |
/// | `default_sample_rate` | no | Keep probability `0.0`–`1.0` (default `1.0`); multiplied by the global sample rate |
/// | `retention_days` | no | Days to keep rows in the events tier, 2 to 90 (default 30); applied when the host enables `SpectraBuilder::retention` |
/// | `subject` | no | `{ field, kind }`: the `key: pseudonymous` or `key: id` field naming the person or account a row is about, and its kind (`"account"`, `"user"`) |
/// | `warehouse` | no | `{ keep_days }`: seal each closed day into the warehouse and keep shards 30 to 1,100 days |
/// | `relations` | no | `[name: { field, references: table.field, kind }]`: join references from a key field here to a key field of another table; `kind` is `inner`, `left`, `window` or `as_of` |
/// | `fields` | yes | Column definitions with `r#type` and `classification` |
///
/// `coalesce_ms` is **not** valid on events (compile error); use it only on [`spectra_metric!`].
///
/// Supported helper field types are `String`, `i64`, `f64`, and `bool`. Wrap one in `Option`
/// (`r#type: Option<i64>`) for a nullable column: `None` is stored as JSON `null`.
///
/// Each field classification contains:
///
/// | Field | Meaning |
/// |-------|---------|
/// | `pii` | Marks personally identifiable data for downstream policy |
/// | `safe_for_console` | Allows the field in opt-in console/NDJSON mirroring |
/// | `retention_days` | Optional days to keep rows holding this field |
/// | `key` | `id` (an opaque non-personal id), `pseudonymous` (an id that stands for a person), or `code` (a short value from a fixed set, such as a region) |
/// | `purpose` | Why a personal field is kept; required with `pii: true` |
///
/// # Compile-time rules
///
/// The macro rejects a schema that breaks any of these:
///
/// - `retention_days` outside 2 to 90, or `warehouse.keep_days` outside 30 to 1,100.
/// - A `pii: true` field without `purpose`, or a `key` field that is `pii: true`.
/// - A table with `pii: true` fields that keeps rows past 30 days, or has a `warehouse` block,
///   without a `subject`: deletion needs to know whose rows to remove.
/// - A `subject` that isn't a `pseudonymous` or `id` key of this table (a `code` key can't be
///   a subject).
/// - A relation whose `field` isn't a key of this table, a duplicate relation name, or an
///   unknown `kind`. A relation back into the same table must also join keys of the same kind
///   and type.
///
/// A relation's target usually lives in another table, often in another crate. Matching its
/// key kind and type is checked when the registry is built:
/// `SchemaRegistry::relation_errors` lists every mismatch, and the registry logs them.
///
/// The table's retention is the shortest of its `retention_days` and every field's, because a
/// prune deletes whole rows. It is a ceiling: a host's `RetentionConfig::table_days` entry can
/// shorten it but not extend it. Nothing is pruned until the host enables
/// `SpectraBuilder::retention`.
/// Aggregate queries grouped, rowed or pivoted on a `pii` field return stand-in labels
/// (`Customer 1`, `Customer 2`, …) in place of the values.
///
/// Runtime overrides (`SPECTRA_LEVEL`, `SPECTRA_SAMPLE_RATE`, `SPECTRA_SAMPLE_<NAME>`, TOML)
/// merge on top of these schema defaults via `SpectraConfig`.
///
/// # Examples
///
/// ```ignore
/// use spectra::spectra_schema;
///
/// spectra_schema! {
///     RequestLog {
///         store: "default",
///         table: "request_log",
///         version: "0.1.0",
///         retention_days: 30,
///         description: "Structured request events",
///         level: Debug,
///         default_sample_rate: 0.25,
///         fields: [
///             message: {
///                 r#type: String,
///                 classification: { pii: false, safe_for_console: true },
///             },
///             duration_ms: {
///                 r#type: i64,
///                 classification: { pii: false, safe_for_console: true },
///             },
///             user_email: {
///                 r#type: String,
///                 classification: { pii: true, safe_for_console: false, purpose: "support" },
///             },
///         ],
///     }
/// }
///
/// // RequestLogLogger::log(…); RequestLogPayload / REQUEST_LOG_TOPIC for transport
/// ```
///
/// A table in the warehouse, with a subject, keys and relations:
///
/// ```ignore
/// use spectra::spectra_schema;
///
/// spectra_schema! {
///     CheckoutEvent {
///         store: "default",
///         table: "checkout_event",
///         version: "0.2.0",
///         description: "One row per checkout attempt, with its outcome",
///         retention_days: 30,
///         subject: { field: account_id, kind: "account" },
///         warehouse: { keep_days: 400 },
///         fields: [
///             account_id: {
///                 r#type: String,
///                 classification: { key: pseudonymous, pii: false, safe_for_console: true },
///             },
///             order_id: {
///                 r#type: String,
///                 classification: { key: id, pii: false, safe_for_console: true },
///             },
///             customer_name: {
///                 r#type: String,
///                 classification: { pii: true, safe_for_console: false, purpose: "fraud review" },
///             },
///             amount_cents: { r#type: i64, classification: { pii: false, safe_for_console: true } },
///         ],
///         relations: [
///             account: { field: account_id, references: accounts_export.account_id, kind: as_of },
///             payment: { field: order_id, references: payment_event.order_id, kind: window },
///         ],
///     }
/// }
/// ```
#[proc_macro]
pub fn spectra_schema(input: TokenStream) -> TokenStream {
    codegen::schema::expand(input)
}

/// Declare a metric family schema.
///
/// Expands to inventory registration, `*Recorder`, and a transport `*Payload` / `*_TOPIC` pair.
///
/// # DSL fields
///
/// | Field | Required | Description |
/// |-------|----------|-------------|
/// | `store` | yes | Logical store name for routing |
/// | `name` | yes | Metric family name (registry key) |
/// | `version` | yes | Schema version string |
/// | `description` | no | Human-readable summary |
/// | `level` | no | Emit verbosity: `Error`, `Warn`, `Info` (default), `Debug`, or `Trace` |
/// | `default_sample_rate` | no | Keep probability `0.0`–`1.0` (default `1.0`); multiplied by the global sample rate |
/// | `coalesce_ms` | no | Gauge coalescing window in milliseconds (ignored for plain counters) |
/// | `retention_days` | no | Days to keep points, 1 to 90 (default 30) |
/// | `labels` | no | Label names with a `classification` (`pii`, `safe_for_console`), listed in the schema catalog |
///
/// A label can't be `pii: true` (compile error): counters have no subject to delete by, so
/// personal values belong in a `spectra_schema!` table. `subject`, `warehouse` and `relations`
/// are event-only; a metric that needs long history declares a rollup table.
///
/// Metrics are pruned store-wide: `RetentionConfig::from_schemas` keeps points for the
/// longest `retention_days` any metric declares.
///
/// Runtime overrides (`SPECTRA_LEVEL`, `SPECTRA_SAMPLE_RATE`, `SPECTRA_SAMPLE_<NAME>`, TOML)
/// merge on top of these schema defaults via `SpectraConfig`.
///
/// # Examples
///
/// ```ignore
/// use spectra::spectra_metric;
///
/// // Sampled debug counter — most emits dropped before the sink/persist path.
/// spectra_metric! {
///     CacheHits {
///         store: "default",
///         name: "cache_hits",
///         version: "0.1.0",
///         retention_days: 30,
///         description: "Counter for cache hit events",
///         level: Debug,
///         default_sample_rate: 0.1,
///     }
/// }
///
/// // Gauge with coalescing — rapid updates within the window may merge.
/// spectra_metric! {
///     QueueDepth {
///         store: "default",
///         name: "queue_depth",
///         version: "0.1.0",
///         retention_days: 30,
///         description: "In-flight queue depth",
///         level: Info,
///         coalesce_ms: 50,
///     }
/// }
///
/// // CacheHitsRecorder::record(delta, labels); CacheHitsPayload for transport
/// ```
#[proc_macro]
pub fn spectra_metric(input: TokenStream) -> TokenStream {
    codegen::metric::expand(input)
}
