//! Schema registry for compile-time registered Spectra event and metric metadata.

use std::collections::BTreeSet;
use std::sync::OnceLock;

use quark::inventory;

use crate::classification::FieldClassification;
use crate::warehouse::relation::{
    CatalogField, CatalogTable, KeyKind, Relation, RelationError, Subject, ValueType,
    WarehouseCatalog,
};

/// Verbosity / sampling tier for a Spectra schema (more verbose = greater ordinal).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum SpectraLevel {
    /// Error-tier emits (always on).
    Error,
    /// Warning-tier emits (always on).
    Warn,
    /// Informational emits.
    #[default]
    Info,
    /// Debug-tier emits.
    Debug,
    /// Trace-tier emits.
    Trace,
}

impl SpectraLevel {
    /// Parse `SPECTRA_LEVEL` / DSL values (`error`, `warn`, `info`, `debug`, `trace`).
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "error" => Some(Self::Error),
            "warn" | "warning" => Some(Self::Warn),
            "info" => Some(Self::Info),
            "debug" => Some(Self::Debug),
            "trace" => Some(Self::Trace),
            _ => None,
        }
    }

    /// True for tiers that must never be level-gated or statistically sampled away.
    pub fn is_always_on(self) -> bool {
        matches!(self, Self::Error | Self::Warn)
    }
}

/// Event vs metric schema registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoggingKind {
    /// Structured event table schema.
    Event,
    /// Metric family schema.
    Metric,
}

/// Field metadata for registry / UI (macros populate this).
#[derive(Debug, Clone)]
pub struct SchemaFieldMetadata {
    /// Field name.
    pub name: String,
    /// Rust type name as registered.
    pub rust_type: String,
    /// GDPR-oriented classification metadata.
    pub classification: FieldClassification,
}

/// Runtime metadata for a Spectra schema (event table or metric family).
#[derive(Debug, Clone)]
pub struct SchemaMetadata {
    /// Table or metric name (registry key).
    pub table_or_metric: String,
    /// Logical store name from the schema DSL (`store:` field); used for registry grouping and routing.
    pub store: String,
    /// Schema version string.
    pub version: String,
    /// Optional human-readable description.
    pub description: Option<String>,
    /// Whether this schema is an event table or metric family.
    pub logging_kind: LoggingKind,
    /// Registered field metadata.
    pub fields: Vec<SchemaFieldMetadata>,
    /// Compile-time default verbosity tier (see [`SpectraLevel`]).
    pub default_level: SpectraLevel,
    /// `1.0` = always emit when level passes; `0.0` = never (except forced errors/warns).
    pub default_sample_rate: f64,
    /// Gauges only: minimum interval between emits (last-write-wins coalesce window).
    pub gauge_coalesce_ms: Option<u64>,
    /// Days to keep rows (events) or points (metrics), from the schema's `retention_days:`.
    /// The macros always fill it, with 30 when the schema leaves it out.
    /// See [`Self::effective_retention_days`] for how field-level values combine with it.
    pub retention_days: Option<u32>,
    /// Events only: the key field naming the person or account each row is about, from the
    /// schema's `subject:`. Deletion and funnels use it.
    pub subject: Option<Subject>,
    /// Events only: days of sealed warehouse shards to keep, from `warehouse: { keep_days }`.
    /// `Some` puts the table in the warehouse.
    pub warehouse_keep_days: Option<u32>,
    /// Events only: relations this table declares, from `relations:`.
    pub relations: Vec<Relation>,
}

impl Default for SchemaMetadata {
    fn default() -> Self {
        Self {
            table_or_metric: String::new(),
            store: "default".to_string(),
            version: String::new(),
            description: None,
            logging_kind: LoggingKind::Metric,
            fields: Vec::new(),
            default_level: SpectraLevel::Info,
            default_sample_rate: 1.0,
            gauge_coalesce_ms: None,
            retention_days: None,
            subject: None,
            warehouse_keep_days: None,
            relations: Vec::new(),
        }
    }
}

impl SchemaMetadata {
    /// Returns the table or metric name.
    pub fn table_name(&self) -> &str {
        &self.table_or_metric
    }

    /// Days to keep this table's rows, as declared in the schema.
    ///
    /// Takes the shortest of the table-level `retention_days` and every field's
    /// `classification.retention_days`: a prune deletes whole rows, so the strictest field
    /// decides when a row goes. `None` when the schema declares no retention.
    ///
    /// # Examples
    ///
    /// ```
    /// use spectra_core::{FieldClassification, SchemaFieldMetadata, SchemaMetadata};
    ///
    /// let field = |name: &str, days| SchemaFieldMetadata {
    ///     name: name.to_string(),
    ///     rust_type: "String".to_string(),
    ///     classification: FieldClassification {
    ///         pii: false,
    ///         safe_for_console: true,
    ///         retention_days: days,
    ///         purpose: None,
    ///         key: None,
    ///     },
    /// };
    /// let schema = SchemaMetadata {
    ///     retention_days: Some(90),
    ///     fields: vec![field("email", Some(30)), field("region", None)],
    ///     ..SchemaMetadata::default()
    /// };
    /// assert_eq!(schema.effective_retention_days(), Some(30));
    /// assert_eq!(SchemaMetadata::default().effective_retention_days(), None);
    /// ```
    #[must_use]
    pub fn effective_retention_days(&self) -> Option<u32> {
        self.fields
            .iter()
            .filter_map(|f| f.classification.retention_days)
            .chain(self.retention_days)
            .min()
    }
}

impl SchemaMetadata {
    /// Key fields and their kinds, in declaration order.
    pub fn keys(&self) -> impl Iterator<Item = (&str, KeyKind)> {
        self.fields
            .iter()
            .filter_map(|f| f.classification.key.map(|k| (f.name.as_str(), k)))
    }

    /// True when any field is classified `pii`.
    #[must_use]
    pub fn is_personal(&self) -> bool {
        self.fields.iter().any(|f| f.classification.pii)
    }

    /// True for an event table with a `warehouse` block.
    #[must_use]
    pub fn in_warehouse(&self) -> bool {
        self.logging_kind == LoggingKind::Event && self.warehouse_keep_days.is_some()
    }

    /// This schema as the warehouse plan validator sees it: tier, typed fields with their
    /// keys, subject and relations. A field whose type has no [`ValueType`] is left out.
    #[must_use]
    pub fn catalog_table(&self) -> CatalogTable {
        let mut table = match self.logging_kind {
            LoggingKind::Metric => CatalogTable::counter(&self.table_or_metric),
            LoggingKind::Event if self.in_warehouse() => {
                CatalogTable::events(&self.table_or_metric).in_warehouse()
            }
            LoggingKind::Event => CatalogTable::events(&self.table_or_metric),
        };
        table.fields = self
            .fields
            .iter()
            .filter_map(|f| {
                Some(CatalogField {
                    name: f.name.clone(),
                    value_type: ValueType::from_rust_type(&f.rust_type)?,
                    key: f.classification.key,
                    pii: f.classification.pii,
                })
            })
            .collect();
        table.subject.clone_from(&self.subject);
        table.relations.clone_from(&self.relations);
        table
    }
}

impl quark::Registrable for SchemaMetadata {
    fn registry_key(&self) -> &str {
        &self.table_or_metric
    }
}

/// Function-pointer wrapper collected by `inventory`.
pub struct SchemaMetadataInit(pub fn() -> SchemaMetadata);

inventory::collect!(SchemaMetadataInit);

/// Registry of metric and event schema metadata linked into the current binary.
///
/// [`global`](Self::global) lazily discovers every `spectra_schema!` and `spectra_metric!`
/// registration submitted through `inventory`. Schema modules must be compiled into the binary
/// (linked with `mod`); declaring macros alone in unlinked files does not register them.
///
/// # Examples
///
/// ```
/// use spectra_core::SchemaRegistry;
///
/// let registry = SchemaRegistry::global();
/// for name in registry.list_schemas() {
///     let schema = registry.get_schema(name).expect("listed schema");
///     println!("{} uses store {}", schema.table_name(), schema.store);
/// }
///
/// // "default" is always available even when this binary declares no schemas.
/// assert!(registry.distinct_store_names().iter().any(|name| name == "default"));
/// ```
#[derive(Debug)]
pub struct SchemaRegistry {
    inner: quark::Registry<SchemaMetadata>,
}

impl SchemaRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self {
            inner: quark::Registry::new(),
        }
    }

    /// Populate from all `inventory::submit!`-ed [`SchemaMetadataInit`] items.
    pub fn auto_discover() -> Self {
        let mut registry = Self::new();
        for init in inventory::iter::<SchemaMetadataInit> {
            let metadata = (init.0)();
            registry.register(Box::leak(Box::new(metadata)));
        }
        for error in registry.relation_errors() {
            // Export targets register later, with the warehouse; only report what can't heal.
            if !matches!(error, RelationError::UnknownTable { .. }) {
                tracing::warn!(kind = error.kind(), %error, "spectra registry: broken relation");
            }
        }
        registry
    }

    /// Installs a custom registry as the process-global instance (call once).
    ///
    /// Panics if called more than once. Prefer letting [`Self::global`] auto-discover
    /// schemas unless the host needs a custom registry.
    pub fn set_global(registry: SchemaRegistry) {
        // Process invariant: double install indicates a host boot bug.
        #[allow(clippy::expect_used)]
        GLOBAL_REGISTRY
            .set(registry)
            .expect("SchemaRegistry::set_global called more than once");
    }

    /// Returns the process-global registry, auto-discovering on first access.
    pub fn global() -> &'static Self {
        GLOBAL_REGISTRY.get_or_init(Self::auto_discover)
    }

    /// Registers a leaked schema metadata entry.
    pub fn register(&mut self, metadata: &'static SchemaMetadata) {
        self.inner.register(metadata);
    }

    /// Looks up schema metadata by table or metric name.
    pub fn get_schema(&self, table_or_metric: &str) -> Option<&'static SchemaMetadata> {
        self.inner.get(table_or_metric)
    }

    /// Lists all registered table and metric names.
    pub fn list_schemas(&self) -> Vec<&str> {
        self.inner.list()
    }

    /// Returns whether a schema is registered.
    pub fn has_schema(&self, table_or_metric: &str) -> bool {
        self.inner.get(table_or_metric).is_some()
    }

    /// Every schema as a [`WarehouseCatalog`] table, for the warehouse plan validator.
    ///
    /// Export tables aren't schemas; add them with [`WarehouseCatalog::insert`].
    #[must_use]
    pub fn warehouse_catalog(&self, warehouse_enabled: bool) -> WarehouseCatalog {
        let mut catalog = WarehouseCatalog::new(warehouse_enabled);
        for name in self.list_schemas() {
            if let Some(meta) = self.get_schema(name) {
                catalog.insert(meta.catalog_table());
            }
        }
        catalog
    }

    /// Every relation declared by a registered schema, sorted by table then name.
    #[must_use]
    pub fn relations(&self) -> Vec<&'static Relation> {
        let mut out: Vec<&'static Relation> = self
            .list_schemas()
            .into_iter()
            .filter_map(|name| self.get_schema(name))
            .flat_map(|meta| meta.relations.iter())
            .collect();
        out.sort_by(|a, b| (&a.from_table, &a.name).cmp(&(&b.from_table, &b.name)));
        out
    }

    /// Relations whose ends don't line up across registered schemas (see
    /// [`WarehouseCatalog::relation_errors`]).
    ///
    /// A target that isn't a schema comes back as [`RelationError::UnknownTable`]; that is
    /// expected for relations to Valence export tables until the host adds them to a catalog.
    #[must_use]
    pub fn relation_errors(&self) -> Vec<RelationError> {
        self.warehouse_catalog(true).relation_errors()
    }

    /// Distinct `store` names from all registered schemas, always including `"default"`.
    pub fn distinct_store_names(&self) -> Vec<String> {
        let mut names: BTreeSet<String> = BTreeSet::new();
        names.insert("default".to_string());
        for name in self.list_schemas() {
            if let Some(meta) = self.get_schema(name) {
                if !meta.store.is_empty() {
                    names.insert(meta.store.clone());
                }
            }
        }
        names.into_iter().collect()
    }
}

static GLOBAL_REGISTRY: OnceLock<SchemaRegistry> = OnceLock::new();

/// Distinct Spectra store names from schema inventory (always includes `"default"`).
pub fn collect_distinct_spectra_store_names() -> Vec<String> {
    SchemaRegistry::global().distinct_store_names()
}

impl Default for SchemaRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl std::ops::Deref for SchemaRegistry {
    type Target = quark::Registry<SchemaMetadata>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_empty_when_no_submissions_in_test_crate() {
        let reg = SchemaRegistry::new();
        assert_eq!(reg.list_schemas(), Vec::<&str>::new());
    }

    fn schema(table: &str, store: &str) -> &'static SchemaMetadata {
        Box::leak(Box::new(SchemaMetadata {
            table_or_metric: table.to_string(),
            store: store.to_string(),
            ..Default::default()
        }))
    }

    #[test]
    fn distinct_store_names_sorted_deduped_with_default_happy() {
        let mut reg = SchemaRegistry::new();
        reg.register(schema("t_b", "b"));
        reg.register(schema("t_a1", "a"));
        reg.register(schema("t_a2", "a"));
        assert_eq!(reg.distinct_store_names(), vec!["a", "b", "default"]);
    }

    #[test]
    fn distinct_store_names_empty_registry_is_default_only_sad() {
        let reg = SchemaRegistry::new();
        assert_eq!(reg.distinct_store_names(), vec!["default"]);
    }

    #[test]
    fn distinct_store_names_skips_empty_store_sad() {
        let mut reg = SchemaRegistry::new();
        reg.register(schema("t_blank", ""));
        assert_eq!(reg.distinct_store_names(), vec!["default"]);
    }

    #[test]
    fn collect_distinct_spectra_store_names_matches_global_registry() {
        let names = collect_distinct_spectra_store_names();
        assert_eq!(names, SchemaRegistry::global().distinct_store_names());
        assert!(names.iter().any(|n| n == "default"));
    }

    fn key_field(
        name: &str,
        rust_type: &str,
        key: Option<KeyKind>,
        pii: bool,
    ) -> SchemaFieldMetadata {
        SchemaFieldMetadata {
            name: name.to_string(),
            rust_type: rust_type.to_string(),
            classification: FieldClassification {
                pii,
                key,
                ..FieldClassification::default()
            },
        }
    }

    fn event(
        table: &str,
        fields: Vec<SchemaFieldMetadata>,
        relations: Vec<Relation>,
    ) -> &'static SchemaMetadata {
        Box::leak(Box::new(SchemaMetadata {
            table_or_metric: table.to_string(),
            logging_kind: LoggingKind::Event,
            fields,
            relations,
            ..Default::default()
        }))
    }

    #[test]
    fn catalog_table_maps_keys_subject_and_tier_happy() {
        let meta = SchemaMetadata {
            table_or_metric: "checkout_event".to_string(),
            logging_kind: LoggingKind::Event,
            fields: vec![
                key_field("account_id", "String", Some(KeyKind::Pseudonymous), false),
                key_field("amount", "i64", None, false),
                key_field("name", "String", None, true),
                key_field("blob", "Vec<u8>", None, false),
            ],
            subject: Some(Subject {
                field: "account_id".to_string(),
                kind: "account".to_string(),
            }),
            warehouse_keep_days: Some(400),
            ..Default::default()
        };
        assert!(meta.in_warehouse() && meta.is_personal());
        assert_eq!(
            meta.keys().collect::<Vec<_>>(),
            vec![("account_id", KeyKind::Pseudonymous)]
        );
        let table = meta.catalog_table();
        assert_eq!(table.tier, crate::warehouse::relation::TableTier::Warehouse);
        assert_eq!(table.fields.len(), 3);
        assert_eq!(
            table.field_named("account_id").and_then(|f| f.key),
            Some(KeyKind::Pseudonymous)
        );
        assert!(table.field_named("name").is_some_and(|f| f.pii));
        assert_eq!(
            table.subject.as_ref().map(|s| s.kind.as_str()),
            Some("account")
        );
    }

    #[test]
    fn catalog_table_events_only_and_counter_sad() {
        let ev = SchemaMetadata {
            logging_kind: LoggingKind::Event,
            ..Default::default()
        };
        assert_eq!(
            ev.catalog_table().tier,
            crate::warehouse::relation::TableTier::EventsOnly
        );
        let metric = SchemaMetadata {
            warehouse_keep_days: Some(400),
            ..Default::default()
        };
        assert!(!metric.in_warehouse());
        assert_eq!(
            metric.catalog_table().tier,
            crate::warehouse::relation::TableTier::Counter
        );
    }

    #[test]
    fn registry_relations_and_errors_happy_and_sad() {
        use crate::warehouse::relation::RelationKind;
        let mut reg = SchemaRegistry::new();
        reg.register(event(
            "a",
            vec![key_field("k", "String", Some(KeyKind::Id), false)],
            vec![
                Relation::new("to_b", "a.k", "b.k", RelationKind::Inner),
                Relation::new("to_c", "a.k", "c.k", RelationKind::Left),
            ],
        ));
        reg.register(event(
            "b",
            vec![key_field("k", "String", Some(KeyKind::Id), false)],
            vec![],
        ));
        reg.register(event(
            "c",
            vec![key_field("k", "i64", Some(KeyKind::Id), false)],
            vec![],
        ));
        let names: Vec<&str> = reg.relations().iter().map(|r| r.name.as_str()).collect();
        assert_eq!(names, vec!["to_b", "to_c"]);
        let errors = reg.relation_errors();
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].kind(), "type_mismatch");
        let catalog = reg.warehouse_catalog(false);
        assert!(!catalog.warehouse_enabled);
        assert!(catalog.relation("a", "to_b").is_some());
    }
}
