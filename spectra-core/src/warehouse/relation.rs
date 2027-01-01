//! Relations between tables, key kinds, and the catalog a warehouse plan is checked against.
//!
//! A [`WarehouseCatalog`] is the validator's view of the schema registry: which tables exist,
//! which tier each is in, their fields and keys, their subject, and the relations declared on
//! them. Plans may only name what the catalog holds.
//!
//! # Examples
//!
//! ```
//! use spectra_core::warehouse::relation::{
//!     CatalogTable, KeyKind, Relation, RelationKind, ValueType, WarehouseCatalog,
//! };
//!
//! let catalog = WarehouseCatalog::new(true)
//!     .with_table(
//!         CatalogTable::events("checkout_event")
//!             .in_warehouse()
//!             .key("account_id", ValueType::String, KeyKind::Pseudonymous)
//!             .subject("account_id", "account")
//!             .relation(Relation::new(
//!                 "account",
//!                 "checkout_event.account_id",
//!                 "accounts_export.account_id",
//!                 RelationKind::AsOf,
//!             )),
//!     )
//!     .with_table(
//!         CatalogTable::export("accounts_export")
//!             .key("account_id", ValueType::String, KeyKind::Pseudonymous)
//!             .field("plan", ValueType::String),
//!     );
//! assert!(catalog.relation("checkout_event", "account").is_some());
//! ```

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// What kind of key a field is. Joins and funnels only run on key fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyKind {
    /// An opaque, non-personal id.
    Id,
    /// An id that stands for a person but isn't their name, email or other direct identifier.
    Pseudonymous,
    /// A short non-personal value from a fixed set, such as a region or currency.
    Code,
}

/// The join a relation defaults to in the builder. A query may pick any kind the tables allow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RelationKind {
    /// Inner join.
    Inner,
    /// Left join.
    Left,
    /// Rows of the target within a time window of each row.
    Window,
    /// The target row valid at each row's time.
    AsOf,
}

/// A named reference from one table's key field to another table's key field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Relation {
    /// Relation name, unique per `from_table`.
    pub name: String,
    /// Table that declares the relation.
    pub from_table: String,
    /// Key field on `from_table`.
    pub field: String,
    /// Table the relation points at.
    pub target_table: String,
    /// Key field on `target_table`.
    pub target_field: String,
    /// Default join kind.
    pub kind: RelationKind,
}

impl Relation {
    /// Creates a relation from `"table.field"` to `"table.field"`.
    ///
    /// A side without a dot is taken as a table with an empty field name.
    #[must_use]
    pub fn new(name: &str, from: &str, to: &str, kind: RelationKind) -> Self {
        let split = |s: &str| match s.split_once('.') {
            Some((t, f)) => (t.to_string(), f.to_string()),
            None => (s.to_string(), String::new()),
        };
        let (from_table, field) = split(from);
        let (target_table, target_field) = split(to);
        Self {
            name: name.to_string(),
            from_table,
            field,
            target_table,
            target_field,
            kind,
        }
    }
}

/// Value type of a field, as far as plan filters and measures care.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ValueType {
    /// Text.
    String,
    /// Whole number.
    Int,
    /// Floating-point number.
    Float,
    /// True or false.
    Bool,
    /// A UTC timestamp.
    Timestamp,
}

impl ValueType {
    /// Maps a registered Rust type name (`"i64"`, `"Option<String>"`, …) to a value type.
    #[must_use]
    pub fn from_rust_type(rust_type: &str) -> Option<Self> {
        let t = rust_type.trim();
        let t = t
            .strip_prefix("Option<")
            .and_then(|s| s.strip_suffix('>'))
            .unwrap_or(t)
            .trim();
        match t {
            "String" | "&str" | "str" | "&'static str" => Some(Self::String),
            "i8" | "i16" | "i32" | "i64" | "u8" | "u16" | "u32" | "u64" | "usize" | "isize" => {
                Some(Self::Int)
            }
            "f32" | "f64" => Some(Self::Float),
            "bool" => Some(Self::Bool),
            _ if t.contains("DateTime") => Some(Self::Timestamp),
            _ => None,
        }
    }

    /// True for `Int` and `Float`.
    #[must_use]
    pub fn is_numeric(self) -> bool {
        matches!(self, Self::Int | Self::Float)
    }
}

/// One field of a catalog table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogField {
    /// Field name.
    pub name: String,
    /// Value type.
    pub value_type: ValueType,
    /// Key kind, when the field is a key.
    pub key: Option<KeyKind>,
    /// Whether the field holds personal data.
    pub pii: bool,
}

/// The field that says which person (or account) a row is about.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Subject {
    /// Key field holding the subject id.
    pub field: String,
    /// Subject kind, such as `"account"` or `"user"`. Funnel steps must share it.
    pub kind: String,
}

/// Which tiers a table is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableTier {
    /// A counter, gauge or histogram family: counters tier only.
    Counter,
    /// An event table with no `warehouse` block.
    EventsOnly,
    /// An event table or export table with sealed daily shards.
    Warehouse,
}

/// One table as the plan validator sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogTable {
    /// Logical table name.
    pub name: String,
    /// Tier the table is in.
    pub tier: TableTier,
    /// Declared fields (not counting `ts` and `valid_from`).
    pub fields: Vec<CatalogField>,
    /// Subject field and kind, when declared.
    pub subject: Option<Subject>,
    /// True for event tables: rows have an event time `ts`.
    pub has_ts: bool,
    /// True for export tables: rows have `valid_from`, the time the row's values took effect.
    pub has_valid_from: bool,
    /// Relations declared on this table.
    pub relations: Vec<Relation>,
}

impl CatalogTable {
    /// An events-only event table (rows have `ts`).
    #[must_use]
    pub fn events(name: &str) -> Self {
        Self {
            name: name.to_string(),
            tier: TableTier::EventsOnly,
            fields: Vec::new(),
            subject: None,
            has_ts: true,
            has_valid_from: false,
            relations: Vec::new(),
        }
    }

    /// An export table in the warehouse (rows have `valid_from`, no `ts`).
    #[must_use]
    pub fn export(name: &str) -> Self {
        Self {
            tier: TableTier::Warehouse,
            has_ts: false,
            has_valid_from: true,
            ..Self::events(name)
        }
    }

    /// A counter family.
    #[must_use]
    pub fn counter(name: &str) -> Self {
        Self {
            tier: TableTier::Counter,
            has_ts: false,
            ..Self::events(name)
        }
    }

    /// Puts the table in the warehouse.
    #[must_use]
    pub fn in_warehouse(mut self) -> Self {
        self.tier = TableTier::Warehouse;
        self
    }

    /// Adds a plain, non-personal field.
    #[must_use]
    pub fn field(mut self, name: &str, value_type: ValueType) -> Self {
        self.fields.push(CatalogField {
            name: name.to_string(),
            value_type,
            key: None,
            pii: false,
        });
        self
    }

    /// Adds a personal field.
    #[must_use]
    pub fn pii_field(mut self, name: &str, value_type: ValueType) -> Self {
        self.fields.push(CatalogField {
            name: name.to_string(),
            value_type,
            key: None,
            pii: true,
        });
        self
    }

    /// Adds a key field.
    #[must_use]
    pub fn key(mut self, name: &str, value_type: ValueType, kind: KeyKind) -> Self {
        self.fields.push(CatalogField {
            name: name.to_string(),
            value_type,
            key: Some(kind),
            pii: false,
        });
        self
    }

    /// Declares the subject field and kind.
    #[must_use]
    pub fn subject(mut self, field: &str, kind: &str) -> Self {
        self.subject = Some(Subject {
            field: field.to_string(),
            kind: kind.to_string(),
        });
        self
    }

    /// Declares a relation on this table.
    #[must_use]
    pub fn relation(mut self, relation: Relation) -> Self {
        self.relations.push(relation);
        self
    }

    /// Looks up a declared field.
    #[must_use]
    pub fn field_named(&self, name: &str) -> Option<&CatalogField> {
        self.fields.iter().find(|f| f.name == name)
    }

    /// Value type of a field, including the implicit `ts` and `valid_from` columns.
    #[must_use]
    pub fn value_type(&self, name: &str) -> Option<ValueType> {
        match name {
            "ts" if self.has_ts => Some(ValueType::Timestamp),
            "valid_from" if self.has_valid_from => Some(ValueType::Timestamp),
            _ => self.field_named(name).map(|f| f.value_type),
        }
    }
}

/// The tables and relations a warehouse plan may name.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WarehouseCatalog {
    /// Whether the host has a warehouse backend at all.
    pub warehouse_enabled: bool,
    tables: BTreeMap<String, CatalogTable>,
}

impl WarehouseCatalog {
    /// An empty catalog; `warehouse_enabled` says whether the host has a warehouse.
    #[must_use]
    pub fn new(warehouse_enabled: bool) -> Self {
        Self {
            warehouse_enabled,
            tables: BTreeMap::new(),
        }
    }

    /// Adds (or replaces) a table.
    #[must_use]
    pub fn with_table(mut self, table: CatalogTable) -> Self {
        self.insert(table);
        self
    }

    /// Adds (or replaces) a table in place.
    pub fn insert(&mut self, table: CatalogTable) {
        self.tables.insert(table.name.clone(), table);
    }

    /// Looks up a table.
    #[must_use]
    pub fn table(&self, name: &str) -> Option<&CatalogTable> {
        self.tables.get(name)
    }

    /// Every table, sorted by name.
    pub fn tables(&self) -> impl Iterator<Item = &CatalogTable> {
        self.tables.values()
    }

    /// Looks up relation `name` declared on `from_table`.
    #[must_use]
    pub fn relation(&self, from_table: &str, name: &str) -> Option<&Relation> {
        self.table(from_table)?
            .relations
            .iter()
            .find(|r| r.name == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rust_types_map_to_value_types() {
        assert_eq!(ValueType::from_rust_type("i64"), Some(ValueType::Int));
        assert_eq!(
            ValueType::from_rust_type("Option<String>"),
            Some(ValueType::String)
        );
        assert_eq!(ValueType::from_rust_type("f64"), Some(ValueType::Float));
        assert_eq!(ValueType::from_rust_type("bool"), Some(ValueType::Bool));
        assert_eq!(
            ValueType::from_rust_type("chrono::DateTime<Utc>"),
            Some(ValueType::Timestamp)
        );
        assert_eq!(ValueType::from_rust_type("Vec<u8>"), None);
    }

    #[test]
    fn implicit_columns_follow_table_kind() {
        let ev = CatalogTable::events("e");
        let ex = CatalogTable::export("x");
        assert_eq!(ev.value_type("ts"), Some(ValueType::Timestamp));
        assert_eq!(ev.value_type("valid_from"), None);
        assert_eq!(ex.value_type("ts"), None);
        assert_eq!(ex.value_type("valid_from"), Some(ValueType::Timestamp));
    }

    #[test]
    fn relation_new_splits_dotted_names() {
        let r = Relation::new("p", "a.x", "b.y", RelationKind::Left);
        assert_eq!(
            (
                r.from_table.as_str(),
                r.field.as_str(),
                r.target_table.as_str(),
                r.target_field.as_str()
            ),
            ("a", "x", "b", "y")
        );
    }
}
