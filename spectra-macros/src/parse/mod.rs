//! Parsing for the `spectra_schema!` and `spectra_metric!` DSL.
//!
//! Each `Parse` impl reads the tokens into a spec, then runs [`rules`] so every privacy and
//! range rule fails the build with a span on the offending token.

mod event;
mod field;
mod metric;
mod rules;
mod tier;

use proc_macro2::Span;
use syn::Ident;

/// Days an event table or metric keeps data when its schema leaves `retention_days` out.
pub const DEFAULT_RETENTION_DAYS: u32 = 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpectraLevelSpec {
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

impl SpectraLevelSpec {
    pub fn from_ident(ident: &Ident) -> syn::Result<Self> {
        match ident.to_string().as_str() {
            "Error" => Ok(Self::Error),
            "Warn" => Ok(Self::Warn),
            "Info" => Ok(Self::Info),
            "Debug" => Ok(Self::Debug),
            "Trace" => Ok(Self::Trace),
            other => Err(syn::Error::new(
                ident.span(),
                format!(
                    "unknown Spectra level `{other}`; expected Error, Warn, Info, Debug, or Trace"
                ),
            )),
        }
    }
}

/// `key:` in a field classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyKindSpec {
    Id,
    Pseudonymous,
    Code,
}

impl KeyKindSpec {
    fn from_ident(ident: &Ident) -> syn::Result<Self> {
        match ident.to_string().as_str() {
            "id" => Ok(Self::Id),
            "pseudonymous" => Ok(Self::Pseudonymous),
            "code" => Ok(Self::Code),
            other => Err(syn::Error::new(
                ident.span(),
                format!("unknown key kind `{other}`; expected id, pseudonymous, or code"),
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Id => "id",
            Self::Pseudonymous => "pseudonymous",
            Self::Code => "code",
        }
    }
}

/// `kind:` on a relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationKindSpec {
    Inner,
    Left,
    Window,
    AsOf,
}

impl RelationKindSpec {
    fn from_ident(ident: &Ident) -> syn::Result<Self> {
        match ident.to_string().as_str() {
            "inner" => Ok(Self::Inner),
            "left" => Ok(Self::Left),
            "window" => Ok(Self::Window),
            "as_of" => Ok(Self::AsOf),
            other => Err(syn::Error::new(
                ident.span(),
                format!("unknown relation kind `{other}`; expected inner, left, window, or as_of"),
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct FieldSpec {
    pub name: String,
    pub span: Span,
    pub rust_type: String,
    pub pii: bool,
    pub safe_for_console: bool,
    pub retention_days: Option<u32>,
    pub key: Option<KeyKindSpec>,
    pub purpose: Option<String>,
}

/// `subject: { field, kind }`.
#[derive(Debug, Clone)]
pub struct SubjectSpec {
    pub field: Ident,
    pub kind: String,
}

/// One entry of `relations: [...]`.
#[derive(Debug, Clone)]
pub struct RelationSpec {
    pub name: Ident,
    pub field: Ident,
    pub target_table: String,
    pub target_field: Ident,
    pub kind: RelationKindSpec,
}

/// A value and the span of the literal it came from, for range errors.
#[derive(Debug, Clone, Copy)]
pub struct Spanned<T> {
    pub value: T,
    pub span: Span,
}

#[derive(Debug, Clone)]
pub struct EventSchemaSpec {
    pub schema_name: String,
    pub span: Span,
    pub table: String,
    pub store: Option<String>,
    pub version: String,
    pub description: Option<String>,
    pub level: Option<SpectraLevelSpec>,
    pub default_sample_rate: Option<f64>,
    pub retention_days: Option<Spanned<u32>>,
    pub subject: Option<SubjectSpec>,
    pub warehouse_keep_days: Option<Spanned<u32>>,
    pub relations: Vec<RelationSpec>,
    pub fields: Vec<FieldSpec>,
}

impl EventSchemaSpec {
    /// Table-level retention with the default applied.
    pub fn retention(&self) -> u32 {
        self.retention_days
            .map_or(DEFAULT_RETENTION_DAYS, |d| d.value)
    }

    /// Days a row is actually kept: the shortest of the table's and every field's retention.
    pub fn effective_retention(&self) -> u32 {
        self.fields
            .iter()
            .filter_map(|f| f.retention_days)
            .fold(self.retention(), u32::min)
    }
}

#[derive(Debug, Clone)]
pub struct MetricSchemaSpec {
    pub schema_name: String,
    pub name: String,
    pub store: Option<String>,
    pub version: String,
    pub description: Option<String>,
    pub level: Option<SpectraLevelSpec>,
    pub default_sample_rate: Option<f64>,
    pub coalesce_ms: Option<u64>,
    pub retention_days: Option<Spanned<u32>>,
    pub labels: Vec<FieldSpec>,
}

impl MetricSchemaSpec {
    /// Retention with the default applied.
    pub fn retention(&self) -> u32 {
        self.retention_days
            .map_or(DEFAULT_RETENTION_DAYS, |d| d.value)
    }
}

/// Parses an integer literal into a spanned `u32`.
fn spanned_u32(input: syn::parse::ParseStream) -> syn::Result<Spanned<u32>> {
    let lit: syn::LitInt = input.parse()?;
    Ok(Spanned {
        value: lit.base10_parse::<u32>()?,
        span: lit.span(),
    })
}

/// Consumes a trailing comma when there is one.
fn skip_comma(input: syn::parse::ParseStream) -> syn::Result<()> {
    if input.peek(syn::Token![,]) {
        input.parse::<syn::Token![,]>()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
