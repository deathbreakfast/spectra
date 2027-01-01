//! Compile-time rules for tiers, keys and personal data.
//!
//! Every rule that one schema can decide on its own is checked here, so a bad schema never
//! builds. A relation's target end usually lives in another table (often another crate, or a
//! Valence export), so matching kinds and types across tables is checked when the registry is
//! built; a relation back into the same table is checked here in full.

use proc_macro2::Span;

use super::{EventSchemaSpec, FieldSpec, KeyKindSpec, MetricSchemaSpec, DEFAULT_RETENTION_DAYS};

/// Events-tier retention bounds. The lower bound leaves the seal job a whole closed day.
pub const EVENT_RETENTION: (u32, u32) = (2, 90);
/// Metric retention bounds.
pub const METRIC_RETENTION: (u32, u32) = (1, 90);
/// Warehouse keep-window bounds.
pub const KEEP_DAYS: (u32, u32) = (30, 1_100);

/// Collects every rule failure so one build shows them all.
#[derive(Default)]
struct Errors(Option<syn::Error>);

impl Errors {
    fn push(&mut self, span: Span, message: impl std::fmt::Display) {
        let error = syn::Error::new(span, message);
        match &mut self.0 {
            Some(e) => e.combine(error),
            None => self.0 = Some(error),
        }
    }

    fn finish(self) -> syn::Result<()> {
        self.0.map_or(Ok(()), Err)
    }
}

fn check_range(errors: &mut Errors, what: &str, value: u32, span: Span, (lo, hi): (u32, u32)) {
    if !(lo..=hi).contains(&value) {
        errors.push(span, format!("`{what}` must be {lo} to {hi}; got {value}"));
    }
}

fn check_field_privacy(errors: &mut Errors, field: &FieldSpec) {
    if field.pii && field.key.is_some() {
        errors.push(
            field.span,
            format!(
                "`{}` is a key, and a key can't be `pii: true`; join on a pseudonymous id \
                 instead of a name or email",
                field.name
            ),
        );
    }
    if field.pii && field.purpose.is_none() {
        errors.push(
            field.span,
            format!(
                "`{}` is `pii: true` and needs a `purpose: \"...\"` saying why it's kept",
                field.name
            ),
        );
    }
}

pub(super) fn check_event(spec: &EventSchemaSpec) -> syn::Result<()> {
    let mut errors = Errors::default();

    if let Some(days) = spec.retention_days {
        check_range(
            &mut errors,
            "retention_days",
            days.value,
            days.span,
            EVENT_RETENTION,
        );
    }
    if let Some(keep) = spec.warehouse_keep_days {
        check_range(
            &mut errors,
            "warehouse.keep_days",
            keep.value,
            keep.span,
            KEEP_DAYS,
        );
    }
    for field in &spec.fields {
        check_field_privacy(&mut errors, field);
    }

    let field = |name: &str| spec.fields.iter().find(|f| f.name == name);

    if let Some(subject) = &spec.subject {
        let name = subject.field.to_string();
        match field(&name).map(|f| f.key) {
            None => errors.push(
                subject.field.span(),
                format!("subject field `{name}` is not a field of this table"),
            ),
            Some(None) => errors.push(
                subject.field.span(),
                format!("subject field `{name}` must be a `key: pseudonymous` or `key: id` field"),
            ),
            Some(Some(KeyKindSpec::Code)) => errors.push(
                subject.field.span(),
                format!(
                    "subject field `{name}` is a `code` key; a subject names a person or \
                     account, so use a `pseudonymous` or `id` key"
                ),
            ),
            Some(Some(_)) => {}
        }
    }

    let personal = spec.fields.iter().any(|f| f.pii);
    if personal && spec.subject.is_none() {
        let kept = spec.effective_retention();
        if spec.warehouse_keep_days.is_some() {
            errors.push(
                spec.span,
                "this table has `pii: true` fields and a `warehouse` block, so it needs \
                 `subject: { field, kind }` to delete a person's rows",
            );
        } else if kept > DEFAULT_RETENTION_DAYS {
            errors.push(
                spec.span,
                format!(
                    "this table has `pii: true` fields and keeps rows {kept} days, so it needs \
                     `subject: {{ field, kind }}` to delete a person's rows within \
                     {DEFAULT_RETENTION_DAYS} days"
                ),
            );
        }
    }

    let mut seen: Vec<String> = Vec::new();
    for relation in &spec.relations {
        let rname = relation.name.to_string();
        if seen.contains(&rname) {
            errors.push(
                relation.name.span(),
                format!("duplicate relation `{rname}`"),
            );
        }
        seen.push(rname.clone());

        let from_name = relation.field.to_string();
        let Some(from) = field(&from_name) else {
            errors.push(
                relation.field.span(),
                format!("relation `{rname}`: `{from_name}` is not a field of this table"),
            );
            continue;
        };
        let Some(from_kind) = from.key else {
            errors.push(
                relation.field.span(),
                format!(
                    "relation `{rname}`: `{from_name}` is not a key; relations join key fields \
                     (`key: id`, `pseudonymous` or `code`)"
                ),
            );
            continue;
        };
        if relation.target_table != spec.table {
            continue;
        }
        // A relation back into this table: both ends are known here.
        let to_name = relation.target_field.to_string();
        let span = relation.target_field.span();
        match field(&to_name) {
            None => errors.push(
                span,
                format!("relation `{rname}`: `{to_name}` is not a field of this table"),
            ),
            Some(to) => match to.key {
                None => errors.push(
                    span,
                    format!("relation `{rname}`: `{to_name}` is not a key"),
                ),
                Some(to_kind) if to_kind != from_kind => errors.push(
                    span,
                    format!(
                        "relation `{rname}` joins a `{}` key to a `{}` key; both ends must be \
                         the same kind",
                        from_kind.as_str(),
                        to_kind.as_str()
                    ),
                ),
                Some(_) if to.rust_type != from.rust_type => errors.push(
                    span,
                    format!(
                        "relation `{rname}` joins `{}` to `{}`; both ends must have the same type",
                        from.rust_type, to.rust_type
                    ),
                ),
                Some(_) => {}
            },
        }
    }

    errors.finish()
}

pub(super) fn check_metric(spec: &MetricSchemaSpec) -> syn::Result<()> {
    let mut errors = Errors::default();
    if let Some(days) = spec.retention_days {
        check_range(
            &mut errors,
            "retention_days",
            days.value,
            days.span,
            METRIC_RETENTION,
        );
    }
    for label in spec.labels.iter().filter(|l| l.pii) {
        errors.push(
            label.span,
            format!(
                "metric label `{}` can't be `pii: true`; counters are kept without a subject, \
                 so log personal values in a `spectra_schema!` table instead",
                label.name
            ),
        );
    }
    errors.finish()
}
