use super::{EventSchemaSpec, KeyKindSpec, MetricSchemaSpec, RelationKindSpec};

fn event(body: &str) -> syn::Result<EventSchemaSpec> {
    syn::parse_str(&format!(
        "T {{ store: \"default\", table: \"t\", version: \"0.1.0\", {body} }}"
    ))
}

fn metric(body: &str) -> syn::Result<MetricSchemaSpec> {
    syn::parse_str(&format!(
        "M {{ store: \"default\", name: \"m\", version: \"0.1.0\", {body} }}"
    ))
}

fn err(result: syn::Result<impl std::fmt::Debug>) -> String {
    result.expect_err("should be rejected").to_string()
}

const ACCOUNT: &str = "account_id: { r#type: String, \
    classification: { key: pseudonymous, pii: false, safe_for_console: true } }";
const NAME: &str = "name: { r#type: String, \
    classification: { pii: true, safe_for_console: false, purpose: \"fraud review\" } }";

#[test]
fn full_tier_schema_parses_happy() {
    let spec = event(&format!(
        "retention_days: 60, subject: {{ field: account_id, kind: \"account\" }}, \
         warehouse: {{ keep_days: 400 }}, fields: [{ACCOUNT}, {NAME}, \
         region: {{ classification: {{ key: code }} }}], \
         relations: [account: {{ field: account_id, references: accounts_export.account_id, \
         kind: as_of }}]"
    ))
    .expect("valid schema");
    assert_eq!(spec.retention(), 60);
    assert_eq!(spec.warehouse_keep_days.map(|k| k.value), Some(400));
    assert_eq!(
        spec.subject.as_ref().map(|s| s.kind.as_str()),
        Some("account")
    );
    assert_eq!(spec.fields[0].key, Some(KeyKindSpec::Pseudonymous));
    assert_eq!(spec.fields[1].purpose.as_deref(), Some("fraud review"));
    assert_eq!(spec.fields[2].key, Some(KeyKindSpec::Code));
    let r = &spec.relations[0];
    assert_eq!(
        (r.target_table.as_str(), r.target_field.to_string(), r.kind),
        (
            "accounts_export",
            "account_id".to_string(),
            RelationKindSpec::AsOf
        )
    );
}

#[test]
fn retention_defaults_to_30_happy() {
    let spec = event("fields: []").expect("valid");
    assert_eq!(spec.retention(), 30);
    assert_eq!(metric("").expect("valid").retention(), 30);
}

#[test]
fn retention_out_of_range_sad() {
    assert!(err(event("retention_days: 1, fields: []")).contains("must be 2 to 90"));
    assert!(err(event("retention_days: 91, fields: []")).contains("must be 2 to 90"));
    event("retention_days: 2, fields: []").expect("lower bound");
    event("retention_days: 90, fields: []").expect("upper bound");
}

#[test]
fn metric_retention_range_happy_and_sad() {
    metric("retention_days: 1").expect("lower bound");
    metric("retention_days: 90").expect("upper bound");
    assert!(err(metric("retention_days: 0")).contains("must be 1 to 90"));
    assert!(err(metric("retention_days: 91")).contains("must be 1 to 90"));
}

#[test]
fn keep_days_out_of_range_sad() {
    event("warehouse: { keep_days: 30 }, fields: []").expect("lower bound");
    event("warehouse: { keep_days: 1100 }, fields: []").expect("upper bound");
    assert!(err(event("warehouse: { keep_days: 29 }, fields: []")).contains("30 to 1100"));
    assert!(err(event("warehouse: { keep_days: 1101 }, fields: []")).contains("30 to 1100"));
    assert!(err(event("warehouse: {}, fields: []")).contains("needs `keep_days:`"));
}

#[test]
fn personal_table_needs_subject_when_kept_long_or_warehoused_sad() {
    let long = err(event(&format!("retention_days: 31, fields: [{NAME}]")));
    assert!(long.contains("needs `subject"), "{long}");
    let wh = err(event(&format!(
        "warehouse: {{ keep_days: 30 }}, fields: [{NAME}]"
    )));
    assert!(wh.contains("`warehouse` block"), "{wh}");
}

#[test]
fn personal_table_without_subject_ok_within_30_days_happy() {
    event(&format!("retention_days: 30, fields: [{NAME}]")).expect("30 days is fine");
    event(
        "retention_days: 90, fields: [name: { classification: { pii: true, \
         purpose: \"support\", retention_days: 14 } }]",
    )
    .expect("the personal field is pruned within 30 days");
    event("retention_days: 90, warehouse: { keep_days: 400 }, fields: []")
        .expect("non-personal table needs no subject");
}

#[test]
fn key_cannot_be_pii_sad() {
    let e = err(event(
        "fields: [email: { classification: { key: id, pii: true, purpose: \"login\" } }]",
    ));
    assert!(e.contains("a key can't be `pii: true`"), "{e}");
}

#[test]
fn pii_needs_purpose_sad() {
    let e = err(event("fields: [email: { classification: { pii: true } }]"));
    assert!(e.contains("needs a `purpose"), "{e}");
    let empty = err(event(
        "fields: [email: { classification: { pii: true, purpose: \"\" } }]",
    ));
    assert!(empty.contains("can't be empty"), "{empty}");
}

#[test]
fn subject_must_be_id_or_pseudonymous_key_sad() {
    let code = err(event(
        "subject: { field: region, kind: \"account\" }, \
         fields: [region: { classification: { key: code } }]",
    ));
    assert!(code.contains("is a `code` key"), "{code}");
    let plain = err(event(
        "subject: { field: region, kind: \"account\" }, fields: [region: {}]",
    ));
    assert!(plain.contains("must be a `key: pseudonymous`"), "{plain}");
    let missing = err(event(
        "subject: { field: nope, kind: \"user\" }, fields: []",
    ));
    assert!(missing.contains("not a field"), "{missing}");
    let no_kind = err(event(&format!(
        "subject: {{ field: account_id }}, fields: [{ACCOUNT}]"
    )));
    assert!(no_kind.contains("needs `kind:`"), "{no_kind}");
}

#[test]
fn subject_on_id_key_happy() {
    event(
        "subject: { field: user_id, kind: \"user\" }, \
         fields: [user_id: { classification: { key: id } }]",
    )
    .expect("id keys may be subjects");
}

#[test]
fn relation_field_must_be_a_key_sad() {
    let e = err(event(
        "fields: [order_id: {}], relations: [p: { field: order_id, \
         references: payment_event.order_id, kind: window }]",
    ));
    assert!(e.contains("is not a key"), "{e}");
    let missing = err(event(
        "fields: [], relations: [p: { field: order_id, references: x.y, kind: left }]",
    ));
    assert!(missing.contains("not a field"), "{missing}");
}

#[test]
fn relation_shape_errors_sad() {
    let fields = "fields: [k: { classification: { key: id } }]";
    let kind = err(event(&format!(
        "{fields}, relations: [p: {{ field: k, references: x.k, kind: outer }}]"
    )));
    assert!(kind.contains("unknown relation kind"), "{kind}");
    let refs = err(event(&format!(
        "{fields}, relations: [p: {{ field: k, references: x, kind: left }}]"
    )));
    assert!(refs.contains("`table.field`"), "{refs}");
    let dup = err(event(&format!(
        "{fields}, relations: [p: {{ field: k, references: x.k, kind: left }}, \
         p: {{ field: k, references: y.k, kind: left }}]"
    )));
    assert!(dup.contains("duplicate relation"), "{dup}");
}

#[test]
fn self_relation_checks_both_ends_happy_and_sad() {
    let ok = "fields: [id: { classification: { key: id } }, \
              parent_id: { classification: { key: id } }], \
              relations: [parent: { field: parent_id, references: t.id, kind: left }]";
    event(ok).expect("matching self relation");
    let kind = err(event(
        "fields: [id: { classification: { key: id } }, \
         region: { classification: { key: code } }], \
         relations: [r: { field: region, references: t.id, kind: left }]",
    ));
    assert!(kind.contains("same kind"), "{kind}");
    let ty = err(event(
        "fields: [id: { r#type: i64, classification: { key: id } }, \
         parent_id: { classification: { key: id } }], \
         relations: [r: { field: parent_id, references: t.id, kind: left }]",
    ));
    assert!(ty.contains("same type"), "{ty}");
    let not_key = err(event(
        "fields: [id: {}, parent_id: { classification: { key: id } }], \
         relations: [r: { field: parent_id, references: t.id, kind: left }]",
    ));
    assert!(not_key.contains("`id` is not a key"), "{not_key}");
}

#[test]
fn metric_label_rejects_pii_sad() {
    let e = err(metric(
        "labels: [user_id: { classification: { pii: true, purpose: \"x\" } }]",
    ));
    assert!(e.contains("can't be `pii: true`"), "{e}");
    metric("labels: [route: { classification: { pii: false } }]").expect("plain label");
}

#[test]
fn metric_rejects_event_only_keys_sad() {
    let e = err(metric("warehouse: { keep_days: 60 }"));
    assert!(e.contains("only valid on event schemas"), "{e}");
}

#[test]
fn unknown_key_kind_sad() {
    let e = err(event("fields: [k: { classification: { key: email } }]"));
    assert!(e.contains("unknown key kind"), "{e}");
}

#[test]
fn errors_are_reported_together_sad() {
    let e =
        event("retention_days: 200, fields: [email: { classification: { key: id, pii: true } }]")
            .expect_err("four rule failures");
    assert_eq!(e.into_iter().count(), 4);
}
