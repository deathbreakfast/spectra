use crate::codegen::parser;

#[test]
fn metric_parser_ignores_sampling_keys() {
    let content = r#"
use spectra_macros::spectra_metric;

spectra_metric! {
    PhotonBacklog {
        name: "photon_backlog",
        version: "0.1.0",
        description: "backlog",
        level: Trace,
        coalesce_ms: 200,
    }
}
"#;
    let parsed = parser::parse_metric_schema(content).unwrap();
    assert_eq!(parsed.name, "photon_backlog");
}

#[test]
fn event_parser_ignores_sampling_keys() {
    let content = r#"
use spectra_macros::spectra_schema;

spectra_schema! {
    ValenceQueryLog {
        table: "valence_query_log",
        version: "0.1.0",
        description: "query log",
        level: Debug,
        default_sample_rate: 0.25,
        fields: [
            query_id: { r#type: String },
        ],
    }
}
"#;
    let parsed = parser::parse_event_schema(content).unwrap();
    assert_eq!(parsed.table, "valence_query_log");
}

#[test]
fn event_parser_reads_optional_field_types() {
    let content = r#"
use spectra_macros::spectra_schema;

spectra_schema! {
    StorageSample {
        table: "storage_sample",
        version: "0.1.0",
        fields: [
            table_bytes: { r#type: Option<i64> },
            name: { r#type: String },
        ],
    }
}
"#;
    let parsed = parser::parse_event_schema(content).unwrap();
    assert_eq!(parsed.fields[0].rust_type, "Option<i64>");
    assert_eq!(parsed.fields[1].rust_type, "String");
}

#[test]
fn event_parser_tolerates_tier_keys() {
    let content = r#"
use spectra_macros::spectra_schema;

spectra_schema! {
    CheckoutEvent {
        store: "default",
        table: "checkout_event",
        version: "0.2.0",
        retention_days: 30,
        subject: { field: account_id, kind: "account" },
        warehouse: { keep_days: 400 },
        fields: [
            account_id: {
                r#type: String,
                classification: { key: pseudonymous, pii: false, safe_for_console: true },
            },
            customer_name: {
                r#type: String,
                classification: { pii: true, safe_for_console: false, purpose: "fraud review" },
            },
            amount_cents: { r#type: i64 },
        ],
        relations: [
            account: { field: account_id, references: accounts_export.account_id, kind: as_of },
        ],
    }
}
"#;
    let parsed = parser::parse_event_schema(content).unwrap();
    assert_eq!(parsed.table, "checkout_event");
    let fields: Vec<(&str, &str)> = parsed
        .fields
        .iter()
        .map(|f| (f.name.as_str(), f.rust_type.as_str()))
        .collect();
    assert_eq!(
        fields,
        vec![
            ("account_id", "String"),
            ("customer_name", "String"),
            ("amount_cents", "i64"),
        ]
    );
}
