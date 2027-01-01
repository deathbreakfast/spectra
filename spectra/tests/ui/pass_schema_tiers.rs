use spectra::spectra_core::warehouse::relation::{KeyKind, RelationKind, TableTier};
use spectra::{spectra_schema, SchemaRegistry};

spectra_schema! {
    UiCheckoutEvent {
        store: "default",
        table: "ui_checkout_event",
        version: "0.2.0",
        description: "One row per checkout attempt, with its outcome",
        retention_days: 45,
        subject: { field: account_id, kind: "account" },
        warehouse: { keep_days: 400 },
        fields: [
            account_id: {
                r#type: String,
                classification: { key: pseudonymous, pii: false, safe_for_console: true },
            },
            order_id: {
                r#type: String,
                classification: { key: id, pii: false, safe_for_console: true },
            },
            currency: {
                r#type: String,
                classification: { key: code, pii: false, safe_for_console: true },
            },
            customer_name: {
                r#type: String,
                classification: { pii: true, safe_for_console: false, purpose: "fraud review" },
            },
            amount_cents: { r#type: i64, classification: { pii: false, safe_for_console: true } },
        ],
        relations: [
            payment: { field: order_id, references: ui_payment_event.order_id, kind: window },
            account: { field: account_id, references: accounts_export.account_id, kind: as_of },
        ],
    }
}

spectra_schema! {
    UiPaymentEvent {
        store: "default",
        table: "ui_payment_event",
        version: "0.1.0",
        retention_days: 30,
        fields: [
            order_id: {
                r#type: String,
                classification: { key: id, pii: false, safe_for_console: true },
            },
            parent_order_id: {
                r#type: String,
                classification: { key: id, pii: false, safe_for_console: true },
            },
        ],
        relations: [
            parent: { field: parent_order_id, references: ui_payment_event.order_id, kind: left },
        ],
    }
}

fn main() {
    let registry = SchemaRegistry::global();
    let checkout = registry
        .get_schema("ui_checkout_event")
        .expect("checkout registered");
    assert_eq!(checkout.retention_days, Some(45));
    assert_eq!(checkout.warehouse_keep_days, Some(400));
    let subject = checkout.subject.as_ref().expect("subject");
    assert_eq!((subject.field.as_str(), subject.kind.as_str()), ("account_id", "account"));
    assert_eq!(
        checkout.keys().collect::<Vec<_>>(),
        vec![
            ("account_id", KeyKind::Pseudonymous),
            ("order_id", KeyKind::Id),
            ("currency", KeyKind::Code),
        ]
    );
    let name = &checkout.fields[3].classification;
    assert!(name.pii);
    assert_eq!(name.purpose.as_deref(), Some("fraud review"));

    let relations = registry.relations();
    let payment = relations
        .iter()
        .find(|r| r.from_table == "ui_checkout_event" && r.name == "payment")
        .expect("payment relation");
    assert_eq!(payment.field, "order_id");
    assert_eq!(payment.target_table, "ui_payment_event");
    assert_eq!(payment.target_field, "order_id");
    assert_eq!(payment.kind, RelationKind::Window);

    let catalog = registry.warehouse_catalog(true);
    assert_eq!(
        catalog.table("ui_checkout_event").map(|t| t.tier),
        Some(TableTier::Warehouse)
    );
    assert_eq!(
        catalog.table("ui_payment_event").map(|t| t.tier),
        Some(TableTier::EventsOnly)
    );
    assert!(catalog.relation("ui_payment_event", "parent").is_some());

    // The export target isn't a schema; every other relation lines up.
    let errors = registry.relation_errors();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].kind(), "unknown_table");
}
