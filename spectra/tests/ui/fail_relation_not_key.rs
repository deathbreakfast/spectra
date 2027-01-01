use spectra::spectra_schema;

spectra_schema! {
    PlainRelationEvent {
        store: "default",
        table: "plain_relation_event",
        version: "0.1.0",
        fields: [
            order_id: {
                r#type: String,
                classification: { pii: false, safe_for_console: true },
            },
        ],
        relations: [
            payment: { field: order_id, references: payment_event.order_id, kind: window },
        ],
    }
}

fn main() {}
