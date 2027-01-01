use spectra::spectra_schema;

spectra_schema! {
    BadKindEvent {
        store: "default",
        table: "bad_kind_event",
        version: "0.1.0",
        fields: [
            order_id: {
                r#type: String,
                classification: { key: id, pii: false, safe_for_console: true },
            },
        ],
        relations: [
            payment: { field: order_id, references: payment_event.order_id, kind: outer },
        ],
    }
}

fn main() {}
