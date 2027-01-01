use spectra::spectra_schema;

spectra_schema! {
    LongPersonalEvent {
        store: "default",
        table: "long_personal_event",
        version: "0.1.0",
        retention_days: 60,
        fields: [
            name: {
                r#type: String,
                classification: { pii: true, safe_for_console: false, purpose: "receipts" },
            },
        ],
    }
}

fn main() {}
