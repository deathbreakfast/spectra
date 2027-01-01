use spectra::spectra_schema;

spectra_schema! {
    WarehousePersonalEvent {
        store: "default",
        table: "warehouse_personal_event",
        version: "0.1.0",
        warehouse: { keep_days: 400 },
        fields: [
            name: {
                r#type: String,
                classification: { pii: true, safe_for_console: false, purpose: "receipts" },
            },
        ],
    }
}

fn main() {}
