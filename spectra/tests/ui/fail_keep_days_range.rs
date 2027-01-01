use spectra::spectra_schema;

spectra_schema! {
    ShortWarehouseEvent {
        store: "default",
        table: "short_warehouse_event",
        version: "0.1.0",
        warehouse: { keep_days: 29 },
        fields: [],
    }
}

fn main() {}
