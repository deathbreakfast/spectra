use spectra::spectra_schema;

spectra_schema! {
    LongEvent {
        store: "default",
        table: "long_event",
        version: "0.1.0",
        retention_days: 91,
        fields: [],
    }
}

fn main() {}
