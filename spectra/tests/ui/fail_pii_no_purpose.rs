use spectra::spectra_schema;

spectra_schema! {
    NoPurposeEvent {
        store: "default",
        table: "no_purpose_event",
        version: "0.1.0",
        fields: [
            email: {
                r#type: String,
                classification: { pii: true, safe_for_console: false },
            },
        ],
    }
}

fn main() {}
