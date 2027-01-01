use spectra::spectra_schema;

spectra_schema! {
    KeyPiiEvent {
        store: "default",
        table: "key_pii_event",
        version: "0.1.0",
        fields: [
            email: {
                r#type: String,
                classification: { key: id, pii: true, safe_for_console: false, purpose: "login" },
            },
        ],
    }
}

fn main() {}
