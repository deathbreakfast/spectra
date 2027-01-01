use spectra::spectra_schema;

spectra_schema! {
    CodeSubjectEvent {
        store: "default",
        table: "code_subject_event",
        version: "0.1.0",
        subject: { field: region, kind: "account" },
        fields: [
            region: {
                r#type: String,
                classification: { key: code, pii: false, safe_for_console: true },
            },
        ],
    }
}

fn main() {}
