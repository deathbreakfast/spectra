use spectra::spectra_schema;

spectra_schema! {
    PlainSubjectEvent {
        store: "default",
        table: "plain_subject_event",
        version: "0.1.0",
        subject: { field: account_id, kind: "account" },
        fields: [
            account_id: {
                r#type: String,
                classification: { pii: false, safe_for_console: true },
            },
        ],
    }
}

fn main() {}
