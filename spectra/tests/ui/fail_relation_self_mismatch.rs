use spectra::spectra_schema;

spectra_schema! {
    TreeEvent {
        store: "default",
        table: "tree_event",
        version: "0.1.0",
        fields: [
            node_id: {
                r#type: String,
                classification: { key: id, pii: false, safe_for_console: true },
            },
            region: {
                r#type: String,
                classification: { key: code, pii: false, safe_for_console: true },
            },
            parent_id: {
                r#type: i64,
                classification: { key: id, pii: false, safe_for_console: true },
            },
        ],
        relations: [
            by_region: { field: region, references: tree_event.node_id, kind: left },
            parent: { field: parent_id, references: tree_event.node_id, kind: left },
        ],
    }
}

fn main() {}
