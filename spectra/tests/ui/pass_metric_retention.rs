use spectra::{spectra_metric, SchemaRegistry};

spectra_metric! {
    UiShortMetric {
        store: "default",
        name: "ui_short_metric",
        version: "0.1.0",
        retention_days: 7,
        labels: [
            route: { classification: { pii: false, safe_for_console: true } },
        ],
    }
}

spectra_metric! {
    UiDefaultMetric {
        store: "default",
        name: "ui_default_metric",
        version: "0.1.0",
    }
}

fn main() {
    let registry = SchemaRegistry::global();
    let short = registry.get_schema("ui_short_metric").expect("registered");
    assert_eq!(short.retention_days, Some(7));
    let default = registry.get_schema("ui_default_metric").expect("registered");
    assert_eq!(default.retention_days, Some(30));
}
