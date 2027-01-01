use spectra::spectra_metric;

spectra_metric! {
    PersonalLabelMetric {
        store: "default",
        name: "personal_label_metric",
        version: "0.1.0",
        retention_days: 30,
        labels: [
            user_email: { classification: { pii: true, safe_for_console: false, purpose: "x" } },
        ],
    }
}

fn main() {}
