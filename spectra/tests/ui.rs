//! Compile-pass / compile-fail UI tests for `spectra_schema!` and `spectra_metric!`.
//!
//! Each tier, key and privacy rule the macros enforce has a `fail_*` case here, and the
//! `pass_*` cases cover the same rules being met.

#[test]
fn ui() {
    let t = trybuild::TestCases::new();
    t.pass("tests/ui/pass_metric.rs");
    t.pass("tests/ui/pass_metric_retention.rs");
    t.pass("tests/ui/pass_schema.rs");
    t.pass("tests/ui/pass_schema_retention.rs");
    t.pass("tests/ui/pass_schema_optional.rs");
    t.pass("tests/ui/pass_schema_tiers.rs");
    t.compile_fail("tests/ui/fail_metric_missing_name.rs");
    t.compile_fail("tests/ui/fail_metric_retention.rs");
    t.compile_fail("tests/ui/fail_metric_label_pii.rs");
    t.compile_fail("tests/ui/fail_schema_missing_table.rs");
    t.compile_fail("tests/ui/fail_schema_bad_option.rs");
    t.compile_fail("tests/ui/fail_retention_range.rs");
    t.compile_fail("tests/ui/fail_keep_days_range.rs");
    t.compile_fail("tests/ui/fail_personal_long_no_subject.rs");
    t.compile_fail("tests/ui/fail_personal_warehouse_no_subject.rs");
    t.compile_fail("tests/ui/fail_key_pii.rs");
    t.compile_fail("tests/ui/fail_pii_no_purpose.rs");
    t.compile_fail("tests/ui/fail_subject_code_key.rs");
    t.compile_fail("tests/ui/fail_subject_not_key.rs");
    t.compile_fail("tests/ui/fail_relation_not_key.rs");
    t.compile_fail("tests/ui/fail_relation_bad_kind.rs");
    t.compile_fail("tests/ui/fail_relation_self_mismatch.rs");
}
