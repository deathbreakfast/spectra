//! What the warehouse compiler emits for the shared contract plans, without a server.

use spectra_backend_clickhouse::warehouse::compile_plan;
use spectra_core::warehouse::plan::RunLimits;
use spectra_testkit::{warehouse_cases, warehouse_fixture_catalog, AllowAllTables};

#[tokio::test]
async fn every_contract_plan_compiles_with_values_bound() {
    let catalog = warehouse_fixture_catalog();
    for case in warehouse_cases() {
        let validated = case
            .plan
            .validate(&catalog, &AllowAllTables, &RunLimits::full())
            .await
            .unwrap_or_else(|e| panic!("{}: {e}", case.name));
        let compiled = compile_plan(&validated, &catalog, "spectra_wh").expect(case.name);
        let sql = compiled.explain();
        assert!(sql.contains("`spectra_wh`.`wh_"), "{}: {sql}", case.name);
        for value in compiled.params() {
            if let Some(text) = value.as_str() {
                assert!(
                    !sql.contains(&format!("'{text}'")),
                    "{}: {text} is spliced into {sql}",
                    case.name
                );
            }
        }
    }
}

#[tokio::test]
async fn joins_compile_to_clickhouse_join_forms() {
    let catalog = warehouse_fixture_catalog();
    let sql_for = |name: &str| {
        warehouse_cases()
            .into_iter()
            .find(|c| c.name == name)
            .expect(name)
            .plan
    };
    let compile = |plan: spectra_core::warehouse::plan::WarehousePlan| {
        let catalog = catalog.clone();
        async move {
            let validated = plan
                .validate(&catalog, &AllowAllTables, &RunLimits::full())
                .await
                .expect("valid");
            compile_plan(&validated, &catalog, "spectra_wh")
                .expect("compiles")
                .explain()
                .to_string()
        }
    };
    let as_of = compile(sql_for("as-of rows (a deleted row is no match)")).await;
    assert!(as_of.contains("ASOF LEFT JOIN"), "{as_of}");
    let funnel = compile(sql_for("funnel")).await;
    assert!(funnel.contains("windowFunnel("), "{funnel}");
    let window = compile(sql_for("window all within 3h after")).await;
    assert!(
        window.contains("arrayFilter(") && window.contains("LEFT ARRAY JOIN"),
        "{window}"
    );
    let mut sampled = sql_for("inner join");
    sampled.sample = Some(spectra_core::warehouse::plan::Sample {
        percent: 10,
        seed: 3,
    });
    let sampled = compile(sampled).await;
    assert!(sampled.contains(" SAMPLE 10/100 OFFSET 3/100"), "{sampled}");
}
