//! The shared warehouse contract against the in-memory warehouse, which defines its answers.

use spectra_backend_mem::MemWarehouse;
use spectra_testkit::run_warehouse_contract;

#[tokio::test]
async fn mem_warehouse_contract() {
    run_warehouse_contract(&MemWarehouse::new())
        .await
        .expect("mem warehouse contract");
}
