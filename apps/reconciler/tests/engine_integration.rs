mod test_utils;

use dataset_manager_catalog::{
    BranchSnapshot, CatalogError, CatalogErrorKind, LanceInspector, MetadataRepository,
    RevisionCleaner,
};
use dataset_manager_domain::BranchName;
use dataset_reconciler::{BatchReport, ReconciliationEngine, SafetyCheckedCleaner};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use test_utils::{
    ScriptedCleaner, StaticLance, TestClock, TestDatabase, catalog_error, config, engine,
};

#[tokio::test]
async fn processes_batches_with_bounded_concurrency() {
    let database = TestDatabase::new().await;
    for version in 1..=4 {
        database.register(version).await;
    }
    let cleaner = Arc::new(ScriptedCleaner::successes(4, Duration::from_millis(20)));
    let engine = engine(&database, Arc::clone(&cleaner), 2);

    assert_eq!(
        engine.run_once().await.expect("first batch"),
        BatchReport {
            claimed: 2,
            succeeded: 2,
            failed: 0,
        }
    );
    assert_eq!(engine.run_once().await.expect("second batch").succeeded, 2);
    assert_eq!(cleaner.max_active.load(Ordering::SeqCst), 2);
    assert_eq!(database.dataset_state_count("deleted").await, 4);
}

#[tokio::test]
async fn records_cleaner_failures_as_terminal() {
    let database = TestDatabase::new().await;
    database.register(1).await;
    let cleaner = Arc::new(ScriptedCleaner::new(
        [Err(catalog_error("scripted cleanup failure"))],
        Duration::ZERO,
    ));
    let engine = engine(&database, cleaner, 1);

    let report = engine.run_once().await.expect("failed cleanup batch");
    assert_eq!(report.failed, 1);
    let (state, reason) = database.task_status(1).await;
    assert_eq!(state, "failed");
    assert!(
        reason
            .expect("failure reason")
            .contains("scripted cleanup failure")
    );
}

#[tokio::test]
async fn records_safety_blocks_as_failures() {
    let database = TestDatabase::new().await;
    database.register(1).await;
    let cleaner = Arc::new(ScriptedCleaner::new(
        [Err(CatalogError {
            kind: CatalogErrorKind::FailedPrecondition,
            message: "branch has a child".to_owned(),
        })],
        Duration::ZERO,
    ));
    let engine = engine(&database, cleaner, 1);

    let report = engine.run_once().await.expect("blocked cleanup batch");
    assert_eq!(report.failed, 1);
    let (state, reason) = database.task_status(1).await;
    assert_eq!(state, "failed");
    assert!(
        reason
            .expect("blocked reason")
            .contains("branch has a child")
    );
}

#[tokio::test]
async fn active_managed_revision_blocks_branch_deletion() {
    let database = TestDatabase::new().await;
    database.register_on_branch("shared", 1).await;
    database.register_on_branch("shared", 2).await;
    let lance = Arc::new(StaticLance {
        snapshot: BranchSnapshot {
            branch: BranchName::new("shared").expect("branch"),
            head_version: 1,
            child_branches: Vec::new(),
            tagged_versions: Vec::new(),
        },
        delete_calls: AtomicUsize::new(0),
    });
    let repository = Arc::clone(&database.repository) as Arc<dyn MetadataRepository>;
    let cleaner = SafetyCheckedCleaner::new(
        Arc::clone(&repository),
        Arc::clone(&lance) as Arc<dyn LanceInspector>,
        Arc::clone(&lance) as Arc<dyn RevisionCleaner>,
    );
    let engine = ReconciliationEngine::new(
        repository,
        Arc::new(cleaner),
        Arc::new(TestClock::new(2_000)),
        config(1),
    )
    .expect("engine");

    let report = engine.run_once().await.expect("blocked batch");
    assert_eq!(report.failed, 1);
    assert_eq!(lance.delete_calls.load(Ordering::SeqCst), 0);
    assert_eq!(database.task_status(1).await.0, "failed");
}
