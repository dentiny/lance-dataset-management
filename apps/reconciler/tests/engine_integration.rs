mod test_utils;

use dataset_reconciler::BatchReport;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use test_utils::{
    ScriptedCleaner, TestDatabase, catalog_error, config, engine, engine_with_config,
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
async fn records_cleanup_timeouts_as_failures() {
    let database = TestDatabase::new().await;
    database.register(1).await;
    let cleaner = Arc::new(ScriptedCleaner::successes(1, Duration::from_millis(20)));
    let mut timeout_config = config(1);
    timeout_config.cleanup_timeout = Duration::from_millis(1);
    timeout_config.lease_duration = Duration::from_millis(10);
    let engine = engine_with_config(&database, cleaner, timeout_config);

    let report = engine.run_once().await.expect("timeout batch");
    assert_eq!(report.failed, 1);
    let (state, reason) = database.task_status(1).await;
    assert_eq!(state, "failed");
    assert!(
        reason
            .expect("timeout reason")
            .contains("cleanup timed out")
    );
}
