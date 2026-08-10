mod test_utils;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use test_utils::{
    ScriptedCleaner, TestDatabase, catalog_error, config, engine, engine_with_config,
};

#[tokio::test]
async fn processes_work_with_bounded_concurrency() {
    let database = TestDatabase::new().await;
    for version in 1..=2 {
        database.register(version).await;
    }
    let cleaner = Arc::new(ScriptedCleaner::successes(2, Duration::from_millis(20)));
    let engine = Arc::new(engine(&database, Arc::clone(&cleaner), 2));
    let running = tokio::spawn(async move { engine.run().await });

    database.wait_for_dataset_state_count("deleted", 2).await;
    running.abort();
    let _result = running.await;
    assert_eq!(cleaner.max_active.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn records_cleaner_failures_as_terminal() {
    let database = TestDatabase::new().await;
    database.register(1).await;
    let cleaner = Arc::new(ScriptedCleaner::new(
        [Err(catalog_error("scripted cleanup failure"))],
        Duration::ZERO,
    ));
    let engine = Arc::new(engine(&database, cleaner, 1));
    let running = tokio::spawn(async move { engine.run().await });

    database.wait_for_task_state(1, "failed").await;
    running.abort();
    let _result = running.await;
    let (_, reason) = database.task_status(1).await;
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
    let engine = Arc::new(engine_with_config(&database, cleaner, timeout_config));
    let running = tokio::spawn(async move { engine.run().await });

    database.wait_for_task_state(1, "failed").await;
    running.abort();
    let _result = running.await;
    let (_, reason) = database.task_status(1).await;
    assert!(
        reason
            .expect("timeout reason")
            .contains("cleanup timed out")
    );
}
