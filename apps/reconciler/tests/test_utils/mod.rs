use dataset_manager_catalog::{
    BoxFuture, CatalogError, CatalogErrorKind, CatalogResult, CleanupResult, MetadataRepository,
    RegisterRevision,
};
use dataset_manager_domain::{
    BranchName, CostEstimate, LanceDatasetVersionId, MicroUsd, RetentionSeconds, TimestampMillis,
};
use dataset_manager_persistence_sqlite::{SqliteCatalogConfig, SqliteMetadataRepository};
use dataset_reconciler::{Clock, ReconcilerConfig, ReconciliationEngine, TaskCleaner};
use sqlx::Row;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;

pub(crate) fn engine(
    database: &TestDatabase,
    cleaner: Arc<ScriptedCleaner>,
    max_concurrency: u16,
) -> ReconciliationEngine {
    engine_with_config(database, cleaner, config(max_concurrency))
}

pub(crate) fn engine_with_config(
    database: &TestDatabase,
    cleaner: Arc<ScriptedCleaner>,
    config: ReconcilerConfig,
) -> ReconciliationEngine {
    ReconciliationEngine::new(
        Arc::clone(&database.repository) as Arc<dyn MetadataRepository>,
        cleaner,
        Arc::new(TestClock::new(2_000)),
        config,
    )
    .expect("reconciliation engine")
}

pub(crate) fn config(max_concurrency: u16) -> ReconcilerConfig {
    ReconcilerConfig {
        poll_interval: Duration::from_secs(300),
        lease_duration: Duration::from_secs(1),
        cleanup_timeout: Duration::from_millis(100),
        max_concurrency,
    }
}

pub(crate) struct TestClock {
    now: AtomicI64,
}

impl TestClock {
    pub(crate) fn new(now: i64) -> Self {
        Self {
            now: AtomicI64::new(now),
        }
    }
}

impl Clock for TestClock {
    fn now(&self) -> CatalogResult<TimestampMillis> {
        Ok(TimestampMillis(self.now.load(Ordering::SeqCst)))
    }
}

pub(crate) struct ScriptedCleaner {
    outcomes: Mutex<VecDeque<CatalogResult<CleanupResult>>>,
    delay: Duration,
    active: AtomicUsize,
    pub(crate) max_active: AtomicUsize,
}

impl ScriptedCleaner {
    pub(crate) fn new(
        outcomes: impl IntoIterator<Item = CatalogResult<CleanupResult>>,
        delay: Duration,
    ) -> Self {
        Self {
            outcomes: Mutex::new(outcomes.into_iter().collect()),
            delay,
            active: AtomicUsize::new(0),
            max_active: AtomicUsize::new(0),
        }
    }

    pub(crate) fn successes(count: usize, delay: Duration) -> Self {
        Self::new(
            (0..count).map(|_| {
                Ok(CleanupResult {
                    branch_was_absent: false,
                    result_json: r#"{"scripted":true}"#.to_owned(),
                })
            }),
            delay,
        )
    }
}

impl TaskCleaner for ScriptedCleaner {
    fn clean(&self, _key: LanceDatasetVersionId) -> BoxFuture<'_, CatalogResult<CleanupResult>> {
        Box::pin(async move {
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_active.fetch_max(active, Ordering::SeqCst);
            let _guard = ActiveGuard(&self.active);
            tokio::time::sleep(self.delay).await;
            self.outcomes
                .lock()
                .expect("script mutex")
                .pop_front()
                .expect("scripted outcome")
        })
    }
}

struct ActiveGuard<'a>(&'a AtomicUsize);

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

pub(crate) struct TestDatabase {
    pub(crate) repository: Arc<SqliteMetadataRepository>,
    _directory: TempDir,
}

impl TestDatabase {
    pub(crate) async fn new() -> Self {
        let directory = tempfile::tempdir().expect("temporary database directory");
        let path = directory.path().join("catalog.sqlite");
        let repository = Arc::new(
            SqliteMetadataRepository::connect(SqliteCatalogConfig {
                database_url: format!("sqlite://{}", path.display()),
                max_connections: 4,
            })
            .await
            .expect("open repository"),
        );
        repository.migrate().await.expect("migrate repository");
        Self {
            repository,
            _directory: directory,
        }
    }

    pub(crate) async fn register(&self, version: u64) -> dataset_manager_domain::DatasetRevision {
        self.register_on_branch(&format!("branch-{version}"), version)
            .await
    }

    pub(crate) async fn register_on_branch(
        &self,
        branch: &str,
        version: u64,
    ) -> dataset_manager_domain::DatasetRevision {
        self.repository
            .register_revision(RegisterRevision {
                root_uri: "file:///dataset".to_owned(),
                branch: BranchName::new(branch).expect("branch"),
                version,
                creation_timestamp: TimestampMillis(1_000),
                creator: "test".to_owned(),
                pipeline_name: None,
                retention: Some(RetentionSeconds(1)),
                cost_estimate: CostEstimate {
                    storage_bytes: 1,
                    monthly_cost: MicroUsd(0),
                },
                registered_at: TimestampMillis(1_010),
            })
            .await
            .expect("register revision")
    }

    pub(crate) async fn dataset_state_count(&self, state: &str) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM datasets WHERE state = ?")
            .bind(state)
            .fetch_one(self.repository.pool())
            .await
            .expect("count dataset states")
    }

    pub(crate) async fn task_status(&self, version: u64) -> (String, Option<String>) {
        let row =
            sqlx::query("SELECT state, status_reason FROM reconciliation_tasks WHERE version = ?")
                .bind(i64::try_from(version).expect("version"))
                .fetch_one(self.repository.pool())
                .await
                .expect("task status");
        (row.get("state"), row.get("status_reason"))
    }

    pub(crate) async fn wait_for_dataset_state_count(&self, state: &str, expected: i64) {
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if self.dataset_state_count(state).await == expected {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("dataset state transition");
    }

    pub(crate) async fn wait_for_task_state(&self, version: u64, expected: &str) {
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if self.task_status(version).await.0 == expected {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("task state transition");
    }
}

pub(crate) fn catalog_error(message: &str) -> CatalogError {
    CatalogError {
        kind: CatalogErrorKind::Storage,
        message: message.to_owned(),
    }
}
