use crate::TaskCleaner;
use crate::config::ReconcilerConfig;
use dataset_manager_catalog::{
    CatalogError, CatalogErrorKind, CatalogResult, ClaimTasks, CompleteTask, FailTask,
    MetadataRepository,
};
use dataset_manager_domain::{LanceDatasetVersionId, ReconciliationTask, TimestampMillis};
use futures::StreamExt;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc::{Receiver, Sender};

/// Supplies timestamps at every lease and terminal-recording boundary.
pub trait Clock: Send + Sync {
    /// Returns the current UTC Unix timestamp.
    ///
    /// # Errors
    ///
    /// Returns an error when the clock cannot be represented in milliseconds.
    fn now(&self) -> CatalogResult<TimestampMillis>;
}

/// Production wall clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> CatalogResult<TimestampMillis> {
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| invalid_input("system clock is before Unix epoch"))?;
        i64::try_from(elapsed.as_millis())
            .map(TimestampMillis)
            .map_err(|_| invalid_input("system timestamp exceeds i64"))
    }
}

/// Polls durable tasks and processes each batch with bounded concurrency.
pub struct ReconciliationEngine {
    repository: Arc<dyn MetadataRepository>,
    cleaner: Arc<dyn TaskCleaner>,
    clock: Arc<dyn Clock>,
    config: ReconcilerConfig,
}

impl ReconciliationEngine {
    /// Creates a validated reconciliation engine.
    ///
    /// # Errors
    ///
    /// Returns an error when `config` is invalid.
    pub fn new(
        repository: Arc<dyn MetadataRepository>,
        cleaner: Arc<dyn TaskCleaner>,
        clock: Arc<dyn Clock>,
        config: ReconcilerConfig,
    ) -> CatalogResult<Self> {
        config.validate()?;
        Ok(Self {
            repository,
            cleaner,
            clock,
            config,
        })
    }

    /// Runs the poller and worker pool indefinitely.
    ///
    /// # Errors
    ///
    /// Returns when polling, queueing, or terminal recording fails.
    pub async fn run(&self) -> CatalogResult<()> {
        let (sender, receiver) =
            tokio::sync::mpsc::channel(usize::from(self.config.max_concurrency));
        tokio::try_join!(self.poller_function(sender), self.worker_function(receiver))?;
        Ok(())
    }

    async fn poller_function(&self, sender: Sender<ReconciliationTask>) -> CatalogResult<()> {
        loop {
            for task in self.claim_tasks(self.config.max_concurrency).await? {
                sender.send(task).await.map_err(|_| queue_closed())?;
            }
            tokio::time::sleep(self.config.poll_interval).await;
        }
    }

    async fn worker_function(&self, receiver: Receiver<ReconciliationTask>) -> CatalogResult<()> {
        let work = futures::stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|task| (task, receiver))
        })
        .map(|task| self.execute_task(task))
        .buffer_unordered(usize::from(self.config.max_concurrency));
        tokio::pin!(work);
        while let Some(outcome) = work.next().await {
            outcome?;
        }
        Ok(())
    }

    async fn claim_tasks(&self, limit: u16) -> CatalogResult<Vec<ReconciliationTask>> {
        let claim_time = self.clock.now()?;
        let lease_until = add_duration(claim_time, self.config.lease_duration)?;
        self.repository
            .claim_tasks(ClaimTasks {
                now: claim_time,
                lease_until,
                limit,
            })
            .await
    }

    async fn execute_task(&self, task: ReconciliationTask) -> CatalogResult<TaskOutcome> {
        let key = task.key;
        match tokio::time::timeout(self.config.cleanup_timeout, self.cleaner.clean(key.clone()))
            .await
        {
            Ok(Ok(result)) => {
                let completed_at = self.clock.now()?;
                let completion = self
                    .repository
                    .complete_task(CompleteTask {
                        key: key.clone(),
                        result_json: result.result_json,
                        actually_deleted_at: completed_at,
                    })
                    .await;
                match completion {
                    Ok(()) => Ok(TaskOutcome::Succeeded),
                    Err(error) => {
                        self.record_failure(
                            key,
                            format!("failed to record cleanup completion: {error}"),
                        )
                        .await
                    }
                }
            }
            Ok(Err(error)) => {
                self.record_failure(key, format!("cleanup failed: {error}"))
                    .await
            }
            Err(_) => {
                self.record_failure(
                    key,
                    format!("cleanup timed out after {:?}", self.config.cleanup_timeout),
                )
                .await
            }
        }
    }

    async fn record_failure(
        &self,
        key: LanceDatasetVersionId,
        reason: String,
    ) -> CatalogResult<TaskOutcome> {
        let failed_at = self.clock.now()?;
        self.repository
            .fail_task(FailTask {
                key,
                error: reason,
                now: failed_at,
            })
            .await?;
        Ok(TaskOutcome::Failed)
    }
}

enum TaskOutcome {
    Succeeded,
    Failed,
}

fn add_duration(timestamp: TimestampMillis, duration: Duration) -> CatalogResult<TimestampMillis> {
    timestamp
        .0
        .checked_add(duration_millis(duration)?)
        .map(TimestampMillis)
        .ok_or_else(|| invalid_input("lease deadline exceeds i64"))
}

fn duration_millis(duration: Duration) -> CatalogResult<i64> {
    i64::try_from(duration.as_millis())
        .map_err(|_| invalid_input("duration exceeds i64 milliseconds"))
}

fn queue_closed() -> CatalogError {
    CatalogError {
        kind: CatalogErrorKind::Storage,
        message: "reconciliation worker queue closed".to_owned(),
    }
}

fn invalid_input(message: &str) -> CatalogError {
    CatalogError {
        kind: CatalogErrorKind::InvalidInput,
        message: message.to_owned(),
    }
}
