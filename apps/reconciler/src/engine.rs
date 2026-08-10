use crate::TaskCleaner;
use dataset_manager_catalog::{
    CatalogError, CatalogErrorKind, CatalogResult, ClaimTasks, CompleteTask, FailTask,
    MetadataRepository,
};
use dataset_manager_domain::{LanceDatasetVersionId, ReconciliationTask, TimestampMillis};
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const MAX_WORKER_COUNT: u16 = 256;
pub const MIN_POLL_INTERVAL: Duration = Duration::from_secs(300);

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

/// Polling, lease, and concurrency settings.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReconcilerConfig {
    pub poll_interval: Duration,
    pub lease_duration: Duration,
    pub expected_cleanup_duration: Duration,
    pub max_concurrency: u16,
}

impl ReconcilerConfig {
    /// Validates settings before the worker starts.
    ///
    /// # Errors
    ///
    /// Returns an error for fewer than 300 seconds between polls, invalid
    /// worker counts, unrepresentable durations, or a lease shorter than ten
    /// times the expected cleanup duration.
    pub fn validate(&self) -> CatalogResult<()> {
        if self.poll_interval < MIN_POLL_INTERVAL {
            return Err(invalid_input("poll interval must be at least 300 seconds"));
        }
        if self.expected_cleanup_duration.is_zero() {
            return Err(invalid_input(
                "expected cleanup duration must be greater than zero",
            ));
        }
        if !(1..=MAX_WORKER_COUNT).contains(&self.max_concurrency) {
            return Err(invalid_input("max concurrency must be between 1 and 256"));
        }
        duration_millis(self.lease_duration)?;
        let minimum_lease = self
            .expected_cleanup_duration
            .checked_mul(10)
            .ok_or_else(|| invalid_input("expected cleanup duration is too large"))?;
        if self.lease_duration < minimum_lease {
            return Err(invalid_input(
                "lease duration must be at least ten times expected cleanup duration",
            ));
        }
        Ok(())
    }
}

/// Summary of one claimed batch.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct BatchReport {
    pub claimed: usize,
    pub succeeded: usize,
    pub failed: usize,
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

    /// Claims and processes one batch.
    ///
    /// # Errors
    ///
    /// Returns an error when claiming fails or a terminal result cannot be
    /// recorded. Cleaner failures that are recorded successfully are reported
    /// in `BatchReport::failed`.
    pub async fn run_once(&self) -> CatalogResult<BatchReport> {
        self.process_tasks(self.claim_tasks(self.config.max_concurrency).await?)
            .await
    }

    /// Polls until shutdown. Shutdown stops new claims and drains the currently
    /// claimed batch before returning.
    ///
    /// # Errors
    ///
    /// Returns the first polling or terminal-recording error.
    pub async fn run_until<F>(&self, shutdown: F) -> CatalogResult<()>
    where
        F: Future<Output = ()> + Send,
    {
        tokio::pin!(shutdown);
        let mut work = FuturesUnordered::new();
        let worker_count = usize::from(self.config.max_concurrency);
        let mut first_error = None;

        'poll: loop {
            let available = worker_count - work.len();
            if available > 0 {
                let claim_limit = u16::try_from(available)
                    .map_err(|_| invalid_input("available worker capacity exceeds u16"))?;
                let claim = tokio::select! {
                    biased;
                    () = &mut shutdown => break 'poll,
                    result = self.claim_tasks(claim_limit) => result,
                };
                match claim {
                    Ok(tasks) => work.extend(tasks.into_iter().map(|task| self.process_task(task))),
                    Err(error) => {
                        first_error = Some(error);
                        break;
                    }
                }
            }

            if work.is_empty() {
                tokio::select! {
                    biased;
                    () = &mut shutdown => break,
                    () = tokio::time::sleep(self.config.poll_interval) => {}
                }
            } else if work.len() == worker_count {
                let outcome = tokio::select! {
                    biased;
                    () = &mut shutdown => break,
                    outcome = work.next() => outcome,
                };
                if let Some(Err(error)) = outcome {
                    first_error = Some(error);
                    break;
                }
            } else {
                let outcome = tokio::select! {
                    biased;
                    () = &mut shutdown => break,
                    outcome = work.next() => outcome,
                    () = tokio::time::sleep(self.config.poll_interval) => None,
                };
                if let Some(Err(error)) = outcome {
                    first_error = Some(error);
                    break;
                }
            }
        }

        while let Some(outcome) = work.next().await {
            if let Err(error) = outcome {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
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

    async fn process_tasks(&self, tasks: Vec<ReconciliationTask>) -> CatalogResult<BatchReport> {
        let claimed = tasks.len();
        let mut work = futures::stream::iter(tasks)
            .map(|task| self.process_task(task))
            .buffer_unordered(usize::from(self.config.max_concurrency));
        let mut report = BatchReport {
            claimed,
            ..BatchReport::default()
        };
        let mut first_error = None;
        while let Some(outcome) = work.next().await {
            match outcome {
                Ok(TaskOutcome::Succeeded) => report.succeeded += 1,
                Ok(TaskOutcome::Failed) => report.failed += 1,
                Err(error) if first_error.is_none() => first_error = Some(error),
                Err(_) => {}
            }
        }
        first_error.map_or(Ok(report), Err)
    }

    async fn process_task(&self, task: ReconciliationTask) -> CatalogResult<TaskOutcome> {
        let key = task.key;
        match self.cleaner.clean(key.clone()).await {
            Ok(result) => {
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
            Err(error) => {
                self.record_failure(key, format!("cleanup failed: {error}"))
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

fn invalid_input(message: &str) -> CatalogError {
    CatalogError {
        kind: CatalogErrorKind::InvalidInput,
        message: message.to_owned(),
    }
}
