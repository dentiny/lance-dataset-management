use dataset_manager_catalog::{CatalogError, CatalogErrorKind, CatalogResult};
use std::time::Duration;

pub const MAX_WORKER_COUNT: u16 = 256;
pub const MIN_POLL_INTERVAL: Duration = Duration::from_secs(300);

/// Polling, lease, and concurrency settings.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReconcilerConfig {
    /// Delay between database scans when capacity exists but no task is ready.
    pub poll_interval: Duration,
    /// Time a claimed task remains exclusively leased before reclamation.
    pub lease_duration: Duration,
    /// Maximum time allowed for one Lance branch deletion future.
    pub cleanup_timeout: Duration,
    /// Maximum tasks claimed and executed concurrently by this process.
    pub max_concurrency: u16,
}

impl ReconcilerConfig {
    /// Validates settings before the worker starts.
    ///
    /// # Errors
    ///
    /// Returns an error for fewer than 300 seconds between polls, invalid
    /// worker counts, unrepresentable durations, or a lease shorter than ten
    /// times the cleanup timeout.
    pub fn validate(&self) -> CatalogResult<()> {
        if self.poll_interval < MIN_POLL_INTERVAL {
            return Err(invalid_input("poll interval must be at least 300 seconds"));
        }
        if self.cleanup_timeout.is_zero() {
            return Err(invalid_input("cleanup timeout must be greater than zero"));
        }
        if !(1..=MAX_WORKER_COUNT).contains(&self.max_concurrency) {
            return Err(invalid_input("max concurrency must be between 1 and 256"));
        }
        validate_duration_millis(self.lease_duration)?;
        let minimum_lease = self
            .cleanup_timeout
            .checked_mul(10)
            .ok_or_else(|| invalid_input("cleanup timeout is too large"))?;
        if self.lease_duration < minimum_lease {
            return Err(invalid_input(
                "lease duration must be at least ten times cleanup timeout",
            ));
        }
        Ok(())
    }
}

fn validate_duration_millis(duration: Duration) -> CatalogResult<()> {
    i64::try_from(duration.as_millis())
        .map(|_| ())
        .map_err(|_| invalid_input("duration exceeds i64 milliseconds"))
}

fn invalid_input(message: &str) -> CatalogError {
    CatalogError {
        kind: CatalogErrorKind::InvalidInput,
        message: message.to_owned(),
    }
}
