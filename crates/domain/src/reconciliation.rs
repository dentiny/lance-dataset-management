use crate::{LanceDatasetVersionId, TimestampMillis};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReconciliationState {
    Scheduled,
    Leased,
    RetryWait,
    GcPending,
    Succeeded,
    Dead,
}

/// Durable scheduling and lease state for one revision's deletion workflow.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReconciliationTask {
    pub key: LanceDatasetVersionId,
    pub state: ReconciliationState,
    pub expected_generation: Option<u64>,
    pub lease_owner: Option<String>,
    pub lease_until: Option<TimestampMillis>,
    pub fence_token: u64,
    pub next_attempt_at: TimestampMillis,
    pub attempt_count: u32,
    pub last_error: Option<String>,
    pub result_json: Option<String>,
    pub created_at: TimestampMillis,
    pub updated_at: TimestampMillis,
}
