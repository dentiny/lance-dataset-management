use crate::{LanceDatasetVersionId, TimestampMillis};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReconciliationState {
    Scheduled,
    Leased,
    GcPending,
    Succeeded,
    Failed,
}

/// Durable scheduling and lease state for one revision's deletion workflow.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReconciliationTask {
    pub key: LanceDatasetVersionId,
    pub state: ReconciliationState,
    pub expected_generation: Option<u64>,
    pub lease_until: Option<TimestampMillis>,
    pub scheduled_at: TimestampMillis,
    pub status_reason: Option<String>,
    pub result_json: Option<String>,
    pub created_at: TimestampMillis,
    pub updated_at: TimestampMillis,
}
