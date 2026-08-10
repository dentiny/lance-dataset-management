use crate::{CostEstimate, LanceDatasetVersionId, RetentionSeconds, TimestampMillis};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DatasetState {
    Active,
    Expired,
    Deleted,
}

/// The current catalog view of one pipeline-published Lance revision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DatasetRevision {
    pub key: LanceDatasetVersionId,
    pub creation_timestamp: TimestampMillis,
    pub creator: String,
    pub pipeline_name: Option<String>,
    /// `None` means the revision is retained forever.
    pub retention: Option<RetentionSeconds>,
    pub pending_deletion_timestamp: Option<TimestampMillis>,
    pub cost_estimate: CostEstimate,
    pub state: DatasetState,
    pub registered_at: TimestampMillis,
    pub update_timestamp: TimestampMillis,
    pub actually_deleted_at: Option<TimestampMillis>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SortField {
    CreationTimestamp,
    PendingDeletionTimestamp,
    EstimatedMonthlyCost,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SortDirection {
    Ascending,
    Descending,
}
