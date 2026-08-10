use crate::{CostEstimate, RetentionSeconds, RevisionKey, TimestampMillis};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DatasetState {
    Active,
    Expired,
    Deleted,
}

/// The current catalog view of one pipeline-published Lance revision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DatasetRevision {
    pub key: RevisionKey,
    pub root_uri: String,
    pub manifest_id: Option<String>,
    pub created_at: TimestampMillis,
    pub creator: String,
    pub pipeline_name: Option<String>,
    pub retention: RetentionSeconds,
    pub deletion_at: TimestampMillis,
    pub cost_estimate: CostEstimate,
    pub state: DatasetState,
    pub generation: u64,
    pub registered_at: TimestampMillis,
    pub updated_at: TimestampMillis,
    pub actually_deleted_at: Option<TimestampMillis>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SortField {
    CreatedAt,
    DeletionAt,
    EstimatedMonthlyCost,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SortDirection {
    Ascending,
    Descending,
}
