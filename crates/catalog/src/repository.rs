use crate::{BoxFuture, CatalogResult};
use dataset_manager_domain::{
    BranchName, DatasetId, DatasetRevision, ReconciliationTask, RetentionSeconds, RevisionKey,
    SortDirection, SortField, StorageProvider, TimestampMillis,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RegisterRevision {
    /// Omitted for the first registered revision at a new root.
    pub dataset_id: Option<DatasetId>,
    pub idempotency_key: String,
    pub root_uri: String,
    pub branch: BranchName,
    pub version: u64,
    pub manifest_id: Option<String>,
    pub created_at: TimestampMillis,
    pub creator: String,
    pub pipeline_name: Option<String>,
    pub retention: RetentionSeconds,
    pub storage_provider: StorageProvider,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RevisionFilter {
    pub dataset_id: Option<DatasetId>,
    pub creator: Option<String>,
    pub created_at_start: Option<TimestampMillis>,
    pub created_at_end: Option<TimestampMillis>,
    pub deletion_at_start: Option<TimestampMillis>,
    pub deletion_at_end: Option<TimestampMillis>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RevisionQuery {
    pub filter: RevisionFilter,
    pub sort: SortField,
    pub direction: SortDirection,
    pub limit: u16,
    /// Opaque, versioned cursor produced by the catalog implementation.
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RevisionPage {
    pub items: Vec<DatasetRevision>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UpdateRetention {
    pub key: RevisionKey,
    pub retention: RetentionSeconds,
    pub expected_generation: u64,
    pub updated_by: String,
    pub now: TimestampMillis,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClaimTasks {
    pub worker_id: String,
    pub now: TimestampMillis,
    pub lease_until: TimestampMillis,
    pub limit: u16,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeaseIdentity {
    pub key: RevisionKey,
    pub worker_id: String,
    pub fence_token: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetryTask {
    pub lease: LeaseIdentity,
    pub next_attempt_at: TimestampMillis,
    pub error: String,
    pub now: TimestampMillis,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompleteTask {
    pub lease: LeaseIdentity,
    pub result_json: String,
    pub actually_deleted_at: TimestampMillis,
}

/// Persistence operations whose transaction and locking semantics are implemented per backend.
pub trait MetadataRepository: Send + Sync {
    fn register_revision(
        &self,
        request: RegisterRevision,
    ) -> BoxFuture<'_, CatalogResult<DatasetRevision>>;

    fn get_revision(
        &self,
        key: RevisionKey,
    ) -> BoxFuture<'_, CatalogResult<Option<DatasetRevision>>>;

    fn list_revisions(&self, query: RevisionQuery) -> BoxFuture<'_, CatalogResult<RevisionPage>>;

    fn update_retention(
        &self,
        request: UpdateRetention,
    ) -> BoxFuture<'_, CatalogResult<DatasetRevision>>;

    fn claim_tasks(
        &self,
        request: ClaimTasks,
    ) -> BoxFuture<'_, CatalogResult<Vec<ReconciliationTask>>>;

    fn renew_lease(
        &self,
        lease: LeaseIdentity,
        lease_until: TimestampMillis,
        now: TimestampMillis,
    ) -> BoxFuture<'_, CatalogResult<ReconciliationTask>>;

    fn retry_task(&self, request: RetryTask) -> BoxFuture<'_, CatalogResult<()>>;

    fn mark_gc_pending(
        &self,
        lease: LeaseIdentity,
        reason: String,
        next_attempt_at: TimestampMillis,
        now: TimestampMillis,
    ) -> BoxFuture<'_, CatalogResult<()>>;

    fn complete_task(&self, request: CompleteTask) -> BoxFuture<'_, CatalogResult<()>>;
}
