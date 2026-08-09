//! Application ports shared by the manager, persistence adapters, and reconciler.

use dataset_manager_domain::{
    BranchName, DatasetId, DatasetRevision, MicroUsd, ReconciliationTask, RetentionSeconds,
    RevisionKey, SortDirection, SortField, TimestampMillis,
};
use std::error::Error;
use std::fmt::{Display, Formatter};
use std::future::Future;
use std::pin::Pin;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type CatalogResult<T> = Result<T, CatalogError>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogErrorKind {
    Conflict,
    InvalidInput,
    NotFound,
    Storage,
    StaleLease,
    Unsupported,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogError {
    pub kind: CatalogErrorKind,
    pub message: String,
}

impl Display for CatalogError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl Error for CatalogError {}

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
    pub estimated_monthly_cost: Option<MicroUsd>,
    pub cost_estimated_at: Option<TimestampMillis>,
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

/// Read-only Lance state required for registration, UI ancestry, and deletion checks.
pub trait LanceInspector: Send + Sync {
    fn inspect_revision(
        &self,
        root_uri: &str,
        branch: &BranchName,
        version: u64,
    ) -> BoxFuture<'_, CatalogResult<InspectedRevision>>;

    fn inspect_branch(
        &self,
        root_uri: &str,
        branch: &BranchName,
    ) -> BoxFuture<'_, CatalogResult<BranchSnapshot>>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InspectedRevision {
    pub manifest_id: Option<String>,
    pub exists: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BranchSnapshot {
    pub branch: BranchName,
    pub head_version: u64,
    pub child_branches: Vec<BranchName>,
    pub tagged_versions: Vec<u64>,
}

/// Destructive Lance operation. Implementations must revalidate before deleting.
pub trait RevisionCleaner: Send + Sync {
    fn delete_leaf_branch(
        &self,
        root_uri: &str,
        expected: BranchSnapshot,
    ) -> BoxFuture<'_, CatalogResult<CleanupResult>>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CleanupResult {
    pub branch_was_absent: bool,
    pub result_json: String,
}
