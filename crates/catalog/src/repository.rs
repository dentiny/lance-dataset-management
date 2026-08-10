//! Persistence contract for catalog metadata and reconciliation work.
//!
//! This module defines the commands, queries, and [`MetadataRepository`] port
//! used by the manager and reconciler. Backend crates implement the port with
//! their own transaction and locking semantics; this module contains no SQL or
//! database-specific types.

use crate::{BoxFuture, CatalogResult};
use dataset_manager_domain::{
    BranchName, DatasetId, DatasetRevision, LanceDatasetVersionId, ReconciliationTask,
    RetentionSeconds, SortDirection, SortField, StorageProvider, TimestampMillis,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RegisterRevision {
    /// Omitted for the first registered revision at a new root.
    pub dataset_id: Option<DatasetId>,
    pub root_uri: String,
    pub branch: BranchName,
    pub version: u64,
    pub creation_timestamp: TimestampMillis,
    pub creator: String,
    pub pipeline_name: Option<String>,
    /// `None` means the revision is retained forever.
    pub retention: Option<RetentionSeconds>,
    pub storage_provider: StorageProvider,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RevisionFilter {
    pub dataset_id: Option<DatasetId>,
    pub creator: Option<String>,
    pub creation_timestamp_start: Option<TimestampMillis>,
    pub creation_timestamp_end: Option<TimestampMillis>,
    pub deletion_at_start: Option<TimestampMillis>,
    pub deletion_at_end: Option<TimestampMillis>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RevisionQuery {
    pub filter: RevisionFilter,
    pub sort: SortField,
    pub direction: SortDirection,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UpdateRetention {
    pub key: LanceDatasetVersionId,
    /// `None` changes the revision to retain forever.
    pub retention: Option<RetentionSeconds>,
    pub expected_update_timestamp: TimestampMillis,
    pub updated_by: String,
    pub now: TimestampMillis,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClaimTasks {
    pub now: TimestampMillis,
    pub lease_until: TimestampMillis,
    pub limit: u16,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FailTask {
    pub key: LanceDatasetVersionId,
    pub error: String,
    pub now: TimestampMillis,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompleteTask {
    pub key: LanceDatasetVersionId,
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
        key: LanceDatasetVersionId,
    ) -> BoxFuture<'_, CatalogResult<Option<DatasetRevision>>>;

    /// Returns at most the V1 fixed limit of 50 revisions.
    fn list_revisions(
        &self,
        query: RevisionQuery,
    ) -> BoxFuture<'_, CatalogResult<Vec<DatasetRevision>>>;

    fn update_retention(
        &self,
        request: UpdateRetention,
    ) -> BoxFuture<'_, CatalogResult<DatasetRevision>>;

    /// Leases due tasks and atomically changes their active datasets to expired.
    fn claim_tasks(
        &self,
        request: ClaimTasks,
    ) -> BoxFuture<'_, CatalogResult<Vec<ReconciliationTask>>>;

    fn fail_task(&self, request: FailTask) -> BoxFuture<'_, CatalogResult<()>>;

    fn mark_gc_pending(
        &self,
        key: LanceDatasetVersionId,
        reason: String,
        now: TimestampMillis,
    ) -> BoxFuture<'_, CatalogResult<()>>;

    fn complete_task(&self, request: CompleteTask) -> BoxFuture<'_, CatalogResult<()>>;
}
