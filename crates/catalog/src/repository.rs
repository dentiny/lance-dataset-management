//! Persistence contract for catalog metadata and reconciliation work.
//!
//! This module defines the commands, queries, and [`MetadataRepository`] port
//! used by the manager and reconciler. Backend crates implement the port with
//! their own transaction and locking semantics; this module contains no SQL or
//! database-specific types.

use crate::{BoxFuture, CatalogResult};
use dataset_manager_domain::{
    BranchName, CostEstimate, DatasetRevision, LanceDatasetVersionId, ReconciliationTask,
    RetentionSeconds, SortDirection, SortField, TimestampMillis,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RegisterRevision {
    pub root_uri: String,
    pub branch: BranchName,
    pub version: u64,
    pub creation_timestamp: TimestampMillis,
    pub creator: String,
    pub pipeline_name: Option<String>,
    /// `None` means the revision is retained forever.
    pub retention: Option<RetentionSeconds>,
    pub cost_estimate: CostEstimate,
    pub registered_at: TimestampMillis,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RevisionFilter {
    pub creator: Option<String>,
    pub creation_timestamp_start: Option<TimestampMillis>,
    pub creation_timestamp_end: Option<TimestampMillis>,
    pub pending_deletion_timestamp_start: Option<TimestampMillis>,
    pub pending_deletion_timestamp_end: Option<TimestampMillis>,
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

/// Persistence operations whose transaction and locking semantics are
/// implemented per backend.
///
/// Implementations must preserve the documented atomicity and lifecycle
/// behavior even when their physical schemas differ.
pub trait MetadataRepository: Send + Sync {
    /// Atomically inserts one active revision and, for finite retention, its
    /// scheduled reconciliation task.
    ///
    /// Forever-retained revisions have no reconciliation task. The caller must
    /// provide a complete cost estimate and a revision that already exists in
    /// Lance.
    ///
    /// # Errors
    ///
    /// Returns [`crate::CatalogErrorKind::Conflict`] when the natural revision
    /// key already exists, or another catalog error when validation or storage
    /// fails. No partial row may remain after an error.
    fn register_revision(
        &self,
        request: RegisterRevision,
    ) -> BoxFuture<'_, CatalogResult<DatasetRevision>>;

    /// Gets one revision by its `(root_uri, branch, version)` natural key.
    ///
    /// A missing revision returns `Ok(None)`.
    ///
    /// # Errors
    ///
    /// Returns an error when the backend cannot execute or decode the query.
    fn get_revision(
        &self,
        key: LanceDatasetVersionId,
    ) -> BoxFuture<'_, CatalogResult<Option<DatasetRevision>>>;

    /// Lists at most 50 revisions using inclusive timestamp-range filters.
    ///
    /// Results use the requested primary sort followed by deterministic
    /// `root_uri`, branch, and version tie-breakers. A pending-deletion filter
    /// excludes forever-retained revisions because they have no pending
    /// deletion timestamp.
    ///
    /// # Errors
    ///
    /// Returns an error when the backend cannot execute or decode the query.
    fn list_revisions(
        &self,
        query: RevisionQuery,
    ) -> BoxFuture<'_, CatalogResult<Vec<DatasetRevision>>>;

    /// Atomically changes retention for an active revision using timestamp
    /// compare-and-swap.
    ///
    /// `expected_update_timestamp` must match the stored value and `now` must
    /// be strictly newer. Finite retention creates or reschedules the task;
    /// forever retention removes it.
    ///
    /// # Errors
    ///
    /// Returns `NotFound` for an unknown key, `Conflict` for a stale timestamp,
    /// `FailedPrecondition` after the revision leaves `active`, or
    /// `InvalidInput` when `now` is not strictly newer.
    fn update_retention(
        &self,
        request: UpdateRetention,
    ) -> BoxFuture<'_, CatalogResult<DatasetRevision>>;

    /// Atomically leases up to `limit` scheduled tasks due at or before `now`
    /// and changes their active revisions to expired.
    ///
    /// Claimed tasks receive the supplied exclusive lease deadline. V1 does not
    /// reclaim expired leases automatically.
    ///
    /// # Errors
    ///
    /// Returns `InvalidInput` when the limit is zero or the lease deadline is
    /// not after `now`, and returns a storage error if the atomic claim fails.
    fn claim_tasks(
        &self,
        request: ClaimTasks,
    ) -> BoxFuture<'_, CatalogResult<Vec<ReconciliationTask>>>;

    /// Marks an actively leased task as terminally failed.
    ///
    /// The lease is cleared, the error is retained as its status reason, and
    /// the associated revision remains expired.
    ///
    /// # Errors
    ///
    /// Returns `StaleLease` when the task is not leased or its lease expired.
    fn fail_task(&self, request: FailTask) -> BoxFuture<'_, CatalogResult<()>>;

    /// Marks an actively leased task as blocked by a cleanup safety condition.
    ///
    /// The lease is cleared, the reason is retained, and no physical deletion
    /// is recorded. The associated revision remains expired.
    ///
    /// # Errors
    ///
    /// Returns `StaleLease` when the task is not leased or its lease expired.
    fn mark_gc_pending(
        &self,
        key: LanceDatasetVersionId,
        reason: String,
        now: TimestampMillis,
    ) -> BoxFuture<'_, CatalogResult<()>>;

    /// Atomically records successful cleanup and marks the revision deleted.
    ///
    /// The task becomes succeeded, its result is stored, the lease is cleared,
    /// and `actually_deleted_at` is copied to the revision tombstone.
    ///
    /// # Errors
    ///
    /// Returns `StaleLease` when the task is not actively leased at completion,
    /// or another catalog error when the result or atomic update is invalid.
    fn complete_task(&self, request: CompleteTask) -> BoxFuture<'_, CatalogResult<()>>;
}
