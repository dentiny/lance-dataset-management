use crate::{BoxFuture, CatalogResult};
use dataset_manager_domain::BranchName;

/// Read-only Lance state required for registration.
pub trait LanceInspector: Send + Sync {
    fn inspect_revision(
        &self,
        root_uri: &str,
        branch: &BranchName,
        version: u64,
    ) -> BoxFuture<'_, CatalogResult<InspectedRevision>>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InspectedRevision {
    pub storage_bytes: u64,
    pub exists: bool,
}

/// Destructive Lance branch operation.
pub trait RevisionCleaner: Send + Sync {
    fn delete_branch(
        &self,
        root_uri: &str,
        branch: &BranchName,
    ) -> BoxFuture<'_, CatalogResult<CleanupResult>>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CleanupResult {
    pub branch_was_absent: bool,
    pub result_json: String,
}
