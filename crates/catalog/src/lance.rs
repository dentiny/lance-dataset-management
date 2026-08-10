use crate::{BoxFuture, CatalogResult};
use dataset_manager_domain::BranchName;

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
    pub storage_bytes: u64,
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
