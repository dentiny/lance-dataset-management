use dataset_manager_catalog::{BoxFuture, CatalogResult, CleanupResult, RevisionCleaner};
use dataset_manager_domain::LanceDatasetVersionId;

/// Performs the cleanup step for one durably leased task.
pub trait TaskCleaner: Send + Sync {
    fn clean(&self, key: LanceDatasetVersionId) -> BoxFuture<'_, CatalogResult<CleanupResult>>;
}

impl<T> TaskCleaner for T
where
    T: RevisionCleaner,
{
    fn clean(&self, key: LanceDatasetVersionId) -> BoxFuture<'_, CatalogResult<CleanupResult>> {
        Box::pin(async move { self.delete_branch(&key.root_uri, &key.branch).await })
    }
}
