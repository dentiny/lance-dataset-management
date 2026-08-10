use dataset_manager_catalog::{
    BoxFuture, CatalogError, CatalogErrorKind, CatalogResult, CleanupResult, LanceInspector,
    MetadataRepository, RevisionCleaner,
};
use dataset_manager_domain::LanceDatasetVersionId;
use std::sync::Arc;

/// Performs the cleanup step for one durably leased task.
pub trait TaskCleaner: Send + Sync {
    fn clean(&self, key: LanceDatasetVersionId) -> BoxFuture<'_, CatalogResult<CleanupResult>>;
}

/// Applies catalog and Lance topology safety checks before destructive cleanup.
pub struct SafetyCheckedCleaner {
    repository: Arc<dyn MetadataRepository>,
    inspector: Arc<dyn LanceInspector>,
    cleaner: Arc<dyn RevisionCleaner>,
}

impl SafetyCheckedCleaner {
    #[must_use]
    pub fn new(
        repository: Arc<dyn MetadataRepository>,
        inspector: Arc<dyn LanceInspector>,
        cleaner: Arc<dyn RevisionCleaner>,
    ) -> Self {
        Self {
            repository,
            inspector,
            cleaner,
        }
    }
}

impl TaskCleaner for SafetyCheckedCleaner {
    fn clean(&self, key: LanceDatasetVersionId) -> BoxFuture<'_, CatalogResult<CleanupResult>> {
        Box::pin(async move {
            if key.branch.as_str() == "main" {
                return Err(blocked("the main branch cannot be deleted"));
            }

            let snapshot = match self
                .inspector
                .inspect_branch(&key.root_uri, &key.branch)
                .await
            {
                Ok(snapshot) => snapshot,
                Err(error) if error.kind == CatalogErrorKind::NotFound => {
                    return Ok(CleanupResult {
                        branch_was_absent: true,
                        result_json: r#"{"branch_was_absent":true}"#.to_owned(),
                    });
                }
                Err(error) => return Err(error),
            };
            if snapshot.head_version != key.version {
                return Err(blocked("only the current branch head can be deleted"));
            }
            if !snapshot.child_branches.is_empty() {
                return Err(blocked("a branch with child branches cannot be deleted"));
            }
            if !snapshot.tagged_versions.is_empty() {
                return Err(blocked("a branch referenced by tags cannot be deleted"));
            }
            if self
                .repository
                .has_active_revisions_on_branch(key.clone())
                .await?
            {
                return Err(blocked(
                    "all managed revisions on the branch must be expired",
                ));
            }

            self.cleaner
                .delete_branch_version(&key.root_uri, snapshot)
                .await
        })
    }
}

fn blocked(message: &str) -> CatalogError {
    CatalogError {
        kind: CatalogErrorKind::FailedPrecondition,
        message: message.to_owned(),
    }
}
