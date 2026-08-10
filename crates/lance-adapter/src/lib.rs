//! Lance inspection and leaf-branch cleanup adapter boundary.
//!
//! M2 adds read-only revision inspection. M5 adds destructive cleanup.

use dataset_manager_catalog::{
    BoxFuture, BranchSnapshot, CatalogError, CatalogErrorKind, CatalogResult, CleanupResult,
    InspectedRevision, LanceInspector, RevisionCleaner,
};
use dataset_manager_domain::BranchName;
use futures::StreamExt;
use lance::{Dataset, Error as LanceError};
use lance_index::DatasetIndexExt;
use lance_table::format::RowIdMeta;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct LanceAdapterConfig {
    /// External-root shallow clones are intentionally unsupported in V1.
    pub allow_external_shallow_clones: bool,
}

#[derive(Debug)]
pub struct LanceDatasetAdapter {
    config: LanceAdapterConfig,
}

impl LanceDatasetAdapter {
    #[must_use]
    pub fn new(config: LanceAdapterConfig) -> Self {
        Self { config }
    }
}

impl LanceInspector for LanceDatasetAdapter {
    fn inspect_revision(
        &self,
        root_uri: &str,
        branch: &BranchName,
        version: u64,
    ) -> BoxFuture<'_, CatalogResult<InspectedRevision>> {
        let root_uri = root_uri.to_owned();
        let branch = branch.as_str().to_owned();
        let allow_external_shallow_clones = self.config.allow_external_shallow_clones;
        Box::pin(async move {
            let dataset = match Dataset::open(&root_uri).await {
                Ok(dataset) => dataset,
                Err(error) if is_not_found(&error) => {
                    return Ok(InspectedRevision {
                        storage_bytes: 0,
                        exists: false,
                    });
                }
                Err(error) => return Err(lance_error(&error)),
            };
            let dataset = match dataset.checkout_version((branch.as_str(), version)).await {
                Ok(dataset) => dataset,
                Err(error) if is_not_found(&error) => {
                    return Ok(InspectedRevision {
                        storage_bytes: 0,
                        exists: false,
                    });
                }
                Err(error) => return Err(lance_error(&error)),
            };

            if !allow_external_shallow_clones && has_external_base_path(&dataset, &root_uri) {
                return Err(catalog_error(
                    CatalogErrorKind::Unsupported,
                    "external-root shallow clones are not supported",
                ));
            }

            Ok(InspectedRevision {
                storage_bytes: revision_storage_bytes(&dataset).await?,
                exists: true,
            })
        })
    }

    fn inspect_branch(
        &self,
        root_uri: &str,
        branch: &BranchName,
    ) -> BoxFuture<'_, CatalogResult<BranchSnapshot>> {
        let root_uri = root_uri.to_owned();
        let branch = branch.clone();
        let allow_external_shallow_clones = self.config.allow_external_shallow_clones;
        Box::pin(
            async move { inspect_branch(&root_uri, branch, allow_external_shallow_clones).await },
        )
    }
}

impl RevisionCleaner for LanceDatasetAdapter {
    fn delete_branch_version(
        &self,
        root_uri: &str,
        expected: BranchSnapshot,
    ) -> BoxFuture<'_, CatalogResult<CleanupResult>> {
        let root_uri = root_uri.to_owned();
        let allow_external_shallow_clones = self.config.allow_external_shallow_clones;
        Box::pin(async move {
            if expected.branch.as_str() == "main" {
                return Err(blocked("the main branch cannot be deleted"));
            }
            if !expected.child_branches.is_empty() {
                return Err(blocked("a branch with child branches cannot be deleted"));
            }
            if !expected.tagged_versions.is_empty() {
                return Err(blocked("a branch referenced by tags cannot be deleted"));
            }

            let current = match inspect_branch(
                &root_uri,
                expected.branch.clone(),
                allow_external_shallow_clones,
            )
            .await
            {
                Ok(current) => current,
                Err(error) if error.kind == CatalogErrorKind::NotFound => {
                    return Ok(CleanupResult {
                        branch_was_absent: true,
                        result_json: r#"{"branch_was_absent":true}"#.to_owned(),
                    });
                }
                Err(error) => return Err(error),
            };
            if current != expected {
                return Err(blocked(
                    "branch topology changed after reconciliation inspection",
                ));
            }

            let mut dataset = Dataset::open(&root_uri)
                .await
                .map_err(|error| lance_error(&error))?;
            match dataset.delete_branch(expected.branch.as_str()).await {
                Ok(()) => Ok(CleanupResult {
                    branch_was_absent: false,
                    result_json: format!(
                        r#"{{"branch_was_absent":false,"deleted_head_version":{}}}"#,
                        expected.head_version
                    ),
                }),
                Err(error) if is_not_found(&error) => Ok(CleanupResult {
                    branch_was_absent: true,
                    result_json: r#"{"branch_was_absent":true}"#.to_owned(),
                }),
                Err(error) => Err(lance_error(&error)),
            }
        })
    }
}

async fn inspect_branch(
    root_uri: &str,
    branch: BranchName,
    allow_external_shallow_clones: bool,
) -> CatalogResult<BranchSnapshot> {
    let dataset = Dataset::open(root_uri).await.map_err(|error| {
        if is_not_found(&error) {
            catalog_error(CatalogErrorKind::NotFound, error.to_string())
        } else {
            lance_error(&error)
        }
    })?;
    let branches = dataset
        .list_branches()
        .await
        .map_err(|error| lance_error(&error))?;
    let is_main = branch.as_str() == "main";
    if !is_main && !branches.contains_key(branch.as_str()) {
        return Err(catalog_error(
            CatalogErrorKind::NotFound,
            format!("branch {} does not exist", branch.as_str()),
        ));
    }

    let checked_out = if is_main {
        dataset.clone()
    } else {
        dataset
            .checkout_branch(branch.as_str())
            .await
            .map_err(|error| lance_error(&error))?
    };
    if !allow_external_shallow_clones && has_external_base_path(&checked_out, root_uri) {
        return Err(catalog_error(
            CatalogErrorKind::Unsupported,
            "external-root shallow clones are not supported",
        ));
    }

    let mut child_branches = branches
        .into_iter()
        .filter(|(name, contents)| {
            branch_reference_matches(contents.parent_branch.as_deref(), branch.as_str())
                || is_path_child(branch.as_str(), name)
        })
        .map(|(name, _)| {
            BranchName::new(name)
                .map_err(|error| catalog_error(CatalogErrorKind::Storage, error.to_string()))
        })
        .collect::<CatalogResult<Vec<_>>>()?;
    child_branches.sort_by(|left, right| left.as_str().cmp(right.as_str()));

    let tags = dataset
        .tags()
        .list()
        .await
        .map_err(|error| lance_error(&error))?;
    let mut tagged_versions = tags
        .values()
        .filter(|contents| branch_reference_matches(contents.branch.as_deref(), branch.as_str()))
        .map(|contents| contents.version)
        .collect::<Vec<_>>();
    tagged_versions.sort_unstable();

    Ok(BranchSnapshot {
        branch,
        head_version: checked_out.version().version,
        child_branches,
        tagged_versions,
    })
}

fn branch_reference_matches(reference: Option<&str>, branch: &str) -> bool {
    match reference {
        Some(reference) => reference == branch,
        None => branch == "main",
    }
}

fn is_path_child(parent: &str, candidate: &str) -> bool {
    candidate
        .strip_prefix(parent)
        .is_some_and(|suffix| suffix.starts_with('/'))
}

fn has_external_base_path(dataset: &Dataset, root_uri: &str) -> bool {
    let root = root_uri.trim_end_matches('/');
    dataset.manifest().base_paths.values().any(|base| {
        let path = base.path.trim_end_matches('/');
        path != root
            && !path
                .strip_prefix(root)
                .is_some_and(|suffix| suffix.starts_with('/'))
    })
}

async fn revision_storage_bytes(dataset: &Dataset) -> CatalogResult<u64> {
    let manifest = dataset.manifest();
    let mut total = 0;
    let mut missing_size_paths = Vec::new();
    match dataset.manifest_location().size {
        Some(size) => total = checked_add(total, size)?,
        None => missing_size_paths.push(dataset.manifest_location().path.clone()),
    }

    for fragment in manifest.fragments.iter() {
        for file in &fragment.files {
            match file.file_size_bytes.get() {
                Some(size) => total = checked_add(total, size.get())?,
                None => missing_size_paths.push(dataset.data_dir().child(file.path.as_str())),
            }
        }

        if let Some(deletion) = &fragment.deletion_file {
            let filename = format!(
                "{}-{}-{}.{}",
                fragment.id,
                deletion.read_version,
                deletion.id,
                deletion.file_type.suffix()
            );
            missing_size_paths.push(dataset.deletions_dir().child(filename));
        }

        if let Some(RowIdMeta::External(file)) = &fragment.row_id_meta {
            total = checked_add(total, file.size)?;
        }
    }

    let object_store = dataset.object_store();
    let mut sizes = futures::stream::iter(missing_size_paths)
        .map(|path| async move {
            object_store
                .size(&path)
                .await
                .map_err(|error| lance_error(&error))
        })
        .buffer_unordered(object_store.io_parallelism());
    while let Some(size) = sizes.next().await {
        total = checked_add(total, size?)?;
    }

    let indices = dataset
        .load_indices()
        .await
        .map_err(|error| lance_error(&error))?;
    for index in indices.iter() {
        let index_directory = dataset.indices_dir().child(index.uuid.to_string());
        let mut entries = dataset.object_store().read_dir_all(&index_directory, None);
        while let Some(entry) = entries.next().await {
            let entry = entry.map_err(|error| lance_error(&error))?;
            total = checked_add(total, entry.size)?;
        }
    }
    Ok(total)
}

fn checked_add(total: u64, size: u64) -> CatalogResult<u64> {
    total.checked_add(size).ok_or_else(|| {
        catalog_error(
            CatalogErrorKind::Storage,
            "revision storage size exceeds u64",
        )
    })
}

fn is_not_found(error: &LanceError) -> bool {
    matches!(
        error,
        LanceError::DatasetNotFound { .. }
            | LanceError::NotFound { .. }
            | LanceError::RefNotFound { .. }
            | LanceError::VersionNotFound { .. }
    )
}

fn lance_error(error: &LanceError) -> CatalogError {
    catalog_error(CatalogErrorKind::Storage, error.to_string())
}

fn blocked(message: impl Into<String>) -> CatalogError {
    catalog_error(CatalogErrorKind::FailedPrecondition, message)
}

fn catalog_error(kind: CatalogErrorKind, message: impl Into<String>) -> CatalogError {
    CatalogError {
        kind,
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::{LanceAdapterConfig, LanceDatasetAdapter};
    use dataset_manager_catalog::{CatalogErrorKind, LanceInspector, RevisionCleaner};
    use dataset_manager_domain::BranchName;
    use lance::Dataset;
    use lance::deps::arrow_array::{
        ArrayRef, Int32Array, RecordBatch, RecordBatchIterator, RecordBatchReader,
    };
    use lance::deps::arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;
    use tempfile::TempDir;

    #[tokio::test]
    async fn inspects_a_real_committed_revision() {
        let directory = TempDir::new().expect("temp directory");
        let uri = directory.path().join("example.lance");
        Dataset::write(test_reader(), uri.to_str().expect("dataset URI"), None)
            .await
            .expect("write Lance dataset");

        let adapter = LanceDatasetAdapter::new(LanceAdapterConfig::default());
        let inspected = adapter
            .inspect_revision(uri.to_str().expect("dataset URI"), &BranchName::main(), 1)
            .await
            .expect("inspect revision");
        assert!(inspected.exists);
        assert!(inspected.storage_bytes > 0);

        let missing = adapter
            .inspect_revision(uri.to_str().expect("dataset URI"), &BranchName::main(), 99)
            .await
            .expect("inspect missing revision");
        assert!(!missing.exists);
    }

    #[tokio::test]
    async fn inspects_and_deletes_only_an_unchanged_leaf_branch() {
        let directory = TempDir::new().expect("temp directory");
        let uri = directory.path().join("branches.lance");
        let root_uri = uri.to_str().expect("dataset URI");
        let mut dataset = Dataset::write(test_reader(), root_uri, None)
            .await
            .expect("write Lance dataset");
        let feature = BranchName::new("feature").expect("branch");
        dataset
            .create_branch(feature.as_str(), 1, None)
            .await
            .expect("create branch");

        let adapter = LanceDatasetAdapter::new(LanceAdapterConfig::default());
        let inspected = adapter
            .inspect_revision(root_uri, &feature, 1)
            .await
            .expect("ordinary Lance branches are supported");
        assert!(inspected.exists);

        let snapshot = adapter
            .inspect_branch(root_uri, &feature)
            .await
            .expect("inspect branch");
        assert_eq!(snapshot.head_version, 1);
        assert!(snapshot.child_branches.is_empty());
        assert!(snapshot.tagged_versions.is_empty());

        let result = adapter
            .delete_branch_version(root_uri, snapshot)
            .await
            .expect("delete unchanged leaf");
        assert!(!result.branch_was_absent);
        assert!(
            dataset
                .list_branches()
                .await
                .expect("list branches")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn detects_topology_changes_and_protected_references() {
        let directory = TempDir::new().expect("temp directory");
        let uri = directory.path().join("topology.lance");
        let root_uri = uri.to_str().expect("dataset URI");
        let mut dataset = Dataset::write(test_reader(), root_uri, None)
            .await
            .expect("write Lance dataset");
        let mut branch = dataset
            .create_branch("feature", 1, None)
            .await
            .expect("create branch");
        let adapter = LanceDatasetAdapter::new(LanceAdapterConfig::default());
        let expected = adapter
            .inspect_branch(root_uri, &BranchName::new("feature").expect("branch"))
            .await
            .expect("initial topology");

        branch
            .tags()
            .create("keep", ("feature", 1))
            .await
            .expect("create tag");
        branch
            .create_branch("feature/child", ("feature", 1), None)
            .await
            .expect("create child");
        dataset
            .create_branch("feature/path-child", 1, None)
            .await
            .expect("create path-nested branch from main");
        let current = adapter
            .inspect_branch(root_uri, &BranchName::new("feature").expect("branch"))
            .await
            .expect("updated topology");
        assert_eq!(
            current
                .child_branches
                .iter()
                .map(BranchName::as_str)
                .collect::<Vec<_>>(),
            vec!["feature/child", "feature/path-child"]
        );
        assert_eq!(current.tagged_versions, vec![1]);

        let error = adapter
            .delete_branch_version(root_uri, expected)
            .await
            .expect_err("changed topology blocks deletion");
        assert_eq!(error.kind, CatalogErrorKind::FailedPrecondition);

        let main_error = adapter
            .delete_branch_version(
                root_uri,
                adapter
                    .inspect_branch(root_uri, &BranchName::main())
                    .await
                    .expect("inspect main"),
            )
            .await
            .expect_err("main is protected");
        assert_eq!(main_error.kind, CatalogErrorKind::FailedPrecondition);
    }

    fn test_reader() -> impl RecordBatchReader + Send {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef],
        )
        .expect("record batch");
        RecordBatchIterator::new(vec![Ok(batch)], schema)
    }
}
