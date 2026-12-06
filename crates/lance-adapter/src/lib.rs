//! Lance inspection and branch cleanup adapter boundary.
//!
//! M2 adds read-only revision inspection. M4 adds destructive cleanup.

use dataset_manager_catalog::{
    BoxFuture, CatalogError, CatalogErrorKind, CatalogResult, CleanupResult, InspectedRevision,
    LanceInspector, RevisionCleaner,
};
use dataset_manager_domain::BranchName;
use futures::StreamExt;
use lance::{Dataset, Error as LanceError, index::DatasetIndexExt};
use lance_table::io::deletion::deletion_file_path;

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
}

impl RevisionCleaner for LanceDatasetAdapter {
    fn delete_branch(
        &self,
        root_uri: &str,
        branch: &BranchName,
    ) -> BoxFuture<'_, CatalogResult<CleanupResult>> {
        let root_uri = root_uri.to_owned();
        let branch = branch.as_str().to_owned();
        Box::pin(async move {
            let mut dataset = Dataset::open(&root_uri)
                .await
                .map_err(|error| lance_error(&error))?;
            dataset
                .delete_branch(&branch)
                .await
                .map_err(|error| lance_error(&error))?;
            Ok(CleanupResult {
                branch_was_absent: false,
                result_json: r#"{"branch_was_absent":false}"#.to_owned(),
            })
        })
    }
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
    let object_store = dataset
        .object_store(None)
        .await
        .map_err(|error| lance_error(&error))?;
    let mut total = 0;
    let mut missing_size_objects = Vec::new();
    match dataset.manifest_location().size {
        Some(size) => total = checked_add(total, size)?,
        None => missing_size_objects.push((
            object_store.clone(),
            dataset.manifest_location().path.clone(),
        )),
    }

    for fragment in manifest.fragments.iter() {
        // Inline row IDs and deletion vectors are counted with the manifest.
        // Spilled row IDs are stored in one of the fragment's data files.
        for file in &fragment.files {
            match file.file_size_bytes.get() {
                Some(size) => total = checked_add(total, size.get())?,
                None => missing_size_objects.push(
                    dataset
                        .resolve_data_file_location(file)
                        .await
                        .map_err(|error| lance_error(&error))?,
                ),
            }
        }

        if let Some(deletion) = &fragment.deletion_file
            && deletion.inline.is_none()
        {
            let (store, base) = if let Some(base_id) = deletion.base_id {
                let base = manifest.base_paths.get(&base_id).ok_or_else(|| {
                    catalog_error(
                        CatalogErrorKind::Storage,
                        format!("missing deletion base {base_id}"),
                    )
                })?;
                let path = base
                    .extract_path(dataset.session().store_registry())
                    .map_err(|error| lance_error(&error))?;
                let store = dataset
                    .object_store(Some(base_id))
                    .await
                    .map_err(|error| lance_error(&error))?;
                (store, path)
            } else {
                (object_store.clone(), dataset.branch_location().path)
            };
            missing_size_objects.push((store, deletion_file_path(&base, fragment.id, deletion)));
        }
    }

    let mut sizes =
        futures::stream::iter(missing_size_objects)
            .map(|(store, path)| async move {
                store.size(&path).await.map_err(|error| lance_error(&error))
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
        let index_directory = dataset.indices_dir().join(index.uuid.to_string());
        let mut entries = object_store.read_dir_all(&index_directory, None);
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

fn catalog_error(kind: CatalogErrorKind, message: impl Into<String>) -> CatalogError {
    CatalogError {
        kind,
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::{LanceAdapterConfig, LanceDatasetAdapter};
    use dataset_manager_catalog::{LanceInspector, RevisionCleaner};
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
    async fn deletes_a_real_lance_branch() {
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

        let result = adapter
            .delete_branch(root_uri, &feature)
            .await
            .expect("delete branch");
        assert!(!result.branch_was_absent);
        assert!(
            dataset
                .list_branches()
                .await
                .expect("list branches")
                .is_empty()
        );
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
