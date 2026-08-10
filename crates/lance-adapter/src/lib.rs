//! Lance inspection and leaf-branch cleanup adapter boundary.
//!
//! M2 adds read-only revision inspection. M5 adds destructive cleanup.

use dataset_manager_catalog::{
    BoxFuture, BranchSnapshot, CatalogError, CatalogErrorKind, CatalogResult, InspectedRevision,
    LanceInspector,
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

            if !allow_external_shallow_clones && !dataset.manifest().base_paths.is_empty() {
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
        _root_uri: &str,
        _branch: &BranchName,
    ) -> BoxFuture<'_, CatalogResult<BranchSnapshot>> {
        Box::pin(async {
            Err(catalog_error(
                CatalogErrorKind::Unsupported,
                "branch topology inspection arrives in M5",
            ))
        })
    }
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

fn catalog_error(kind: CatalogErrorKind, message: impl Into<String>) -> CatalogError {
    CatalogError {
        kind,
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::{LanceAdapterConfig, LanceDatasetAdapter};
    use dataset_manager_catalog::LanceInspector;
    use dataset_manager_domain::BranchName;
    use lance::Dataset;
    use lance::deps::arrow_array::{ArrayRef, Int32Array, RecordBatch, RecordBatchIterator};
    use lance::deps::arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;
    use tempfile::TempDir;

    #[tokio::test]
    async fn inspects_a_real_committed_revision() {
        let directory = TempDir::new().expect("temp directory");
        let uri = directory.path().join("example.lance");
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
        let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
        Dataset::write(reader, uri.to_str().expect("dataset URI"), None)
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
}
