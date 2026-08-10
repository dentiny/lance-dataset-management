use dataset_manager_catalog::{
    CatalogError, CatalogErrorKind, CatalogResult, CostEstimationRequest, CostEstimator,
    LanceInspector, MetadataRepository, RegisterRevision, RevisionFilter, RevisionQuery,
    UpdateRetention,
};
use dataset_manager_domain::{
    BranchName, DatasetRevision, DatasetState, LanceDatasetVersionId, RetentionSeconds,
    SortDirection, SortField, StorageProvider, TimestampMillis,
};
use dataset_manager_grpc_api::v1::dataset_catalog_service_server::DatasetCatalogService;
use dataset_manager_grpc_api::v1::{
    self as proto, GetRevisionRequest, GetRevisionResponse, ListRevisionsRequest,
    ListRevisionsResponse, RegisterRevisionRequest, RegisterRevisionResponse,
    UpdateRetentionRequest, UpdateRetentionResponse,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tonic::{Request, Response, Status};

/// Coordinates Lance inspection, cost estimation, and catalog persistence.
#[derive(Clone)]
pub struct CatalogService {
    repository: Arc<dyn MetadataRepository>,
    inspector: Arc<dyn LanceInspector>,
    estimators: HashMap<StorageProvider, Arc<dyn CostEstimator>>,
}

impl CatalogService {
    /// Creates a catalog service with exactly one estimator per provider.
    ///
    /// # Errors
    ///
    /// Returns an error when an estimator provider is duplicated.
    pub fn new(
        repository: Arc<dyn MetadataRepository>,
        inspector: Arc<dyn LanceInspector>,
        estimators: impl IntoIterator<Item = Arc<dyn CostEstimator>>,
    ) -> CatalogResult<Self> {
        let mut by_provider = HashMap::new();
        for estimator in estimators {
            let provider = estimator.provider();
            if by_provider.insert(provider, estimator).is_some() {
                return Err(catalog_error(
                    CatalogErrorKind::InvalidInput,
                    "duplicate cost estimator provider",
                ));
            }
        }
        Ok(Self {
            repository,
            inspector,
            estimators: by_provider,
        })
    }
}

#[tonic::async_trait]
impl DatasetCatalogService for CatalogService {
    #[tracing::instrument(skip_all)]
    async fn register_revision(
        &self,
        request: Request<RegisterRevisionRequest>,
    ) -> Result<Response<RegisterRevisionResponse>, Status> {
        let request = request.into_inner();
        let key = revision_key(&request.root_uri, &request.branch, request.version)?;
        let provider = storage_provider(request.storage_provider)?;
        validate_registration(&request)?;

        let inspected = self
            .inspector
            .inspect_revision(&key.root_uri, &key.branch, key.version)
            .await
            .map_err(status)?;
        if !inspected.exists {
            return Err(Status::not_found("Lance revision not found"));
        }

        let estimator = self
            .estimators
            .get(&provider)
            .ok_or_else(|| Status::failed_precondition("storage provider is not configured"))?;
        let cost_estimate = estimator
            .estimate(CostEstimationRequest {
                provider,
                storage_bytes: inspected.storage_bytes,
            })
            .await
            .map_err(status)?;
        let registered_at = now()?;
        let revision = self
            .repository
            .register_revision(RegisterRevision {
                root_uri: key.root_uri,
                branch: key.branch,
                version: key.version,
                creation_timestamp: TimestampMillis(request.creation_timestamp_ms),
                creator: request.creator,
                pipeline_name: request.pipeline_name,
                retention: request.retention_seconds.map(RetentionSeconds),
                cost_estimate,
                registered_at,
            })
            .await
            .map_err(status)?;

        Ok(Response::new(RegisterRevisionResponse {
            revision: Some(proto_revision(revision)),
        }))
    }

    #[tracing::instrument(skip_all)]
    async fn list_revisions(
        &self,
        request: Request<ListRevisionsRequest>,
    ) -> Result<Response<ListRevisionsResponse>, Status> {
        let request = request.into_inner();
        validate_range(
            request.creation_timestamp_start_ms,
            request.creation_timestamp_end_ms,
            "creation timestamp",
        )?;
        validate_range(
            request.pending_deletion_timestamp_start_ms,
            request.pending_deletion_timestamp_end_ms,
            "pending deletion timestamp",
        )?;

        let revisions = self
            .repository
            .list_revisions(RevisionQuery {
                filter: RevisionFilter {
                    creator: request.creator,
                    creation_timestamp_start: request
                        .creation_timestamp_start_ms
                        .map(TimestampMillis),
                    creation_timestamp_end: request.creation_timestamp_end_ms.map(TimestampMillis),
                    pending_deletion_timestamp_start: request
                        .pending_deletion_timestamp_start_ms
                        .map(TimestampMillis),
                    pending_deletion_timestamp_end: request
                        .pending_deletion_timestamp_end_ms
                        .map(TimestampMillis),
                },
                sort: sort_field(request.sort)?,
                direction: sort_direction(request.direction)?,
            })
            .await
            .map_err(status)?
            .into_iter()
            .map(proto_revision)
            .collect();

        Ok(Response::new(ListRevisionsResponse { revisions }))
    }

    #[tracing::instrument(skip_all)]
    async fn get_revision(
        &self,
        request: Request<GetRevisionRequest>,
    ) -> Result<Response<GetRevisionResponse>, Status> {
        let key = required_key(request.into_inner().key)?;
        let revision = self
            .repository
            .get_revision(key)
            .await
            .map_err(status)?
            .ok_or_else(|| Status::not_found("dataset revision not found"))?;
        Ok(Response::new(GetRevisionResponse {
            revision: Some(proto_revision(revision)),
        }))
    }

    #[tracing::instrument(skip_all)]
    async fn update_retention(
        &self,
        request: Request<UpdateRetentionRequest>,
    ) -> Result<Response<UpdateRetentionResponse>, Status> {
        let request = request.into_inner();
        let key = required_key(request.key)?;
        let expected = TimestampMillis(request.expected_update_timestamp_ms);
        let current_time = now()?;
        let update_time = TimestampMillis(current_time.0.max(expected.0.saturating_add(1)));
        let revision = self
            .repository
            .update_retention(UpdateRetention {
                key,
                retention: request.retention_seconds.map(RetentionSeconds),
                expected_update_timestamp: expected,
                now: update_time,
            })
            .await
            .map_err(status)?;
        Ok(Response::new(UpdateRetentionResponse {
            revision: Some(proto_revision(revision)),
        }))
    }
}

fn validate_registration(request: &RegisterRevisionRequest) -> Result<(), Status> {
    if request.creator.is_empty() {
        return Err(Status::invalid_argument("creator must not be empty"));
    }
    Ok(())
}

fn required_key(
    key: Option<proto::LanceDatasetVersionId>,
) -> Result<LanceDatasetVersionId, Status> {
    let key = key.ok_or_else(|| Status::invalid_argument("revision key is required"))?;
    revision_key(&key.root_uri, &key.branch, key.version)
}

fn revision_key(
    root_uri: &str,
    branch: &str,
    version: u64,
) -> Result<LanceDatasetVersionId, Status> {
    let branch =
        BranchName::new(branch).map_err(|error| Status::invalid_argument(error.to_string()))?;
    LanceDatasetVersionId::new(root_uri, branch, version)
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

fn storage_provider(value: i32) -> Result<StorageProvider, Status> {
    match proto::StorageProvider::try_from(value) {
        Ok(proto::StorageProvider::Crusoe) => Ok(StorageProvider::Crusoe),
        Ok(proto::StorageProvider::Oracle) => Ok(StorageProvider::Oracle),
        Ok(proto::StorageProvider::Local) => Ok(StorageProvider::Local),
        Ok(proto::StorageProvider::Unspecified) | Err(_) => {
            Err(Status::invalid_argument("storage provider is required"))
        }
    }
}

fn sort_field(value: i32) -> Result<SortField, Status> {
    match proto::RevisionSortField::try_from(value) {
        Ok(proto::RevisionSortField::Unspecified | proto::RevisionSortField::CreationTimestamp) => {
            Ok(SortField::CreationTimestamp)
        }
        Ok(proto::RevisionSortField::PendingDeletionTimestamp) => {
            Ok(SortField::PendingDeletionTimestamp)
        }
        Ok(proto::RevisionSortField::EstimatedMonthlyCost) => Ok(SortField::EstimatedMonthlyCost),
        Err(_) => Err(Status::invalid_argument("unknown revision sort field")),
    }
}

fn sort_direction(value: i32) -> Result<SortDirection, Status> {
    match proto::SortDirection::try_from(value) {
        Ok(proto::SortDirection::Unspecified | proto::SortDirection::Descending) => {
            Ok(SortDirection::Descending)
        }
        Ok(proto::SortDirection::Ascending) => Ok(SortDirection::Ascending),
        Err(_) => Err(Status::invalid_argument("unknown sort direction")),
    }
}

fn validate_range(start: Option<i64>, end: Option<i64>, name: &str) -> Result<(), Status> {
    if matches!((start, end), (Some(start), Some(end)) if start > end) {
        return Err(Status::invalid_argument(format!(
            "{name} start must not exceed end"
        )));
    }
    Ok(())
}

fn proto_revision(revision: DatasetRevision) -> proto::DatasetRevision {
    proto::DatasetRevision {
        key: Some(proto::LanceDatasetVersionId {
            root_uri: revision.key.root_uri,
            branch: revision.key.branch.as_str().to_owned(),
            version: revision.key.version,
        }),
        creation_timestamp_ms: revision.creation_timestamp.0,
        creator: revision.creator,
        pipeline_name: revision.pipeline_name,
        retention_seconds: revision.retention.map(|retention| retention.0),
        pending_deletion_timestamp_ms: revision
            .pending_deletion_timestamp
            .map(|timestamp| timestamp.0),
        estimated_monthly_cost_microusd: revision.cost_estimate.monthly_cost.0,
        state: match revision.state {
            DatasetState::Active => proto::DatasetState::Active.into(),
            DatasetState::Expired => proto::DatasetState::Expired.into(),
            DatasetState::Deleted => proto::DatasetState::Deleted.into(),
        },
        registered_at_ms: revision.registered_at.0,
        update_timestamp_ms: revision.update_timestamp.0,
        actually_deleted_at_ms: revision.actually_deleted_at.map(|timestamp| timestamp.0),
        storage_bytes: revision.cost_estimate.storage_bytes,
    }
}

fn now() -> Result<TimestampMillis, Status> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Status::internal("system clock is before Unix epoch"))?;
    i64::try_from(duration.as_millis())
        .map(TimestampMillis)
        .map_err(|_| Status::internal("system timestamp exceeds i64"))
}

fn status(error: CatalogError) -> Status {
    match error.kind {
        CatalogErrorKind::Conflict => Status::aborted(error.message),
        CatalogErrorKind::FailedPrecondition | CatalogErrorKind::StaleLease => {
            Status::failed_precondition(error.message)
        }
        CatalogErrorKind::InvalidInput => Status::invalid_argument(error.message),
        CatalogErrorKind::NotFound => Status::not_found(error.message),
        CatalogErrorKind::Storage => Status::unavailable(error.message),
        CatalogErrorKind::Unsupported => Status::internal(error.message),
    }
}

fn catalog_error(kind: CatalogErrorKind, message: &str) -> CatalogError {
    CatalogError {
        kind,
        message: message.to_owned(),
    }
}
