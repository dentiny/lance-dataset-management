use crate::validation::{
    validate_get_request, validate_list_request, validate_registration_request,
    validate_update_retention_request,
};
use dataset_manager_catalog::{
    CatalogError, CatalogErrorKind, CatalogResult, CostEstimationRequest, CostEstimator,
    LanceInspector, MetadataRepository, RegisterRevision, UpdateRetention,
};
use dataset_manager_domain::{
    DatasetRevision, DatasetState, RetentionSeconds, StorageProvider, TimestampMillis,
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
    async fn register_revision(
        &self,
        request: Request<RegisterRevisionRequest>,
    ) -> Result<Response<RegisterRevisionResponse>, Status> {
        let request = request.into_inner();
        let validated = validate_registration_request(&request)?;
        let key = validated.key;
        let provider = validated.provider;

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

    async fn list_revisions(
        &self,
        request: Request<ListRevisionsRequest>,
    ) -> Result<Response<ListRevisionsResponse>, Status> {
        let request = request.into_inner();
        let revisions = self
            .repository
            .list_revisions(validate_list_request(&request)?)
            .await
            .map_err(status)?
            .into_iter()
            .map(proto_revision)
            .collect();

        Ok(Response::new(ListRevisionsResponse { revisions }))
    }

    async fn get_revision(
        &self,
        request: Request<GetRevisionRequest>,
    ) -> Result<Response<GetRevisionResponse>, Status> {
        let request = request.into_inner();
        let key = validate_get_request(&request)?;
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

    async fn update_retention(
        &self,
        request: Request<UpdateRetentionRequest>,
    ) -> Result<Response<UpdateRetentionResponse>, Status> {
        let request = request.into_inner();
        let key = validate_update_retention_request(&request)?;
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
        CatalogErrorKind::FailedPrecondition
        | CatalogErrorKind::StaleLease
        | CatalogErrorKind::Unsupported => Status::failed_precondition(error.message),
        CatalogErrorKind::InvalidInput => Status::invalid_argument(error.message),
        CatalogErrorKind::NotFound => Status::not_found(error.message),
        CatalogErrorKind::Storage => Status::unavailable(error.message),
    }
}

fn catalog_error(kind: CatalogErrorKind, message: &str) -> CatalogError {
    CatalogError {
        kind,
        message: message.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::{catalog_error, status};
    use dataset_manager_catalog::CatalogErrorKind;
    use tonic::Code;

    #[test]
    fn unsupported_catalog_errors_are_failed_preconditions() {
        let status = status(catalog_error(
            CatalogErrorKind::Unsupported,
            "unsupported dataset",
        ));

        assert_eq!(status.code(), Code::FailedPrecondition);
    }
}
