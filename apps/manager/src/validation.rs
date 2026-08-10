use dataset_manager_catalog::{RevisionFilter, RevisionQuery};
use dataset_manager_domain::{
    BranchName, LanceDatasetVersionId, SortDirection, SortField, StorageProvider, TimestampMillis,
};
use dataset_manager_grpc_api::v1::{
    self as proto, GetRevisionRequest, ListRevisionsRequest, RegisterRevisionRequest,
    UpdateRetentionRequest,
};
use tonic::Status;

pub(crate) struct ValidatedRegistration {
    pub key: LanceDatasetVersionId,
    pub provider: StorageProvider,
}

pub(crate) fn validate_registration_request(
    request: &RegisterRevisionRequest,
) -> Result<ValidatedRegistration, Status> {
    validate_required_text(&request.creator, "creator")?;
    validate_optional_text(request.pipeline_name.as_deref(), "pipeline name")?;
    validate_pending_deletion_timestamp(request.creation_timestamp_ms, request.retention_seconds)?;

    Ok(ValidatedRegistration {
        key: revision_key(&request.root_uri, &request.branch, request.version)?,
        provider: storage_provider(request.storage_provider)?,
    })
}

pub(crate) fn validate_list_request(
    request: &ListRevisionsRequest,
) -> Result<RevisionQuery, Status> {
    validate_optional_text(request.creator.as_deref(), "creator")?;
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

    Ok(RevisionQuery {
        filter: RevisionFilter {
            creator: request.creator.clone(),
            creation_timestamp_start: request.creation_timestamp_start_ms.map(TimestampMillis),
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
}

pub(crate) fn validate_get_request(
    request: &GetRevisionRequest,
) -> Result<LanceDatasetVersionId, Status> {
    required_key(request.key.as_ref())
}

pub(crate) fn validate_update_retention_request(
    request: &UpdateRetentionRequest,
) -> Result<LanceDatasetVersionId, Status> {
    if request.expected_update_timestamp_ms < 0 {
        return Err(Status::invalid_argument(
            "expected update timestamp must not be negative",
        ));
    }
    required_key(request.key.as_ref())
}

fn required_key(
    key: Option<&proto::LanceDatasetVersionId>,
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

fn validate_required_text(value: &str, name: &str) -> Result<(), Status> {
    if value.trim().is_empty() {
        return Err(Status::invalid_argument(format!(
            "{name} must not be empty"
        )));
    }
    Ok(())
}

fn validate_optional_text(value: Option<&str>, name: &str) -> Result<(), Status> {
    if let Some(value) = value {
        validate_required_text(value, name)?;
    }
    Ok(())
}

fn validate_range(start: Option<i64>, end: Option<i64>, name: &str) -> Result<(), Status> {
    if matches!((start, end), (Some(start), Some(end)) if start > end) {
        return Err(Status::invalid_argument(format!(
            "{name} start must not exceed end"
        )));
    }
    Ok(())
}

fn validate_pending_deletion_timestamp(
    creation_timestamp_ms: i64,
    retention_seconds: Option<u64>,
) -> Result<(), Status> {
    let Some(retention_seconds) = retention_seconds else {
        return Ok(());
    };
    let timestamp =
        i128::from(creation_timestamp_ms) + i128::from(retention_seconds) * i128::from(1_000);
    i64::try_from(timestamp)
        .map(|_| ())
        .map_err(|_| Status::invalid_argument("retention produces an invalid deletion timestamp"))
}

#[cfg(test)]
mod tests {
    use super::{
        validate_get_request, validate_list_request, validate_registration_request,
        validate_update_retention_request,
    };
    use dataset_manager_grpc_api::v1::{
        GetRevisionRequest, LanceDatasetVersionId, ListRevisionsRequest, RegisterRevisionRequest,
        StorageProvider, UpdateRetentionRequest,
    };

    #[test]
    fn validates_every_request_type() {
        let registration = RegisterRevisionRequest {
            root_uri: "file:///dataset".to_owned(),
            branch: "main".to_owned(),
            version: 1,
            creation_timestamp_ms: i64::MAX,
            creator: " ".to_owned(),
            pipeline_name: None,
            retention_seconds: Some(1),
            storage_provider: StorageProvider::Local.into(),
        };
        assert!(validate_registration_request(&registration).is_err());

        let listing = ListRevisionsRequest {
            creation_timestamp_start_ms: Some(2),
            creation_timestamp_end_ms: Some(1),
            ..Default::default()
        };
        assert!(validate_list_request(&listing).is_err());

        assert!(validate_get_request(&GetRevisionRequest { key: None }).is_err());

        let update = UpdateRetentionRequest {
            key: Some(key()),
            retention_seconds: None,
            expected_update_timestamp_ms: -1,
        };
        assert!(validate_update_retention_request(&update).is_err());
    }

    fn key() -> LanceDatasetVersionId {
        LanceDatasetVersionId {
            root_uri: "file:///dataset".to_owned(),
            branch: "main".to_owned(),
            version: 1,
        }
    }
}
