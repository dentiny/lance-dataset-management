use crate::error::{catalog_error, storage_error};
use dataset_manager_catalog::{CatalogErrorKind, CatalogResult};
use dataset_manager_domain::{
    BranchName, CostEstimate, DatasetId, DatasetRevision, DatasetState, LanceDatasetVersionId,
    MicroUsd, ReconciliationState, ReconciliationTask, RetentionSeconds, TimestampMillis,
};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;

pub(crate) const DATASET_COLUMNS: &str = "
    dataset_id, branch, version, root_uri, creation_timestamp_ms, creator,
    pipeline_name, retention_seconds, deletion_at_ms, storage_bytes,
    estimated_monthly_cost_microusd, state, registered_at_ms,
    update_timestamp_ms, actually_deleted_at_ms
";

pub(crate) const TASK_COLUMNS: &str = "
    dataset_id, branch, version, state, lease_until_ms, scheduled_at_ms,
    status_reason, result_json, creation_timestamp_ms, update_timestamp_ms
";

pub(crate) fn dataset_revision(row: &SqliteRow) -> CatalogResult<DatasetRevision> {
    let dataset_id = DatasetId::new(required_text(row, "dataset_id")?)
        .map_err(|error| invalid_row(error.to_string()))?;
    let branch = BranchName::new(required_text(row, "branch")?)
        .map_err(|error| invalid_row(error.to_string()))?;
    let version = required_u64(row, "version")?;
    let key = LanceDatasetVersionId::new(dataset_id, branch, version)
        .map_err(|error| invalid_row(error.to_string()))?;

    Ok(DatasetRevision {
        key,
        root_uri: required_text(row, "root_uri")?,
        creation_timestamp: TimestampMillis(required_i64(row, "creation_timestamp_ms")?),
        creator: required_text(row, "creator")?,
        pipeline_name: optional_text(row, "pipeline_name")?,
        retention: optional_u64(row, "retention_seconds")?.map(RetentionSeconds),
        deletion_at: optional_i64(row, "deletion_at_ms")?.map(TimestampMillis),
        cost_estimate: CostEstimate {
            storage_bytes: required_u64(row, "storage_bytes")?,
            monthly_cost: MicroUsd(required_u64(row, "estimated_monthly_cost_microusd")?),
        },
        state: parse_dataset_state(&required_text(row, "state")?)?,
        registered_at: TimestampMillis(required_i64(row, "registered_at_ms")?),
        update_timestamp: TimestampMillis(required_i64(row, "update_timestamp_ms")?),
        actually_deleted_at: optional_i64(row, "actually_deleted_at_ms")?.map(TimestampMillis),
    })
}

pub(crate) fn reconciliation_task(row: &SqliteRow) -> CatalogResult<ReconciliationTask> {
    let dataset_id = DatasetId::new(required_text(row, "dataset_id")?)
        .map_err(|error| invalid_row(error.to_string()))?;
    let branch = BranchName::new(required_text(row, "branch")?)
        .map_err(|error| invalid_row(error.to_string()))?;
    let version = required_u64(row, "version")?;

    Ok(ReconciliationTask {
        key: LanceDatasetVersionId::new(dataset_id, branch, version)
            .map_err(|error| invalid_row(error.to_string()))?,
        state: parse_reconciliation_state(&required_text(row, "state")?)?,
        lease_until: optional_i64(row, "lease_until_ms")?.map(TimestampMillis),
        scheduled_at: TimestampMillis(required_i64(row, "scheduled_at_ms")?),
        status_reason: optional_text(row, "status_reason")?,
        result_json: optional_text(row, "result_json")?,
        creation_timestamp: TimestampMillis(required_i64(row, "creation_timestamp_ms")?),
        update_timestamp: TimestampMillis(required_i64(row, "update_timestamp_ms")?),
    })
}

fn parse_dataset_state(value: &str) -> CatalogResult<DatasetState> {
    match value {
        "active" => Ok(DatasetState::Active),
        "expired" => Ok(DatasetState::Expired),
        "deleted" => Ok(DatasetState::Deleted),
        _ => Err(invalid_row(format!("unknown dataset state: {value}"))),
    }
}

fn parse_reconciliation_state(value: &str) -> CatalogResult<ReconciliationState> {
    match value {
        "scheduled" => Ok(ReconciliationState::Scheduled),
        "leased" => Ok(ReconciliationState::Leased),
        "gc_pending" => Ok(ReconciliationState::GcPending),
        "succeeded" => Ok(ReconciliationState::Succeeded),
        "failed" => Ok(ReconciliationState::Failed),
        _ => Err(invalid_row(format!(
            "unknown reconciliation state: {value}"
        ))),
    }
}

fn required_text(row: &SqliteRow, column: &str) -> CatalogResult<String> {
    row.try_get(column).map_err(storage_error)
}

fn optional_text(row: &SqliteRow, column: &str) -> CatalogResult<Option<String>> {
    row.try_get(column).map_err(storage_error)
}

fn required_i64(row: &SqliteRow, column: &str) -> CatalogResult<i64> {
    row.try_get(column).map_err(storage_error)
}

fn optional_i64(row: &SqliteRow, column: &str) -> CatalogResult<Option<i64>> {
    row.try_get(column).map_err(storage_error)
}

fn required_u64(row: &SqliteRow, column: &str) -> CatalogResult<u64> {
    let value = required_i64(row, column)?;
    u64::try_from(value).map_err(|_| invalid_row(format!("{column} cannot be negative")))
}

fn optional_u64(row: &SqliteRow, column: &str) -> CatalogResult<Option<u64>> {
    optional_i64(row, column)?
        .map(|value| {
            u64::try_from(value).map_err(|_| invalid_row(format!("{column} cannot be negative")))
        })
        .transpose()
}

fn invalid_row(message: impl Into<String>) -> dataset_manager_catalog::CatalogError {
    catalog_error(CatalogErrorKind::Storage, message)
}
