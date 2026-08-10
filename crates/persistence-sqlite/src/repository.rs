use crate::SqliteMetadataRepository;
use crate::error::{catalog_error, storage_error};
use crate::rows::{DATASET_COLUMNS, TASK_COLUMNS, dataset_revision, reconciliation_task};
use dataset_manager_catalog::{
    BoxFuture, CatalogErrorKind, CatalogResult, ClaimTasks, CompleteTask, FailTask,
    MetadataRepository, RegisterRevision, RevisionFilter, RevisionQuery, UpdateRetention,
};
use dataset_manager_domain::{
    DatasetRevision, DatasetState, LanceDatasetVersionId, ReconciliationTask, RetentionSeconds,
    SortDirection, SortField, TimestampMillis,
};
use sqlx::{QueryBuilder, Row, Sqlite};

impl MetadataRepository for SqliteMetadataRepository {
    fn register_revision(
        &self,
        request: RegisterRevision,
    ) -> BoxFuture<'_, CatalogResult<DatasetRevision>> {
        Box::pin(async move {
            let version = sqlite_integer(request.version, "version")?;
            let storage_bytes =
                sqlite_integer(request.cost_estimate.storage_bytes, "storage_bytes")?;
            let monthly_cost = sqlite_integer(
                request.cost_estimate.monthly_cost.0,
                "estimated monthly cost",
            )?;
            let retention_seconds = optional_sqlite_integer(request.retention, "retention")?;
            let pending_deletion_timestamp =
                pending_deletion_timestamp(request.creation_timestamp, request.retention)?;

            let mut transaction = self.pool.begin().await.map_err(storage_error)?;
            let result = sqlx::query(
                "INSERT INTO datasets (
                    root_uri, branch, version, creation_timestamp_ms, creator,
                    pipeline_name, retention_seconds, pending_deletion_timestamp,
                    storage_bytes, estimated_monthly_cost_microusd, state,
                    registered_at_ms, update_timestamp_ms
                )
                SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', ?, ?
                WHERE NOT EXISTS (
                    SELECT 1 FROM reconciliation_tasks
                    WHERE root_uri = ? AND branch = ? AND state = 'leased'
                )",
            )
            .bind(&request.root_uri)
            .bind(request.branch.as_str())
            .bind(version)
            .bind(request.creation_timestamp.0)
            .bind(&request.creator)
            .bind(&request.pipeline_name)
            .bind(retention_seconds)
            .bind(pending_deletion_timestamp.map(|timestamp| timestamp.0))
            .bind(storage_bytes)
            .bind(monthly_cost)
            .bind(request.registered_at.0)
            .bind(request.registered_at.0)
            .bind(&request.root_uri)
            .bind(request.branch.as_str())
            .execute(&mut *transaction)
            .await
            .map_err(storage_error)?;
            if result.rows_affected() == 0 {
                return Err(catalog_error(
                    CatalogErrorKind::FailedPrecondition,
                    "cannot register a revision while branch cleanup is leased",
                ));
            }

            // The task table uses the same (root_uri, branch, version) primary
            // key as the dataset row, so one revision can have at most one
            // cleanup task. This insert shares the registration transaction,
            // making a duplicate task fail and roll back the whole operation.
            if let Some(scheduled_at) = pending_deletion_timestamp {
                sqlx::query(
                    "INSERT INTO reconciliation_tasks (
                        root_uri, branch, version, state, scheduled_at_ms,
                        creation_timestamp_ms, update_timestamp_ms
                    ) VALUES (?, ?, ?, 'scheduled', ?, ?, ?)",
                )
                .bind(&request.root_uri)
                .bind(request.branch.as_str())
                .bind(version)
                .bind(scheduled_at.0)
                .bind(request.registered_at.0)
                .bind(request.registered_at.0)
                .execute(&mut *transaction)
                .await
                .map_err(storage_error)?;
            }

            transaction.commit().await.map_err(storage_error)?;

            Ok(DatasetRevision {
                key: LanceDatasetVersionId::new(request.root_uri, request.branch, request.version)
                    .map_err(|error| {
                        catalog_error(CatalogErrorKind::InvalidInput, error.to_string())
                    })?,
                creation_timestamp: request.creation_timestamp,
                creator: request.creator,
                pipeline_name: request.pipeline_name,
                retention: request.retention,
                pending_deletion_timestamp,
                cost_estimate: request.cost_estimate,
                state: DatasetState::Active,
                registered_at: request.registered_at,
                update_timestamp: request.registered_at,
                actually_deleted_at: None,
            })
        })
    }

    fn get_revision(
        &self,
        key: LanceDatasetVersionId,
    ) -> BoxFuture<'_, CatalogResult<Option<DatasetRevision>>> {
        Box::pin(async move {
            let query = format!(
                "SELECT {DATASET_COLUMNS} FROM datasets
                 WHERE root_uri = ? AND branch = ? AND version = ?"
            );
            let row = sqlx::query(&query)
                .bind(&key.root_uri)
                .bind(key.branch.as_str())
                .bind(sqlite_integer(key.version, "version")?)
                .fetch_optional(&self.pool)
                .await
                .map_err(storage_error)?;
            row.as_ref().map(dataset_revision).transpose()
        })
    }

    fn has_active_revisions_on_branch(
        &self,
        key: LanceDatasetVersionId,
    ) -> BoxFuture<'_, CatalogResult<bool>> {
        Box::pin(async move {
            sqlx::query_scalar(
                "SELECT EXISTS(
                    SELECT 1 FROM datasets
                    WHERE root_uri = ? AND branch = ? AND state = 'active'
                )",
            )
            .bind(key.root_uri)
            .bind(key.branch.as_str())
            .fetch_one(&self.pool)
            .await
            .map_err(storage_error)
        })
    }

    fn list_revisions(
        &self,
        query: RevisionQuery,
    ) -> BoxFuture<'_, CatalogResult<Vec<DatasetRevision>>> {
        Box::pin(async move {
            let mut builder = QueryBuilder::<Sqlite>::new(format!(
                "SELECT {DATASET_COLUMNS} FROM datasets WHERE 1 = 1"
            ));
            push_filters(&mut builder, query.filter);
            push_order(&mut builder, query.sort, query.direction);
            builder.push(" LIMIT 50");

            builder
                .build()
                .fetch_all(&self.pool)
                .await
                .map_err(storage_error)?
                .iter()
                .map(dataset_revision)
                .collect()
        })
    }

    fn update_retention(
        &self,
        request: UpdateRetention,
    ) -> BoxFuture<'_, CatalogResult<DatasetRevision>> {
        Box::pin(async move {
            if request.now <= request.expected_update_timestamp {
                return Err(catalog_error(
                    CatalogErrorKind::InvalidInput,
                    "new update timestamp must be strictly newer than the expected timestamp",
                ));
            }
            let retention_seconds = optional_sqlite_integer(request.retention, "retention")?;
            let version = sqlite_integer(request.key.version, "version")?;

            let mut transaction = self.pool.begin().await.map_err(storage_error)?;
            let creation_timestamp: Option<i64> = sqlx::query_scalar(
                "SELECT creation_timestamp_ms FROM datasets
                 WHERE root_uri = ? AND branch = ? AND version = ?",
            )
            .bind(&request.key.root_uri)
            .bind(request.key.branch.as_str())
            .bind(version)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(storage_error)?;
            let pending_deletion_timestamp = creation_timestamp
                .map(|timestamp| {
                    pending_deletion_timestamp(TimestampMillis(timestamp), request.retention)
                })
                .transpose()?
                .flatten();
            let update = format!(
                "UPDATE datasets
                 SET retention_seconds = ?,
                     pending_deletion_timestamp = ?,
                     update_timestamp_ms = ?
                 WHERE root_uri = ? AND branch = ? AND version = ?
                   AND state = 'active' AND update_timestamp_ms = ?
                 RETURNING {DATASET_COLUMNS}"
            );
            let row = sqlx::query(&update)
                .bind(retention_seconds)
                .bind(pending_deletion_timestamp.map(|timestamp| timestamp.0))
                .bind(request.now.0)
                .bind(&request.key.root_uri)
                .bind(request.key.branch.as_str())
                .bind(version)
                .bind(request.expected_update_timestamp.0)
                .fetch_optional(&mut *transaction)
                .await
                .map_err(storage_error)?;

            let Some(row) = row else {
                return Err(retention_update_error(&mut transaction, &request.key).await?);
            };
            let revision = dataset_revision(&row)?;

            if let Some(scheduled_at) = revision.pending_deletion_timestamp {
                sqlx::query(
                    "INSERT INTO reconciliation_tasks (
                        root_uri, branch, version, state, scheduled_at_ms,
                        creation_timestamp_ms, update_timestamp_ms
                    ) VALUES (?, ?, ?, 'scheduled', ?, ?, ?)
                    ON CONFLICT (root_uri, branch, version) DO UPDATE SET
                        state = 'scheduled',
                        lease_until_ms = NULL,
                        scheduled_at_ms = excluded.scheduled_at_ms,
                        status_reason = NULL,
                        result_json = NULL,
                        update_timestamp_ms = excluded.update_timestamp_ms",
                )
                .bind(&request.key.root_uri)
                .bind(request.key.branch.as_str())
                .bind(version)
                .bind(scheduled_at.0)
                .bind(request.now.0)
                .bind(request.now.0)
                .execute(&mut *transaction)
                .await
                .map_err(storage_error)?;
            } else {
                sqlx::query(
                    "DELETE FROM reconciliation_tasks
                     WHERE root_uri = ? AND branch = ? AND version = ?",
                )
                .bind(&request.key.root_uri)
                .bind(request.key.branch.as_str())
                .bind(version)
                .execute(&mut *transaction)
                .await
                .map_err(storage_error)?;
            }

            transaction.commit().await.map_err(storage_error)?;
            Ok(revision)
        })
    }

    fn claim_tasks(
        &self,
        request: ClaimTasks,
    ) -> BoxFuture<'_, CatalogResult<Vec<ReconciliationTask>>> {
        Box::pin(async move {
            if request.limit == 0 {
                return Err(catalog_error(
                    CatalogErrorKind::InvalidInput,
                    "claim limit must be greater than zero",
                ));
            }
            if request.lease_until <= request.now {
                return Err(catalog_error(
                    CatalogErrorKind::InvalidInput,
                    "lease deadline must be after now",
                ));
            }

            let mut transaction = self.pool.begin().await.map_err(storage_error)?;
            let claim = format!(
                "WITH candidates AS (
                    SELECT tasks.root_uri, tasks.branch, tasks.version
                    FROM reconciliation_tasks AS tasks
                    JOIN datasets USING (root_uri, branch, version)
                    WHERE (
                        tasks.state = 'scheduled'
                        AND tasks.scheduled_at_ms <= ?
                        AND datasets.state = 'active'
                    ) OR (
                        tasks.state = 'leased'
                        AND tasks.lease_until_ms < ?
                        AND datasets.state = 'expired'
                    )
                    ORDER BY tasks.scheduled_at_ms, tasks.root_uri,
                             tasks.branch, tasks.version
                    LIMIT ?
                )
                UPDATE reconciliation_tasks
                SET state = 'leased',
                    lease_until_ms = ?,
                    update_timestamp_ms = MAX(update_timestamp_ms + 1, ?)
                WHERE (root_uri, branch, version) IN (
                    SELECT root_uri, branch, version FROM candidates
                )
                RETURNING {TASK_COLUMNS}"
            );
            let rows = sqlx::query(&claim)
                .bind(request.now.0)
                .bind(request.now.0)
                .bind(i64::from(request.limit))
                .bind(request.lease_until.0)
                .bind(request.now.0)
                .fetch_all(&mut *transaction)
                .await
                .map_err(storage_error)?;

            let mut tasks: Vec<_> = rows
                .iter()
                .map(reconciliation_task)
                .collect::<CatalogResult<_>>()?;
            tasks.sort_by(|left, right| {
                left.scheduled_at
                    .cmp(&right.scheduled_at)
                    .then_with(|| left.key.cmp(&right.key))
            });

            for task in &tasks {
                sqlx::query(
                    "UPDATE datasets
                     SET state = 'expired',
                         update_timestamp_ms = MAX(update_timestamp_ms + 1, ?)
                     WHERE root_uri = ? AND branch = ? AND version = ?
                       AND state = 'active'",
                )
                .bind(request.now.0)
                .bind(&task.key.root_uri)
                .bind(task.key.branch.as_str())
                .bind(sqlite_integer(task.key.version, "version")?)
                .execute(&mut *transaction)
                .await
                .map_err(storage_error)?;
            }

            transaction.commit().await.map_err(storage_error)?;
            Ok(tasks)
        })
    }

    fn fail_task(&self, request: FailTask) -> BoxFuture<'_, CatalogResult<()>> {
        Box::pin(async move {
            transition_task(
                &self.pool,
                &request.key,
                "failed",
                &request.error,
                request.now,
            )
            .await
        })
    }

    fn complete_task(&self, request: CompleteTask) -> BoxFuture<'_, CatalogResult<()>> {
        Box::pin(async move {
            let version = sqlite_integer(request.key.version, "version")?;
            let mut transaction = self.pool.begin().await.map_err(storage_error)?;
            let task = sqlx::query(
                "UPDATE reconciliation_tasks
                 SET state = 'succeeded',
                     lease_until_ms = NULL,
                     status_reason = NULL,
                     result_json = ?,
                     update_timestamp_ms = MAX(update_timestamp_ms + 1, ?)
                 WHERE root_uri = ? AND branch = ? AND version = ?
                   AND state = 'leased' AND lease_until_ms >= ?",
            )
            .bind(&request.result_json)
            .bind(request.actually_deleted_at.0)
            .bind(&request.key.root_uri)
            .bind(request.key.branch.as_str())
            .bind(version)
            .bind(request.actually_deleted_at.0)
            .execute(&mut *transaction)
            .await
            .map_err(storage_error)?;
            if task.rows_affected() != 1 {
                return Err(stale_lease_error());
            }

            let dataset = sqlx::query(
                "UPDATE datasets
                 SET state = 'deleted',
                     actually_deleted_at_ms = ?,
                     update_timestamp_ms = MAX(update_timestamp_ms + 1, ?)
                 WHERE root_uri = ? AND branch = ? AND version = ?
                   AND state = 'expired'",
            )
            .bind(request.actually_deleted_at.0)
            .bind(request.actually_deleted_at.0)
            .bind(&request.key.root_uri)
            .bind(request.key.branch.as_str())
            .bind(version)
            .execute(&mut *transaction)
            .await
            .map_err(storage_error)?;
            if dataset.rows_affected() != 1 {
                return Err(catalog_error(
                    CatalogErrorKind::Storage,
                    "completed task did not have one expired dataset",
                ));
            }

            transaction.commit().await.map_err(storage_error)
        })
    }
}

fn push_filters(builder: &mut QueryBuilder<'_, Sqlite>, filter: RevisionFilter) {
    if let Some(creator) = filter.creator {
        builder.push(" AND creator = ").push_bind(creator);
    }
    if let Some(start) = filter.creation_timestamp_start {
        builder
            .push(" AND creation_timestamp_ms >= ")
            .push_bind(start.0);
    }
    if let Some(end) = filter.creation_timestamp_end {
        builder
            .push(" AND creation_timestamp_ms <= ")
            .push_bind(end.0);
    }
    if let Some(start) = filter.pending_deletion_timestamp_start {
        builder
            .push(" AND pending_deletion_timestamp >= ")
            .push_bind(start.0);
    }
    if let Some(end) = filter.pending_deletion_timestamp_end {
        builder
            .push(" AND pending_deletion_timestamp <= ")
            .push_bind(end.0);
    }
}

fn push_order(builder: &mut QueryBuilder<'_, Sqlite>, sort: SortField, direction: SortDirection) {
    let direction = match direction {
        SortDirection::Ascending => " ASC",
        SortDirection::Descending => " DESC",
    };
    match sort {
        SortField::CreationTimestamp => {
            builder.push(" ORDER BY creation_timestamp_ms");
        }
        SortField::PendingDeletionTimestamp => {
            builder.push(" ORDER BY pending_deletion_timestamp");
        }
        SortField::EstimatedMonthlyCost => {
            builder.push(" ORDER BY estimated_monthly_cost_microusd");
        }
    }
    builder
        .push(direction)
        .push(", root_uri ASC, branch ASC, version DESC");
}

async fn retention_update_error(
    transaction: &mut sqlx::Transaction<'_, Sqlite>,
    key: &LanceDatasetVersionId,
) -> CatalogResult<dataset_manager_catalog::CatalogError> {
    let row = sqlx::query(
        "SELECT state FROM datasets
         WHERE root_uri = ? AND branch = ? AND version = ?",
    )
    .bind(&key.root_uri)
    .bind(key.branch.as_str())
    .bind(sqlite_integer(key.version, "version")?)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(storage_error)?;

    Ok(match row {
        None => catalog_error(CatalogErrorKind::NotFound, "dataset revision not found"),
        Some(row) if row.get::<String, _>("state") != "active" => catalog_error(
            CatalogErrorKind::FailedPrecondition,
            "retention can only be updated while the revision is active",
        ),
        Some(_) => catalog_error(
            CatalogErrorKind::Conflict,
            "expected update timestamp does not match",
        ),
    })
}

async fn transition_task(
    pool: &sqlx::SqlitePool,
    key: &LanceDatasetVersionId,
    state: &str,
    reason: &str,
    now: TimestampMillis,
) -> CatalogResult<()> {
    let query = "UPDATE reconciliation_tasks
         SET state = ?,
             lease_until_ms = NULL,
             status_reason = ?,
             update_timestamp_ms = MAX(update_timestamp_ms + 1, ?)
         WHERE root_uri = ? AND branch = ? AND version = ?
           AND state = 'leased' AND lease_until_ms >= ?";
    let result = sqlx::query(query)
        .bind(state)
        .bind(reason)
        .bind(now.0)
        .bind(&key.root_uri)
        .bind(key.branch.as_str())
        .bind(sqlite_integer(key.version, "version")?)
        .bind(now.0)
        .execute(pool)
        .await
        .map_err(storage_error)?;
    if result.rows_affected() == 1 {
        Ok(())
    } else {
        Err(stale_lease_error())
    }
}

fn pending_deletion_timestamp(
    creation_timestamp: TimestampMillis,
    retention: Option<RetentionSeconds>,
) -> CatalogResult<Option<TimestampMillis>> {
    retention
        .map(|retention| {
            let milliseconds = i128::from(retention.0) * 1_000;
            let timestamp = i128::from(creation_timestamp.0) + milliseconds;
            i64::try_from(timestamp).map(TimestampMillis).map_err(|_| {
                catalog_error(
                    CatalogErrorKind::InvalidInput,
                    "retention produces a pending deletion timestamp outside the SQLite range",
                )
            })
        })
        .transpose()
}

fn optional_sqlite_integer(
    value: Option<RetentionSeconds>,
    field: &str,
) -> CatalogResult<Option<i64>> {
    value
        .map(|value| sqlite_integer(value.0, field))
        .transpose()
}

fn sqlite_integer(value: u64, field: &str) -> CatalogResult<i64> {
    i64::try_from(value).map_err(|_| {
        catalog_error(
            CatalogErrorKind::InvalidInput,
            format!("{field} exceeds the SQLite integer range"),
        )
    })
}

fn stale_lease_error() -> dataset_manager_catalog::CatalogError {
    catalog_error(
        CatalogErrorKind::StaleLease,
        "task is not actively leased or its lease has expired",
    )
}
