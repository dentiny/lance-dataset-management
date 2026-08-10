use askama::Template;
use axum::Router;
use axum::extract::{Form, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use chrono::{DateTime, NaiveDateTime, Utc};
use dataset_manager_catalog::{
    CatalogError, CatalogErrorKind, MetadataRepository, RevisionFilter, RevisionQuery,
    UpdateRetention,
};
use dataset_manager_domain::{
    BranchName, DatasetRevision, DatasetState, LanceDatasetVersionId, RetentionSeconds,
    SortDirection, SortField, TimestampMillis,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const STYLESHEET: &str = include_str!("../templates/style.css");

#[derive(Clone)]
struct UiState {
    repository: Arc<dyn MetadataRepository>,
}

/// Builds the server-rendered management UI.
pub fn ui_router(repository: Arc<dyn MetadataRepository>) -> Router {
    Router::new()
        .route("/", get(|| async { Redirect::permanent("/revisions") }))
        .route("/assets/style.css", get(stylesheet))
        .route("/revisions", get(list_revisions))
        .route("/revisions/detail", get(revision_detail))
        .route("/revisions/retention", post(update_retention))
        .with_state(UiState { repository })
}

async fn stylesheet() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
        STYLESHEET,
    )
}

#[derive(Clone, Debug, Default, Deserialize)]
struct ListQuery {
    creator: Option<String>,
    creation_start: Option<String>,
    creation_end: Option<String>,
    deletion_start: Option<String>,
    deletion_end: Option<String>,
    sort: Option<String>,
    direction: Option<String>,
}

async fn list_revisions(
    State(state): State<UiState>,
    Query(query): Query<ListQuery>,
) -> Result<Html<String>, UiError> {
    let catalog_query = query.catalog_query()?;
    let revisions = state
        .repository
        .list_revisions(catalog_query)
        .await
        .map_err(UiError::from_catalog)?;
    render(ListTemplate {
        rows: revisions.into_iter().map(RevisionRow::from).collect(),
        filters: ListFilters::from(query),
    })
}

impl ListQuery {
    fn catalog_query(&self) -> Result<RevisionQuery, UiError> {
        let creation_start =
            parse_optional_datetime(self.creation_start.as_deref(), "creation start")?;
        let creation_end = parse_optional_datetime(self.creation_end.as_deref(), "creation end")?;
        let deletion_start =
            parse_optional_datetime(self.deletion_start.as_deref(), "deletion start")?;
        let deletion_end = parse_optional_datetime(self.deletion_end.as_deref(), "deletion end")?;
        validate_range(creation_start, creation_end, "creation timestamp")?;
        validate_range(deletion_start, deletion_end, "deletion timestamp")?;

        Ok(RevisionQuery {
            filter: RevisionFilter {
                creator: nonempty(self.creator.clone()),
                creation_timestamp_start: creation_start.map(TimestampMillis),
                creation_timestamp_end: creation_end.map(TimestampMillis),
                pending_deletion_timestamp_start: deletion_start.map(TimestampMillis),
                pending_deletion_timestamp_end: deletion_end.map(TimestampMillis),
            },
            sort: match self.sort.as_deref().unwrap_or("creation") {
                "creation" => SortField::CreationTimestamp,
                "deletion" => SortField::PendingDeletionTimestamp,
                "cost" => SortField::EstimatedMonthlyCost,
                _ => return Err(UiError::bad_request("invalid sort field")),
            },
            direction: match self.direction.as_deref().unwrap_or("desc") {
                "asc" => SortDirection::Ascending,
                "desc" => SortDirection::Descending,
                _ => return Err(UiError::bad_request("invalid sort direction")),
            },
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct DetailQuery {
    root_uri: String,
    branch: String,
    version: u64,
}

async fn revision_detail(
    State(state): State<UiState>,
    Query(query): Query<DetailQuery>,
) -> Result<Html<String>, UiError> {
    let key = query.key()?;
    let revision = state
        .repository
        .get_revision(key)
        .await
        .map_err(UiError::from_catalog)?
        .ok_or_else(|| UiError::not_found("dataset revision not found"))?;
    render(DetailTemplate {
        revision: RevisionDetail::from(revision),
    })
}

impl DetailQuery {
    fn key(&self) -> Result<LanceDatasetVersionId, UiError> {
        let branch = BranchName::new(self.branch.clone())
            .map_err(|_| UiError::bad_request("invalid branch name"))?;
        LanceDatasetVersionId::new(self.root_uri.clone(), branch, self.version)
            .map_err(|_| UiError::bad_request("invalid dataset revision key"))
    }
}

#[derive(Debug, Deserialize)]
struct RetentionForm {
    root_uri: String,
    branch: String,
    version: u64,
    expected_update_timestamp_ms: i64,
    retention_mode: String,
    retention_seconds: Option<String>,
}

async fn update_retention(
    State(state): State<UiState>,
    Form(form): Form<RetentionForm>,
) -> Result<Redirect, UiError> {
    let query = DetailQuery {
        root_uri: form.root_uri,
        branch: form.branch,
        version: form.version,
    };
    let retention = match form.retention_mode.as_str() {
        "forever" => None,
        "finite" => Some(RetentionSeconds(parse_retention(
            form.retention_seconds.as_deref(),
        )?)),
        _ => return Err(UiError::bad_request("invalid retention mode")),
    };
    let expected = TimestampMillis(form.expected_update_timestamp_ms);
    let current = now_millis()?;
    let update_time = TimestampMillis(current.0.max(expected.0.saturating_add(1)));
    state
        .repository
        .update_retention(UpdateRetention {
            key: query.key()?,
            retention,
            expected_update_timestamp: expected,
            now: update_time,
        })
        .await
        .map_err(UiError::from_catalog)?;

    let encoded = serde_urlencoded::to_string(query)
        .map_err(|_| UiError::internal("failed to build revision URL"))?;
    Ok(Redirect::to(&format!("/revisions/detail?{encoded}")))
}

fn parse_retention(value: Option<&str>) -> Result<u64, UiError> {
    value
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| UiError::bad_request("retention seconds are required"))?
        .parse()
        .map_err(|_| UiError::bad_request("retention seconds must be an unsigned integer"))
}

fn parse_optional_datetime(value: Option<&str>, name: &str) -> Result<Option<i64>, UiError> {
    value
        .filter(|value| !value.trim().is_empty())
        .map(|value| {
            ["%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M"]
                .into_iter()
                .find_map(|format| NaiveDateTime::parse_from_str(value, format).ok())
                .map(|datetime| {
                    DateTime::<Utc>::from_naive_utc_and_offset(datetime, Utc).timestamp_millis()
                })
                .ok_or_else(|| UiError::bad_request(format!("{name} must be a valid UTC time")))
        })
        .transpose()
}

fn validate_range(start: Option<i64>, end: Option<i64>, name: &str) -> Result<(), UiError> {
    if start.zip(end).is_some_and(|(start, end)| start > end) {
        return Err(UiError::bad_request(format!(
            "{name} start must not exceed end"
        )));
    }
    Ok(())
}

fn nonempty(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.trim().is_empty())
}

fn now_millis() -> Result<TimestampMillis, UiError> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| UiError::internal("system clock is before Unix epoch"))?;
    i64::try_from(duration.as_millis())
        .map(TimestampMillis)
        .map_err(|_| UiError::internal("system timestamp exceeds i64"))
}

#[derive(Template)]
#[template(path = "revisions.html")]
struct ListTemplate {
    rows: Vec<RevisionRow>,
    filters: ListFilters,
}

#[derive(Debug)]
struct ListFilters {
    creator: String,
    creation_start: String,
    creation_end: String,
    deletion_start: String,
    deletion_end: String,
    sort: String,
    direction: String,
}

impl From<ListQuery> for ListFilters {
    fn from(query: ListQuery) -> Self {
        Self {
            creator: query.creator.unwrap_or_default(),
            creation_start: query.creation_start.unwrap_or_default(),
            creation_end: query.creation_end.unwrap_or_default(),
            deletion_start: query.deletion_start.unwrap_or_default(),
            deletion_end: query.deletion_end.unwrap_or_default(),
            sort: query.sort.unwrap_or_else(|| "creation".to_owned()),
            direction: query.direction.unwrap_or_else(|| "desc".to_owned()),
        }
    }
}

#[derive(Debug)]
struct RevisionRow {
    detail_href: String,
    root_uri: String,
    branch: String,
    version: u64,
    creator: String,
    creation_timestamp: String,
    pending_deletion_timestamp: String,
    storage: String,
    monthly_cost: String,
    state: &'static str,
}

impl From<DatasetRevision> for RevisionRow {
    fn from(revision: DatasetRevision) -> Self {
        let query = DetailQuery {
            root_uri: revision.key.root_uri.clone(),
            branch: revision.key.branch.as_str().to_owned(),
            version: revision.key.version,
        };
        let detail_href = serde_urlencoded::to_string(query).map_or_else(
            |_| "/revisions".to_owned(),
            |query| format!("/revisions/detail?{query}"),
        );
        Self {
            detail_href,
            root_uri: revision.key.root_uri,
            branch: revision.key.branch.as_str().to_owned(),
            version: revision.key.version,
            creator: revision.creator,
            creation_timestamp: timestamp(revision.creation_timestamp),
            pending_deletion_timestamp: optional_timestamp(
                revision.pending_deletion_timestamp,
                "Retained forever",
            ),
            storage: bytes(revision.cost_estimate.storage_bytes),
            monthly_cost: monthly_cost(revision.cost_estimate.monthly_cost.0),
            state: state_name(revision.state),
        }
    }
}

#[derive(Template)]
#[template(path = "revision_detail.html")]
struct DetailTemplate {
    revision: RevisionDetail,
}

#[derive(Debug)]
struct RevisionDetail {
    root_uri: String,
    branch: String,
    version: u64,
    creator: String,
    pipeline_name: String,
    creation_timestamp: String,
    registered_at: String,
    updated_at: String,
    pending_deletion_timestamp: String,
    actually_deleted_at: String,
    retention: String,
    retention_seconds: String,
    has_finite_retention: bool,
    storage: String,
    monthly_cost: String,
    state: &'static str,
    is_active: bool,
    update_timestamp_ms: i64,
}

impl From<DatasetRevision> for RevisionDetail {
    fn from(revision: DatasetRevision) -> Self {
        Self {
            root_uri: revision.key.root_uri,
            branch: revision.key.branch.as_str().to_owned(),
            version: revision.key.version,
            creator: revision.creator,
            pipeline_name: revision.pipeline_name.unwrap_or_else(|| "—".to_owned()),
            creation_timestamp: timestamp(revision.creation_timestamp),
            registered_at: timestamp(revision.registered_at),
            updated_at: timestamp(revision.update_timestamp),
            pending_deletion_timestamp: optional_timestamp(
                revision.pending_deletion_timestamp,
                "Retained forever",
            ),
            actually_deleted_at: optional_timestamp(revision.actually_deleted_at, "—"),
            retention: revision.retention.map_or_else(
                || "Forever".to_owned(),
                |value| format!("{} seconds", value.0),
            ),
            retention_seconds: revision
                .retention
                .map(|value| value.0.to_string())
                .unwrap_or_default(),
            has_finite_retention: revision.retention.is_some(),
            storage: bytes(revision.cost_estimate.storage_bytes),
            monthly_cost: monthly_cost(revision.cost_estimate.monthly_cost.0),
            state: state_name(revision.state),
            is_active: revision.state == DatasetState::Active,
            update_timestamp_ms: revision.update_timestamp.0,
        }
    }
}

fn timestamp(value: TimestampMillis) -> String {
    DateTime::<Utc>::from_timestamp_millis(value.0).map_or_else(
        || "Timestamp outside supported date range".to_owned(),
        |timestamp| timestamp.format("%Y-%m-%d %H:%M:%S UTC").to_string(),
    )
}

fn optional_timestamp(value: Option<TimestampMillis>, missing: &str) -> String {
    value.map_or_else(|| missing.to_owned(), timestamp)
}

fn state_name(state: DatasetState) -> &'static str {
    match state {
        DatasetState::Active => "Active",
        DatasetState::Expired => "Expired",
        DatasetState::Deleted => "Deleted",
    }
}

fn bytes(value: u64) -> String {
    const UNITS: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut unit = 0;
    let mut divisor = 1_u64;
    while unit + 1 < UNITS.len() && value / divisor >= 1_024 {
        unit += 1;
        divisor = divisor.saturating_mul(1_024);
    }
    if unit == 0 {
        return format!("{value} B");
    }
    let whole = value / divisor;
    let decimal = value % divisor * 10 / divisor;
    format!("{whole}.{decimal} {}", UNITS[unit])
}

fn monthly_cost(microusd: u64) -> String {
    let dollars = microusd / 1_000_000;
    let fraction = microusd % 1_000_000;
    format!("${dollars}.{fraction:06}")
}

fn render<T: Template>(template: T) -> Result<Html<String>, UiError> {
    template
        .render()
        .map(Html)
        .map_err(|_| UiError::internal("failed to render page"))
}

#[derive(Template)]
#[template(path = "error.html")]
struct ErrorTemplate<'a> {
    status: u16,
    message: &'a str,
}

#[derive(Debug)]
struct UiError {
    status: StatusCode,
    message: String,
}

impl UiError {
    fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }

    fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: message.into(),
        }
    }

    fn internal(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: message.into(),
        }
    }

    fn from_catalog(error: CatalogError) -> Self {
        let status = match error.kind {
            CatalogErrorKind::Conflict => StatusCode::CONFLICT,
            CatalogErrorKind::FailedPrecondition
            | CatalogErrorKind::StaleLease
            | CatalogErrorKind::Unsupported => StatusCode::UNPROCESSABLE_ENTITY,
            CatalogErrorKind::InvalidInput => StatusCode::BAD_REQUEST,
            CatalogErrorKind::NotFound => StatusCode::NOT_FOUND,
            CatalogErrorKind::Storage => StatusCode::SERVICE_UNAVAILABLE,
        };
        Self {
            status,
            message: error.message,
        }
    }
}

impl IntoResponse for UiError {
    fn into_response(self) -> Response {
        let body = ErrorTemplate {
            status: self.status.as_u16(),
            message: &self.message,
        }
        .render()
        .unwrap_or_else(|_| self.message.clone());
        (self.status, Html(body)).into_response()
    }
}
