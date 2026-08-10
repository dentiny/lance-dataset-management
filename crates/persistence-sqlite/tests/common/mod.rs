use dataset_manager_catalog::RegisterRevision;
use dataset_manager_domain::{
    BranchName, CostEstimate, DatasetId, MicroUsd, RetentionSeconds, TimestampMillis,
};
use dataset_manager_persistence_sqlite::{SqliteCatalogConfig, SqliteMetadataRepository};
use tempfile::TempDir;

pub struct TestDatabase {
    pub repository: SqliteMetadataRepository,
    _directory: TempDir,
}

impl TestDatabase {
    pub async fn new(max_connections: u32) -> Self {
        let directory = tempfile::tempdir().expect("temporary database directory");
        let path = directory.path().join("catalog.sqlite");
        let repository = SqliteMetadataRepository::connect(SqliteCatalogConfig {
            database_url: format!("sqlite://{}", path.display()),
            max_connections,
        })
        .await
        .expect("open SQLite repository");
        repository.migrate().await.expect("apply initial migration");
        Self {
            repository,
            _directory: directory,
        }
    }
}

pub fn registration(
    dataset_id: &str,
    branch: &str,
    version: u64,
    creation_timestamp: i64,
    retention_seconds: Option<u64>,
    creator: &str,
    monthly_cost: u64,
) -> RegisterRevision {
    RegisterRevision {
        dataset_id: DatasetId::new(dataset_id).expect("dataset ID"),
        root_uri: format!("file:///datasets/{dataset_id}"),
        branch: BranchName::new(branch).expect("branch"),
        version,
        creation_timestamp: TimestampMillis(creation_timestamp),
        creator: creator.to_owned(),
        pipeline_name: Some("test-pipeline".to_owned()),
        retention: retention_seconds.map(RetentionSeconds),
        cost_estimate: CostEstimate {
            storage_bytes: version * 1_024,
            monthly_cost: MicroUsd(monthly_cost),
        },
        registered_at: TimestampMillis(creation_timestamp + 10),
    }
}
