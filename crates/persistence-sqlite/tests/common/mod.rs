use dataset_manager_catalog::RegisterRevision;
use dataset_manager_domain::{
    BranchName, CostEstimate, MicroUsd, RetentionSeconds, TimestampMillis,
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

pub fn get_registration_request(root_uri: &str, branch: &str, version: u64) -> RegisterRevision {
    let creation_timestamp = i64::try_from(version).expect("version fits timestamp") * 1_000;
    RegisterRevision {
        root_uri: root_uri.to_owned(),
        branch: BranchName::new(branch).expect("branch"),
        version,
        creation_timestamp: TimestampMillis(creation_timestamp),
        creator: "alice".to_owned(),
        pipeline_name: Some("test-pipeline".to_owned()),
        retention: Some(RetentionSeconds(60)),
        cost_estimate: CostEstimate {
            storage_bytes: version * 1_024,
            monthly_cost: MicroUsd(100),
        },
        registered_at: TimestampMillis(creation_timestamp + 10),
    }
}
