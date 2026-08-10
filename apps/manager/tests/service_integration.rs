use dataset_manager::CatalogService;
use dataset_manager_catalog::{
    BoxFuture, BranchSnapshot, CatalogResult, CostEstimator, InspectedRevision, LanceInspector,
    MetadataRepository,
};
use dataset_manager_client::DatasetManagerClient;
use dataset_manager_client::proto::{
    GetRevisionRequest, ListRevisionsRequest, RegisterRevisionRequest, RevisionSortField,
    SortDirection, StorageProvider, UpdateRetentionRequest,
};
use dataset_manager_cost_estimator::LocalCostEstimator;
use dataset_manager_domain::BranchName;
use dataset_manager_grpc_api::v1::dataset_catalog_service_server::DatasetCatalogServiceServer;
use dataset_manager_persistence_sqlite::{SqliteCatalogConfig, SqliteMetadataRepository};
use std::sync::Arc;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Code;
use tonic::transport::Server;

#[tokio::test]
async fn sdk_exercises_catalog_service_without_partial_registration() {
    let directory = TempDir::new().expect("temp directory");
    let repository = Arc::new(
        SqliteMetadataRepository::connect(SqliteCatalogConfig {
            database_url: format!("sqlite://{}", directory.path().join("catalog.db").display()),
            max_connections: 2,
        })
        .await
        .expect("connect catalog"),
    );
    repository.ensure_schema().await.expect("initialize schema");

    let service = CatalogService::new(
        Arc::clone(&repository) as Arc<dyn MetadataRepository>,
        Arc::new(FakeInspector),
        [Arc::new(LocalCostEstimator) as Arc<dyn CostEstimator>],
    )
    .expect("catalog service");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind server");
    let address = listener.local_addr().expect("server address");
    let server = tokio::spawn(
        Server::builder()
            .add_service(DatasetCatalogServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let mut client = DatasetManagerClient::connect(format!("http://{address}"))
        .await
        .expect("connect SDK");

    let registered = client
        .register_revision(get_registration_request(/*version=*/ 1))
        .await
        .expect("register revision")
        .revision
        .expect("registered revision");
    assert_eq!(registered.storage_bytes, 4_096);
    assert_eq!(registered.estimated_monthly_cost_microusd, 0);
    assert_duplicate_registration_conflicts(&mut client).await;

    let listed = client
        .list_revisions(ListRevisionsRequest {
            creator: None,
            creation_timestamp_start_ms: None,
            creation_timestamp_end_ms: None,
            pending_deletion_timestamp_start_ms: None,
            pending_deletion_timestamp_end_ms: None,
            sort: RevisionSortField::Unspecified.into(),
            direction: SortDirection::Unspecified.into(),
        })
        .await
        .expect("list revisions");
    assert_eq!(listed.revisions.len(), 1);

    let key = registered.key.clone().expect("revision key");
    let fetched = client
        .get_revision(GetRevisionRequest {
            key: Some(key.clone()),
        })
        .await
        .expect("get revision")
        .revision
        .expect("fetched revision");
    assert_eq!(fetched.creator, "alice");

    let updated = client
        .update_retention(UpdateRetentionRequest {
            key: Some(key.clone()),
            retention_seconds: None,
            expected_update_timestamp_ms: registered.update_timestamp_ms,
        })
        .await
        .expect("update retention")
        .revision
        .expect("updated revision");
    assert_eq!(updated.pending_deletion_timestamp_ms, None);

    let overflow = client
        .update_retention(UpdateRetentionRequest {
            key: Some(key),
            retention_seconds: Some(i64::MAX as u64),
            expected_update_timestamp_ms: updated.update_timestamp_ms,
        })
        .await
        .expect_err("overflowing retention");
    assert_eq!(overflow.code(), Code::InvalidArgument);

    let invalid = client
        .register_revision(get_registration_request(/*version=*/ 99))
        .await
        .expect_err("missing Lance revision");
    assert_eq!(invalid.code(), Code::NotFound);
    let missing = repository
        .get_revision(
            dataset_manager_domain::LanceDatasetVersionId::new(
                "file:///test-dataset",
                BranchName::main(),
                99,
            )
            .expect("revision key"),
        )
        .await
        .expect("query catalog");
    assert_eq!(missing, None);

    server.abort();
}

async fn assert_duplicate_registration_conflicts(client: &mut DatasetManagerClient) {
    let duplicate = client
        .register_revision(get_registration_request(/*version=*/ 1))
        .await
        .expect_err("duplicate registration");
    assert_eq!(duplicate.code(), Code::Aborted);
}

fn get_registration_request(version: u64) -> RegisterRevisionRequest {
    RegisterRevisionRequest {
        root_uri: "file:///test-dataset".to_owned(),
        branch: "main".to_owned(),
        version,
        creation_timestamp_ms: 1_000,
        creator: "alice".to_owned(),
        pipeline_name: Some("test-pipeline".to_owned()),
        retention_seconds: Some(60),
        storage_provider: StorageProvider::Local.into(),
    }
}

struct FakeInspector;

impl LanceInspector for FakeInspector {
    fn inspect_revision(
        &self,
        _root_uri: &str,
        _branch: &BranchName,
        version: u64,
    ) -> BoxFuture<'_, CatalogResult<InspectedRevision>> {
        Box::pin(async move {
            Ok(InspectedRevision {
                storage_bytes: 4_096,
                exists: version != 99,
            })
        })
    }

    fn inspect_branch(
        &self,
        _root_uri: &str,
        _branch: &BranchName,
    ) -> BoxFuture<'_, CatalogResult<BranchSnapshot>> {
        unreachable!("branch inspection is not used by M2")
    }
}
