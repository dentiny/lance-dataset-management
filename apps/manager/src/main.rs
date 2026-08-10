//! Dataset metadata gRPC server.

use dataset_manager::CatalogService;
use dataset_manager_catalog::{CostEstimator, LanceInspector, MetadataRepository};
use dataset_manager_cost_estimator::{
    CrusoeCostEstimator, LocalCostEstimator, OracleCostEstimator,
};
use dataset_manager_grpc_api::v1::dataset_catalog_service_server::DatasetCatalogServiceServer;
use dataset_manager_lance_adapter::{LanceAdapterConfig, LanceDatasetAdapter};
use dataset_manager_persistence_sqlite::{SqliteCatalogConfig, SqliteMetadataRepository};
use std::env;
use std::error::Error;
use std::net::SocketAddr;
use std::sync::Arc;
use tonic::transport::Server;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let address: SocketAddr = environment("DATASET_MANAGER_ADDRESS", "127.0.0.1:50051").parse()?;
    let repository = Arc::new(
        SqliteMetadataRepository::connect(SqliteCatalogConfig {
            database_url: environment(
                "DATASET_MANAGER_DATABASE_URL",
                "sqlite://dataset-manager.db",
            ),
            max_connections: parse_environment("DATASET_MANAGER_MAX_CONNECTIONS", 8)?,
        })
        .await?,
    );
    repository.ensure_schema().await?;

    let inspector: Arc<dyn LanceInspector> =
        Arc::new(LanceDatasetAdapter::new(LanceAdapterConfig::default()));
    let service = CatalogService::new(
        Arc::clone(&repository) as Arc<dyn MetadataRepository>,
        inspector,
        estimators()?,
    )?;
    let catalog_server = DatasetCatalogServiceServer::new(service);
    let (health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_serving::<DatasetCatalogServiceServer<CatalogService>>()
        .await;

    Server::builder()
        .add_service(health_service)
        .add_service(catalog_server)
        .serve_with_shutdown(address, shutdown())
        .await?;
    Ok(())
}

fn estimators() -> Result<Vec<Arc<dyn CostEstimator>>, Box<dyn Error>> {
    let mut estimators: Vec<Arc<dyn CostEstimator>> = vec![Arc::new(LocalCostEstimator)];
    if let Some(rate) = optional_environment::<u64>("CRUSOE_MONTHLY_MICRO_USD_PER_GIB")? {
        estimators.push(Arc::new(CrusoeCostEstimator::new(rate)?));
    }
    if let Some(rate) = optional_environment::<u64>("ORACLE_MONTHLY_MICRO_USD_PER_GIB")? {
        estimators.push(Arc::new(OracleCostEstimator::new(rate)?));
    }
    Ok(estimators)
}

fn environment(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}

fn parse_environment<T>(name: &str, default: T) -> Result<T, T::Err>
where
    T: std::str::FromStr,
{
    env::var(name).map_or(Ok(default), |value| value.parse())
}

fn optional_environment<T>(name: &str) -> Result<Option<T>, Box<dyn Error>>
where
    T: std::str::FromStr,
    T::Err: Error + 'static,
{
    env::var(name)
        .ok()
        .map(|value| value.parse().map_err(Into::into))
        .transpose()
}

async fn shutdown() {
    let _result = tokio::signal::ctrl_c().await;
}
