//! Dataset metadata gRPC server.

use clap::Parser;
use dataset_manager::{CatalogService, ui_router};
use dataset_manager_catalog::{CostEstimator, LanceInspector, MetadataRepository};
use dataset_manager_cost_estimator::{
    CrusoeCostEstimator, LocalCostEstimator, OracleCostEstimator,
};
use dataset_manager_grpc_api::v1::dataset_catalog_service_server::DatasetCatalogServiceServer;
use dataset_manager_lance_adapter::{LanceAdapterConfig, LanceDatasetAdapter};
use dataset_manager_persistence_sqlite::{SqliteCatalogConfig, SqliteMetadataRepository};
use std::error::Error;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tonic::transport::Server;

const DEFAULT_ADDRESS: &str = "127.0.0.1:50051";
const DEFAULT_HTTP_ADDRESS: &str = "127.0.0.1:8080";
const DEFAULT_DATABASE_URL: &str = "sqlite://dataset-manager.db";
const DEFAULT_MAX_CONNECTIONS: u32 = 8;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, default_value = DEFAULT_ADDRESS)]
    address: SocketAddr,
    #[arg(long, default_value = DEFAULT_HTTP_ADDRESS)]
    http_address: SocketAddr,
    #[arg(long, default_value = DEFAULT_DATABASE_URL)]
    database_url: String,
    #[arg(long, default_value_t = DEFAULT_MAX_CONNECTIONS)]
    max_connections: u32,
    #[arg(long)]
    crusoe_monthly_micro_usd_per_gib: Option<u64>,
    #[arg(long)]
    oracle_monthly_micro_usd_per_gib: Option<u64>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let repository = Arc::new(
        SqliteMetadataRepository::connect(SqliteCatalogConfig {
            database_url: args.database_url.clone(),
            max_connections: args.max_connections,
        })
        .await?,
    );
    repository.ensure_schema().await?;
    let repository = repository as Arc<dyn MetadataRepository>;

    let inspector: Arc<dyn LanceInspector> =
        Arc::new(LanceDatasetAdapter::new(LanceAdapterConfig::default()));
    let service = CatalogService::new(Arc::clone(&repository), inspector, estimators(&args)?)?;
    let catalog_server = DatasetCatalogServiceServer::new(service);
    let (health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_serving::<DatasetCatalogServiceServer<CatalogService>>()
        .await;

    let listener = TcpListener::bind(args.http_address).await?;
    let grpc_server = async {
        Server::builder()
            .add_service(health_service)
            .add_service(catalog_server)
            .serve_with_shutdown(args.address, shutdown())
            .await
            .map_err(|error| -> Box<dyn Error> { Box::new(error) })
    };
    let http_server = async {
        axum::serve(listener, ui_router(repository))
            .with_graceful_shutdown(shutdown())
            .await
            .map_err(|error| -> Box<dyn Error> { Box::new(error) })
    };
    tokio::try_join!(grpc_server, http_server)?;
    Ok(())
}

fn estimators(args: &Args) -> Result<Vec<Arc<dyn CostEstimator>>, Box<dyn Error>> {
    let mut estimators: Vec<Arc<dyn CostEstimator>> = vec![Arc::new(LocalCostEstimator)];
    if let Some(rate) = args.crusoe_monthly_micro_usd_per_gib {
        estimators.push(Arc::new(CrusoeCostEstimator::new(rate)?));
    }
    if let Some(rate) = args.oracle_monthly_micro_usd_per_gib {
        estimators.push(Arc::new(OracleCostEstimator::new(rate)?));
    }
    Ok(estimators)
}

async fn shutdown() {
    let _result = tokio::signal::ctrl_c().await;
}
