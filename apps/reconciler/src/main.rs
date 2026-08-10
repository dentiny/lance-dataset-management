//! Lease-safe metadata reconciliation worker.

use clap::Parser;
use dataset_manager_catalog::MetadataRepository;
use dataset_manager_lance_adapter::{LanceAdapterConfig, LanceDatasetAdapter};
use dataset_manager_persistence_sqlite::{SqliteCatalogConfig, SqliteMetadataRepository};
use dataset_reconciler::{ReconcilerConfig, ReconciliationEngine, SystemClock};
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, default_value = "sqlite://dataset-manager.db")]
    database_url: String,
    #[arg(long, default_value_t = 4)]
    max_connections: u32,
    #[arg(long, default_value_t = 300_000)]
    poll_interval_ms: u64,
    #[arg(long, default_value_t = 300_000)]
    lease_duration_ms: u64,
    #[arg(long, default_value_t = 30_000)]
    cleanup_timeout_ms: u64,
    #[arg(long, default_value_t = 256)]
    max_concurrency: u16,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let repository = Arc::new(
        SqliteMetadataRepository::connect(SqliteCatalogConfig {
            database_url: args.database_url,
            max_connections: args.max_connections,
        })
        .await?,
    );
    repository.ensure_schema().await?;
    let repository = repository as Arc<dyn MetadataRepository>;
    let adapter = Arc::new(LanceDatasetAdapter::new(LanceAdapterConfig::default()));

    let engine = ReconciliationEngine::new(
        repository,
        adapter,
        Arc::new(SystemClock),
        ReconcilerConfig {
            poll_interval: Duration::from_millis(args.poll_interval_ms),
            lease_duration: Duration::from_millis(args.lease_duration_ms),
            cleanup_timeout: Duration::from_millis(args.cleanup_timeout_ms),
            max_concurrency: args.max_concurrency,
        },
    )?;
    engine.run().await?;
    Ok(())
}
