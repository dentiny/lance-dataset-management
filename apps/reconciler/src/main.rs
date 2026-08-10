//! Lease-safe metadata reconciliation worker.

use clap::Parser;
use dataset_manager_catalog::MetadataRepository;
use dataset_manager_lance_adapter::{LanceAdapterConfig, LanceDatasetAdapter};
use dataset_manager_persistence_sqlite::{SqliteCatalogConfig, SqliteMetadataRepository};
use dataset_reconciler::{
    MAX_WORKER_COUNT, MIN_POLL_INTERVAL, ReconcilerConfig, ReconciliationEngine, SystemClock,
};
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

const DEFAULT_DATABASE_URL: &str = "sqlite://dataset-manager.db";
const DEFAULT_MAX_CONNECTIONS: u32 = 4;
const DEFAULT_POLL_INTERVAL_MS: u64 = MIN_POLL_INTERVAL.as_secs() * 1_000;
const DEFAULT_LEASE_DURATION_MS: u64 = 300_000;
const DEFAULT_CLEANUP_TIMEOUT_MS: u64 = 30_000;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, default_value = DEFAULT_DATABASE_URL)]
    database_url: String,
    #[arg(long, default_value_t = DEFAULT_MAX_CONNECTIONS)]
    max_connections: u32,
    #[arg(long, default_value_t = DEFAULT_POLL_INTERVAL_MS)]
    poll_interval_ms: u64,
    #[arg(long, default_value_t = DEFAULT_LEASE_DURATION_MS)]
    lease_duration_ms: u64,
    #[arg(long, default_value_t = DEFAULT_CLEANUP_TIMEOUT_MS)]
    cleanup_timeout_ms: u64,
    #[arg(long, default_value_t = MAX_WORKER_COUNT)]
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
