//! Lease-safe metadata reconciliation worker.

use dataset_manager_catalog::{LanceInspector, MetadataRepository, RevisionCleaner};
use dataset_manager_lance_adapter::{LanceAdapterConfig, LanceDatasetAdapter};
use dataset_manager_persistence_sqlite::{SqliteCatalogConfig, SqliteMetadataRepository};
use dataset_reconciler::{
    ReconcilerConfig, ReconciliationEngine, SafetyCheckedCleaner, SystemClock,
};
use std::env;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let repository = Arc::new(
        SqliteMetadataRepository::connect(SqliteCatalogConfig {
            database_url: environment(
                "DATASET_MANAGER_DATABASE_URL",
                "sqlite://dataset-manager.db",
            ),
            max_connections: parse_environment("DATASET_RECONCILER_MAX_CONNECTIONS", 4)?,
        })
        .await?,
    );
    repository.ensure_schema().await?;
    let repository = repository as Arc<dyn MetadataRepository>;
    let adapter = Arc::new(LanceDatasetAdapter::new(LanceAdapterConfig::default()));
    let cleaner = SafetyCheckedCleaner::new(
        Arc::clone(&repository),
        Arc::clone(&adapter) as Arc<dyn LanceInspector>,
        adapter as Arc<dyn RevisionCleaner>,
    );

    let engine = ReconciliationEngine::new(
        repository,
        Arc::new(cleaner),
        Arc::new(SystemClock),
        ReconcilerConfig {
            poll_interval: Duration::from_millis(parse_environment(
                "DATASET_RECONCILER_POLL_INTERVAL_MS",
                300_000,
            )?),
            lease_duration: Duration::from_millis(parse_environment(
                "DATASET_RECONCILER_LEASE_DURATION_MS",
                300_000,
            )?),
            expected_cleanup_duration: Duration::from_millis(parse_environment(
                "DATASET_RECONCILER_EXPECTED_CLEANUP_DURATION_MS",
                30_000,
            )?),
            max_concurrency: parse_environment("DATASET_RECONCILER_MAX_CONCURRENCY", 256)?,
        },
    )?;
    engine.run_until(shutdown()).await?;
    Ok(())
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

async fn shutdown() {
    let _result = tokio::signal::ctrl_c().await;
}
