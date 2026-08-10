use dataset_manager_catalog::{MetadataRepository, RegisterRevision};
use dataset_manager_domain::{
    BranchName, CostEstimate, MicroUsd, RetentionSeconds, TimestampMillis,
};
use dataset_manager_persistence_sqlite::{SqliteCatalogConfig, SqliteMetadataRepository};
use std::error::Error;
use std::time::{SystemTime, UNIX_EPOCH};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let database_url = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "sqlite://ui-preview.db".to_owned());
    let repository = SqliteMetadataRepository::connect(SqliteCatalogConfig {
        database_url,
        max_connections: 1,
    })
    .await?;
    repository.ensure_schema().await?;

    let now = now_millis()?;
    for (branch, version, creator, pipeline, retention, storage, cost) in [
        (
            "main",
            12,
            "alice",
            "daily-training",
            Some(86_400),
            8_589_934_592,
            210_000,
        ),
        (
            "experiments/reranker",
            7,
            "bob",
            "reranker-eval",
            Some(604_800),
            1_610_612_736,
            42_500,
        ),
        (
            "release",
            3,
            "alice",
            "production-publish",
            None,
            25_769_803_776,
            630_000,
        ),
    ] {
        let creation = TimestampMillis(now.0 - i64::try_from(version)? * 3_600_000);
        repository
            .register_revision(RegisterRevision {
                root_uri: format!("file:///demo/catalog/{pipeline}.lance"),
                branch: BranchName::new(branch)?,
                version,
                creation_timestamp: creation,
                creator: creator.to_owned(),
                pipeline_name: Some(pipeline.to_owned()),
                retention: retention.map(RetentionSeconds),
                cost_estimate: CostEstimate {
                    storage_bytes: storage,
                    monthly_cost: MicroUsd(cost),
                },
                registered_at: creation,
            })
            .await?;
    }
    println!("Seeded 3 demo revisions.");
    Ok(())
}

fn now_millis() -> Result<TimestampMillis, Box<dyn Error>> {
    let millis = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
    Ok(TimestampMillis(i64::try_from(millis)?))
}
