//! SQLx-backed `SQLite` metadata repository.

mod error;
mod repository;
mod rows;

use crate::error::{catalog_error, storage_error};
use dataset_manager_catalog::{CatalogErrorKind, CatalogResult};
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use std::str::FromStr;

const INITIAL_MIGRATION: &str = include_str!("../../../migrations/sqlite/0001_initial.sql");

/// `SQLite` connection and pool configuration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqliteCatalogConfig {
    pub database_url: String,
    pub max_connections: u32,
}

impl SqliteCatalogConfig {
    /// Validates settings before opening the pool.
    ///
    /// # Errors
    ///
    /// Returns an error when the pool has no connections or the database URL
    /// targets an in-memory database.
    pub fn validate(&self) -> CatalogResult<()> {
        if self.max_connections == 0 {
            return Err(catalog_error(
                CatalogErrorKind::InvalidInput,
                "max_connections must be greater than zero",
            ));
        }
        if self.database_url.contains(":memory:") {
            return Err(catalog_error(
                CatalogErrorKind::InvalidInput,
                "the catalog requires an on-disk SQLite database",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct SqliteMetadataRepository {
    pool: SqlitePool,
}

impl SqliteMetadataRepository {
    /// Opens an on-disk `SQLite` pool and configures every connection.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid configuration or when `SQLite` cannot be
    /// opened.
    pub async fn connect(config: SqliteCatalogConfig) -> CatalogResult<Self> {
        config.validate()?;

        let options = SqliteConnectOptions::from_str(&config.database_url)
            .map_err(|error| catalog_error(CatalogErrorKind::InvalidInput, error.to_string()))?
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal);
        let pool = SqlitePoolOptions::new()
            .max_connections(config.max_connections)
            .connect_with(options)
            .await
            .map_err(storage_error)?;
        Ok(Self { pool })
    }

    /// Applies the initial schema to a new database in one transaction.
    ///
    /// This migration intentionally fails when reapplied. Versioned,
    /// checksum-tracked schema evolution is deferred in `TODO.md`.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is not empty or any statement fails.
    pub async fn migrate(&self) -> CatalogResult<()> {
        let mut transaction = self.pool.begin().await.map_err(storage_error)?;
        sqlx::raw_sql(INITIAL_MIGRATION)
            .execute(&mut *transaction)
            .await
            .map_err(storage_error)?;
        transaction.commit().await.map_err(storage_error)
    }

    /// Creates the initial schema when the database is empty.
    ///
    /// # Errors
    ///
    /// Returns an error when schema inspection or initial migration fails.
    pub async fn ensure_schema(&self) -> CatalogResult<()> {
        let table_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE type = 'table'
               AND name IN ('datasets', 'reconciliation_tasks')",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(storage_error)?;
        match table_count {
            0 => self.migrate().await,
            2 => Ok(()),
            _ => Err(catalog_error(
                CatalogErrorKind::Storage,
                "catalog schema is incomplete",
            )),
        }
    }

    /// Exposes the pool for backend diagnostics and integration tests.
    #[must_use]
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }
}
