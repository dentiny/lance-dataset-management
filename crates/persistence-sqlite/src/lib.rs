//! `SQLite` adapter boundary.
//!
//! The `SQLx`-backed implementation is introduced in M1. This crate exists in
//! M0 so application crates depend on a backend adapter rather than `SQLite`
//! APIs.

/// Configuration shared by the future `SQLite` connection pool and migrations.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqliteCatalogConfig {
    pub database_url: String,
    pub busy_timeout_millis: u64,
    pub max_connections: u32,
}

/// Placeholder for the M1 implementation of
/// `dataset_manager_catalog::MetadataRepository`.
#[derive(Debug)]
pub struct SqliteMetadataRepository {
    _private: (),
}
