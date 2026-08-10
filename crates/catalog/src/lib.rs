//! Application ports shared by the manager, persistence adapters, and reconciler.

use std::future::Future;
use std::pin::Pin;

mod cost;
mod error;
mod lance;
mod repository;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub use cost::{CostEstimationRequest, CostEstimator};
pub use error::{CatalogError, CatalogErrorKind, CatalogResult};
pub use lance::{
    BranchSnapshot, CleanupResult, InspectedRevision, LanceInspector, RevisionCleaner,
};
pub use repository::{
    ClaimTasks, CompleteTask, LeaseIdentity, MetadataRepository, RegisterRevision, RetryTask,
    RevisionFilter, RevisionPage, RevisionQuery, UpdateRetention,
};
