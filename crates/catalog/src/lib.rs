//! Application ports shared by the manager, persistence adapters, and reconciler.

mod cost;
mod error;
mod future;
mod lance;
mod repository;

pub use cost::{CostEstimationRequest, CostEstimator};
pub use error::{CatalogError, CatalogErrorKind, CatalogResult};
pub use future::BoxFuture;
pub use lance::{
    BranchSnapshot, CleanupResult, InspectedRevision, LanceInspector, RevisionCleaner,
};
pub use repository::{
    ClaimTasks, CompleteTask, LeaseIdentity, MetadataRepository, RegisterRevision, RetryTask,
    RevisionFilter, RevisionPage, RevisionQuery, UpdateRetention,
};
