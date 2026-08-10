use crate::{BoxFuture, CatalogResult};
use dataset_manager_domain::{CostEstimate, StorageProvider};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CostEstimationRequest {
    pub provider: StorageProvider,
    pub storage_bytes: u64,
}

/// Provider-specific monthly storage-cost estimation.
pub trait CostEstimator: Send + Sync {
    fn provider(&self) -> StorageProvider;

    fn estimate(
        &self,
        request: CostEstimationRequest,
    ) -> BoxFuture<'_, CatalogResult<CostEstimate>>;
}
