//! Provider-specific monthly storage-cost estimators.

use dataset_manager_catalog::{
    BoxFuture, CatalogError, CatalogErrorKind, CatalogResult, CostEstimationRequest, CostEstimator,
};
use dataset_manager_domain::{CostEstimate, MicroUsd, StorageProvider, StorageTier};

const BYTES_PER_GIB: u128 = 1024 * 1024 * 1024;

#[derive(Clone, Debug, Default)]
pub struct LocalCostEstimator;

impl CostEstimator for LocalCostEstimator {
    fn provider(&self) -> StorageProvider {
        StorageProvider::Local
    }

    fn estimate(
        &self,
        request: CostEstimationRequest,
    ) -> BoxFuture<'_, CatalogResult<CostEstimate>> {
        Box::pin(async move {
            ensure_provider(StorageProvider::Local, request.provider)?;
            Ok(CostEstimate {
                provider: StorageProvider::Local,
                tier: StorageTier::Local,
                storage_bytes: request.storage_bytes,
                monthly_cost: MicroUsd(0),
                estimated_at: request.now,
                estimator_version: "local-zero-v1".to_owned(),
            })
        })
    }
}

#[derive(Clone, Debug)]
pub struct CrusoeCostEstimator {
    pricing: StandardTierPricing,
}

impl CrusoeCostEstimator {
    /// Creates a Crusoe standard-tier estimator.
    ///
    /// # Errors
    ///
    /// Returns an error when the configured monthly GiB rate is zero or the
    /// estimator version is empty.
    pub fn new(
        monthly_micro_usd_per_gib: u64,
        estimator_version: impl Into<String>,
    ) -> CatalogResult<Self> {
        Ok(Self {
            pricing: StandardTierPricing::new(monthly_micro_usd_per_gib, estimator_version)?,
        })
    }
}

impl CostEstimator for CrusoeCostEstimator {
    fn provider(&self) -> StorageProvider {
        StorageProvider::Crusoe
    }

    fn estimate(
        &self,
        request: CostEstimationRequest,
    ) -> BoxFuture<'_, CatalogResult<CostEstimate>> {
        let pricing = self.pricing.clone();
        Box::pin(async move { estimate_standard_tier(StorageProvider::Crusoe, &pricing, &request) })
    }
}

#[derive(Clone, Debug)]
pub struct OracleCostEstimator {
    pricing: StandardTierPricing,
}

impl OracleCostEstimator {
    /// Creates an Oracle standard-tier estimator.
    ///
    /// # Errors
    ///
    /// Returns an error when the configured monthly GiB rate is zero or the
    /// estimator version is empty.
    pub fn new(
        monthly_micro_usd_per_gib: u64,
        estimator_version: impl Into<String>,
    ) -> CatalogResult<Self> {
        Ok(Self {
            pricing: StandardTierPricing::new(monthly_micro_usd_per_gib, estimator_version)?,
        })
    }
}

impl CostEstimator for OracleCostEstimator {
    fn provider(&self) -> StorageProvider {
        StorageProvider::Oracle
    }

    fn estimate(
        &self,
        request: CostEstimationRequest,
    ) -> BoxFuture<'_, CatalogResult<CostEstimate>> {
        let pricing = self.pricing.clone();
        Box::pin(async move { estimate_standard_tier(StorageProvider::Oracle, &pricing, &request) })
    }
}

#[derive(Clone, Debug)]
struct StandardTierPricing {
    monthly_micro_usd_per_gib: u64,
    estimator_version: String,
}

impl StandardTierPricing {
    fn new(
        monthly_micro_usd_per_gib: u64,
        estimator_version: impl Into<String>,
    ) -> CatalogResult<Self> {
        let estimator_version = estimator_version.into();
        if monthly_micro_usd_per_gib == 0 {
            return Err(invalid_input(
                "standard-tier monthly GiB price must be greater than zero",
            ));
        }
        if estimator_version.is_empty() {
            return Err(invalid_input("estimator version cannot be empty"));
        }
        Ok(Self {
            monthly_micro_usd_per_gib,
            estimator_version,
        })
    }
}

fn estimate_standard_tier(
    provider: StorageProvider,
    pricing: &StandardTierPricing,
    request: &CostEstimationRequest,
) -> CatalogResult<CostEstimate> {
    ensure_provider(provider, request.provider)?;

    let numerator =
        u128::from(request.storage_bytes) * u128::from(pricing.monthly_micro_usd_per_gib);
    let whole = numerator / BYTES_PER_GIB;
    let rounded = whole + u128::from(numerator % BYTES_PER_GIB != 0);
    let monthly_cost = u64::try_from(rounded)
        .map_err(|_| invalid_input("estimated monthly storage cost exceeds u64"))?;

    Ok(CostEstimate {
        provider,
        tier: StorageTier::Standard,
        storage_bytes: request.storage_bytes,
        monthly_cost: MicroUsd(monthly_cost),
        estimated_at: request.now,
        estimator_version: pricing.estimator_version.clone(),
    })
}

fn ensure_provider(expected: StorageProvider, actual: StorageProvider) -> CatalogResult<()> {
    if expected != actual {
        return Err(invalid_input(
            "cost estimator does not match the requested storage provider",
        ));
    }
    Ok(())
}

fn invalid_input(message: &str) -> CatalogError {
    CatalogError {
        kind: CatalogErrorKind::InvalidInput,
        message: message.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::{CrusoeCostEstimator, LocalCostEstimator, OracleCostEstimator};
    use dataset_manager_catalog::{CostEstimationRequest, CostEstimator};
    use dataset_manager_domain::{MicroUsd, StorageProvider, StorageTier, TimestampMillis};

    const ONE_GIB: u64 = 1024 * 1024 * 1024;

    #[test]
    fn local_cost_is_always_zero() {
        let estimate = run_estimate(&LocalCostEstimator, StorageProvider::Local, u64::MAX);
        assert_eq!(estimate.monthly_cost, MicroUsd(0));
        assert_eq!(estimate.tier, StorageTier::Local);
    }

    #[test]
    fn crusoe_uses_configured_standard_tier_rate() {
        let estimator =
            CrusoeCostEstimator::new(25_000, "crusoe-standard-2026-08").expect("valid pricing");
        let estimate = run_estimate(&estimator, StorageProvider::Crusoe, ONE_GIB / 2);
        assert_eq!(estimate.monthly_cost, MicroUsd(12_500));
        assert_eq!(estimate.tier, StorageTier::Standard);
    }

    #[test]
    fn oracle_rounds_fractional_micro_usd_up() {
        let estimator =
            OracleCostEstimator::new(25_000, "oracle-standard-2026-08").expect("valid pricing");
        let estimate = run_estimate(&estimator, StorageProvider::Oracle, 1);
        assert_eq!(estimate.monthly_cost, MicroUsd(1));
    }

    fn run_estimate(
        estimator: &dyn CostEstimator,
        provider: StorageProvider,
        storage_bytes: u64,
    ) -> dataset_manager_domain::CostEstimate {
        let future = estimator.estimate(CostEstimationRequest {
            provider,
            storage_bytes,
            now: TimestampMillis(42),
        });
        futures_lite::future::block_on(future).expect("cost estimate")
    }
}
