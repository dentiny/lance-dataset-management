use crate::TimestampMillis;

/// Fixed-point estimated monthly cost in millionths of one US dollar.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct MicroUsd(pub u64);

/// Object-storage provider used by a managed revision.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum StorageProvider {
    Crusoe,
    Oracle,
    Local,
}

/// Pricing tier used to calculate an estimate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageTier {
    Standard,
    Local,
}

/// Reproducible monthly storage-cost estimate for one managed revision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CostEstimate {
    pub provider: StorageProvider,
    pub tier: StorageTier,
    pub storage_bytes: u64,
    pub monthly_cost: MicroUsd,
    pub estimated_at: TimestampMillis,
    pub estimator_version: String,
}
