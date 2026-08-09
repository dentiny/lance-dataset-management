//! Backend-independent domain types for managed Lance dataset revisions.

use std::error::Error;
use std::fmt::{Display, Formatter};

/// A stable catalog identifier assigned by the management service.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DatasetId(String);

impl DatasetId {
    /// Creates a non-empty dataset identifier.
    ///
    /// # Errors
    ///
    /// Returns [`DomainError::EmptyDatasetId`] when the value is empty.
    pub fn new(value: impl Into<String>) -> Result<Self, DomainError> {
        let value = value.into();
        if value.is_empty() {
            return Err(DomainError::EmptyDatasetId);
        }
        Ok(Self(value))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A case-sensitive Lance branch name. `main` is represented explicitly.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BranchName(String);

impl BranchName {
    /// Creates a case-sensitive branch name.
    ///
    /// # Errors
    ///
    /// Returns [`DomainError::InvalidBranchName`] when the value is empty or
    /// longer than 512 bytes.
    pub fn new(value: impl Into<String>) -> Result<Self, DomainError> {
        let value = value.into();
        if value.is_empty() || value.len() > 512 {
            return Err(DomainError::InvalidBranchName);
        }
        Ok(Self(value))
    }

    #[must_use]
    pub fn main() -> Self {
        Self("main".to_owned())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[must_use]
    pub fn is_main(&self) -> bool {
        self.0 == "main"
    }
}

/// The globally unique catalog key for one managed pipeline output.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RevisionKey {
    pub dataset_id: DatasetId,
    pub branch: BranchName,
    pub version: u64,
}

impl RevisionKey {
    /// Creates a globally unique managed revision key.
    ///
    /// # Errors
    ///
    /// Returns [`DomainError::InvalidVersion`] when `version` is zero.
    pub fn new(
        dataset_id: DatasetId,
        branch: BranchName,
        version: u64,
    ) -> Result<Self, DomainError> {
        if version == 0 {
            return Err(DomainError::InvalidVersion);
        }
        Ok(Self {
            dataset_id,
            branch,
            version,
        })
    }
}

/// UTC Unix timestamp represented as milliseconds.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct TimestampMillis(pub i64);

/// Retention duration represented as whole seconds.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct RetentionSeconds(pub u64);

/// Fixed-point estimated monthly cost in millionths of one US dollar.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct MicroUsd(pub u64);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DatasetState {
    Active,
    Expired,
    Deleted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReconciliationState {
    Scheduled,
    Leased,
    RetryWait,
    GcPending,
    Succeeded,
    Dead,
}

/// The current catalog view of one pipeline-published Lance revision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DatasetRevision {
    pub key: RevisionKey,
    pub root_uri: String,
    pub manifest_id: Option<String>,
    pub created_at: TimestampMillis,
    pub creator: String,
    pub pipeline_name: Option<String>,
    pub retention: RetentionSeconds,
    pub deletion_at: TimestampMillis,
    pub estimated_monthly_cost: Option<MicroUsd>,
    pub cost_estimated_at: Option<TimestampMillis>,
    pub state: DatasetState,
    pub generation: u64,
    pub registered_at: TimestampMillis,
    pub updated_at: TimestampMillis,
    pub actually_deleted_at: Option<TimestampMillis>,
}

/// Durable scheduling and lease state for one revision's deletion workflow.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReconciliationTask {
    pub key: RevisionKey,
    pub state: ReconciliationState,
    pub expected_generation: Option<u64>,
    pub lease_owner: Option<String>,
    pub lease_until: Option<TimestampMillis>,
    pub fence_token: u64,
    pub next_attempt_at: TimestampMillis,
    pub attempt_count: u32,
    pub last_error: Option<String>,
    pub result_json: Option<String>,
    pub created_at: TimestampMillis,
    pub updated_at: TimestampMillis,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SortField {
    CreatedAt,
    DeletionAt,
    EstimatedMonthlyCost,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SortDirection {
    Ascending,
    Descending,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DomainError {
    EmptyDatasetId,
    InvalidBranchName,
    InvalidVersion,
}

impl Display for DomainError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyDatasetId => formatter.write_str("dataset ID cannot be empty"),
            Self::InvalidBranchName => {
                formatter.write_str("branch name must contain between 1 and 512 bytes")
            }
            Self::InvalidVersion => formatter.write_str("Lance version must be greater than zero"),
        }
    }
}

impl Error for DomainError {}

#[cfg(test)]
mod tests {
    use super::{BranchName, DatasetId, RevisionKey};

    #[test]
    fn rejects_zero_version() {
        let dataset_id = DatasetId::new("dataset").expect("valid dataset ID");
        let result = RevisionKey::new(dataset_id, BranchName::main(), 0);
        assert!(result.is_err());
    }

    #[test]
    fn main_branch_is_explicit() {
        assert!(BranchName::main().is_main());
    }
}
