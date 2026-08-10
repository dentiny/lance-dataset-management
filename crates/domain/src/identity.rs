use crate::DomainError;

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
pub struct LanceDatasetVersionId {
    pub dataset_id: DatasetId,
    pub branch: BranchName,
    pub version: u64,
}

impl LanceDatasetVersionId {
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

#[cfg(test)]
mod tests {
    use super::{BranchName, DatasetId, LanceDatasetVersionId};

    #[test]
    fn rejects_zero_version() {
        let dataset_id = DatasetId::new("dataset").expect("valid dataset ID");
        let result = LanceDatasetVersionId::new(dataset_id, BranchName::main(), 0);
        assert!(result.is_err());
    }

    #[test]
    fn main_branch_is_explicit() {
        assert!(BranchName::main().is_main());
    }
}
