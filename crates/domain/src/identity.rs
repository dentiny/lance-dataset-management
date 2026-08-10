use crate::DomainError;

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
}

/// The globally unique catalog key for one managed pipeline output.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct LanceDatasetVersionId {
    pub root_uri: String,
    pub branch: BranchName,
    pub version: u64,
}

impl LanceDatasetVersionId {
    /// Creates a globally unique managed revision key.
    ///
    /// # Errors
    ///
    /// Returns an error when `root_uri` is empty or `version` is zero.
    pub fn new(
        root_uri: impl Into<String>,
        branch: BranchName,
        version: u64,
    ) -> Result<Self, DomainError> {
        let root_uri = root_uri.into();
        if root_uri.is_empty() {
            return Err(DomainError::EmptyRootUri);
        }
        if version == 0 {
            return Err(DomainError::InvalidVersion);
        }
        Ok(Self {
            root_uri,
            branch,
            version,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{BranchName, LanceDatasetVersionId};

    #[test]
    fn rejects_zero_version() {
        let result = LanceDatasetVersionId::new("file:///dataset", BranchName::main(), 0);
        assert!(result.is_err());
    }
}
