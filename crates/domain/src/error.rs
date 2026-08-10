use std::error::Error;
use std::fmt::{Display, Formatter};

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
