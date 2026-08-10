use std::error::Error;
use std::fmt::{Display, Formatter};

pub type CatalogResult<T> = Result<T, CatalogError>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogErrorKind {
    Conflict,
    FailedPrecondition,
    InvalidInput,
    NotFound,
    Storage,
    StaleLease,
    Unsupported,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogError {
    pub kind: CatalogErrorKind,
    pub message: String,
}

impl Display for CatalogError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl Error for CatalogError {}
