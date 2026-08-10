use dataset_manager_catalog::{CatalogError, CatalogErrorKind};

#[allow(clippy::needless_pass_by_value)]
pub(crate) fn storage_error(error: sqlx::Error) -> CatalogError {
    let kind = match &error {
        sqlx::Error::Database(database_error) if database_error.is_unique_violation() => {
            CatalogErrorKind::Conflict
        }
        sqlx::Error::Database(database_error)
            if database_error.is_check_violation() || database_error.is_foreign_key_violation() =>
        {
            CatalogErrorKind::InvalidInput
        }
        _ => CatalogErrorKind::Storage,
    };
    CatalogError {
        kind,
        message: error.to_string(),
    }
}

pub(crate) fn catalog_error(kind: CatalogErrorKind, message: impl Into<String>) -> CatalogError {
    CatalogError {
        kind,
        message: message.into(),
    }
}
