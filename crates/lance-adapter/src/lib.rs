//! Lance inspection and leaf-branch cleanup adapter boundary.
//!
//! M2 adds read-only revision inspection. M5 adds destructive cleanup.

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct LanceAdapterConfig {
    /// External-root shallow clones are intentionally unsupported in V1.
    pub allow_external_shallow_clones: bool,
}

#[derive(Debug)]
pub struct LanceDatasetAdapter {
    _private: (),
}
