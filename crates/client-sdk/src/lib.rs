//! Rust client SDK for the dataset manager gRPC API.

use dataset_manager_grpc_api::v1::dataset_catalog_service_client::DatasetCatalogServiceClient;
use dataset_manager_grpc_api::v1::{
    GetRevisionRequest, GetRevisionResponse, ListRevisionsRequest, ListRevisionsResponse,
    RegisterRevisionRequest, RegisterRevisionResponse, UpdateRetentionRequest,
    UpdateRetentionResponse,
};
use tonic::Status;
use tonic::transport::Channel;

/// Typed Rust client for `dataset_manager.v1.DatasetCatalogService`.
pub struct DatasetManagerClient {
    inner: DatasetCatalogServiceClient<Channel>,
}

impl DatasetManagerClient {
    /// Connects to a dataset manager gRPC endpoint.
    ///
    /// # Errors
    ///
    /// Returns an error when the endpoint is invalid or the transport
    /// connection cannot be established.
    pub async fn connect(endpoint: impl Into<String>) -> Result<Self, tonic::transport::Error> {
        let inner = DatasetCatalogServiceClient::connect(endpoint.into()).await?;
        Ok(Self { inner })
    }

    /// Creates an SDK client from an existing tonic channel.
    #[must_use]
    pub fn from_channel(channel: Channel) -> Self {
        Self {
            inner: DatasetCatalogServiceClient::new(channel),
        }
    }

    /// Registers one successfully committed pipeline revision.
    ///
    /// # Errors
    ///
    /// Returns a gRPC status when validation, catalog persistence, or transport
    /// fails.
    pub async fn register_revision(
        &mut self,
        request: RegisterRevisionRequest,
    ) -> Result<RegisterRevisionResponse, Status> {
        self.inner
            .register_revision(request)
            .await
            .map(tonic::Response::into_inner)
    }

    /// Lists up to 50 managed revisions with filtering and sorting.
    ///
    /// # Errors
    ///
    /// Returns a gRPC status when the request is invalid or the call fails.
    pub async fn list_revisions(
        &mut self,
        request: ListRevisionsRequest,
    ) -> Result<ListRevisionsResponse, Status> {
        self.inner
            .list_revisions(request)
            .await
            .map(tonic::Response::into_inner)
    }

    /// Gets one managed revision.
    ///
    /// # Errors
    ///
    /// Returns a gRPC status when the revision is absent or the call fails.
    pub async fn get_revision(
        &mut self,
        request: GetRevisionRequest,
    ) -> Result<GetRevisionResponse, Status> {
        self.inner
            .get_revision(request)
            .await
            .map(tonic::Response::into_inner)
    }

    /// Updates retention using `update_timestamp` compare-and-swap.
    ///
    /// # Errors
    ///
    /// Returns a gRPC status when the timestamp is stale, the revision is no
    /// longer active, the request is invalid, or the call fails.
    pub async fn update_retention(
        &mut self,
        request: UpdateRetentionRequest,
    ) -> Result<UpdateRetentionResponse, Status> {
        self.inner
            .update_retention(request)
            .await
            .map(tonic::Response::into_inner)
    }
}

/// Protobuf-generated request, response, enum, and key types.
pub mod proto {
    pub use dataset_manager_grpc_api::v1::*;
}
