# Dataset manager Rust client

This crate is the supported Rust SDK for
`dataset_manager.v1.DatasetCatalogService`.

It wraps the protobuf-generated tonic client and exposes typed methods for:

- Registering a committed pipeline revision
- Listing managed revisions
- Fetching one managed revision
- Updating retention with `update_timestamp` compare-and-swap

The SDK intentionally returns tonic `Status` errors so callers can inspect
standard gRPC codes. M0 does not add implicit retries; callers should set
deadlines and retry only documented idempotent operations.

```rust,no_run
use dataset_manager_client::{proto, DatasetManagerClient};

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let mut client = DatasetManagerClient::connect("http://127.0.0.1:50051").await?;
let page = client
    .list_revisions(proto::ListRevisionsRequest::default())
    .await?;

println!("{} managed revisions", page.revisions.len());
# Ok(())
# }
```
