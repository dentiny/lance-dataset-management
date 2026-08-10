# lance-dataset-management

Rust control plane for cataloging, browsing, retaining, and reconciling
pipeline-published [Lance](https://lance.org/) dataset revisions.

## Status

Milestones 0 and 1 establish the contracts and the tested on-disk `SQLite`
metadata repository. Service, UI, and reconciliation binaries are implemented
in later milestones.

## Workspace

```text
apps/
  manager/               tonic gRPC service and server-rendered UI
  reconciler/            Lease-safe reconciliation worker
crates/
  domain/                Backend-independent identities and state
  catalog/               Repository, Lance, and cleanup ports
  cost-estimator/        Local, Crusoe, and Oracle cost estimators
  grpc-api/              Generated protobuf messages and service stubs
  client-sdk/            Supported Rust gRPC client
  persistence-sqlite/    SQLite metadata adapter
  lance-adapter/         Lance inspection and leaf-branch deletion
proto/                   Versioned client/server protocol
docs/                    Architecture, API, and milestone contracts
migrations/sqlite/       Canonical SQLite schema
```

The central managed identity is `(dataset_id, branch, version)`. V1 stores one
row per pipeline-published revision and at most one durable reconciliation task
per revision; forever-retained revisions have no task.

## Design documents

- [Initial architecture](docs/architecture.md)
- [V1 gRPC contract](docs/api-v1.md)
- [Delivery milestones](docs/milestones.md)
- [Roadmap and deferred work](TODO.md)

## Development

```sh
cargo fmt --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```
