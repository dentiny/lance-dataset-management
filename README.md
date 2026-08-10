# lance-dataset-management

Rust control plane for cataloging, browsing, retaining, and reconciling
pipeline-published [Lance](https://lance.org/) dataset revisions.

## Status

Milestones 0 through 2, 4, and 5 provide the contracts, tested on-disk `SQLite`
repository, tonic gRPC catalog service, lease-safe reconciliation, and
normal Lance branch deletion. The management UI remains later work.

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
  lance-adapter/         Lance inspection and branch deletion
proto/                   Versioned client/server protocol
docs/                    Architecture, API, and milestone contracts
migrations/sqlite/       Canonical SQLite schema
```

The central managed identity is `(root_uri, branch, version)`. V1 stores one
row per pipeline-published revision and at most one durable reconciliation task
per revision; forever-retained revisions have no task.

## Design documents

- [Initial architecture](docs/architecture.md)
- [Reconciliation design](docs/reconciliation.md)
- [V1 gRPC contract](docs/api-v1.md)
- [Delivery milestones](docs/milestones.md)
- [Roadmap and deferred work](TODO.md)

## Development

```sh
cargo fmt --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

Run the manager with local cost estimation:

```sh
DATASET_MANAGER_DATABASE_URL=sqlite://dataset-manager.db \
cargo run -p dataset-manager
```

The service listens on `127.0.0.1:50051` by default. Set
`DATASET_MANAGER_ADDRESS` to change it. Crusoe and Oracle registration are
enabled when `CRUSOE_MONTHLY_MICRO_USD_PER_GIB` and
`ORACLE_MONTHLY_MICRO_USD_PER_GIB` are configured, respectively.

Run the reconciler against the same database:

```sh
DATASET_MANAGER_DATABASE_URL=sqlite://dataset-manager.db \
cargo run -p dataset-reconciler
```

The worker performs normal Lance branch deletion. Poll interval, lease duration,
cleanup timeout, connection count, and concurrency are configurable through
the `DATASET_RECONCILER_*` environment variables used in `apps/reconciler`.
Concurrency defaults to 256 workers and is capped at 256; the worker claims
at most 256 tasks per scan and passes them through a bounded queue. The polling
interval defaults to and is bounded below by 300 seconds. Cleanup timeout
defaults to 30 seconds via `DATASET_RECONCILER_CLEANUP_TIMEOUT_MS`.
