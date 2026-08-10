# lance-dataset-management

Rust control plane for cataloging, browsing, retaining, and reconciling
pipeline-published [Lance](https://lance.org/) dataset revisions.

## Status

Milestones 0 through 4 provide the contracts, tested on-disk `SQLite`
repository, tonic gRPC catalog service, server-rendered management UI,
lease-safe reconciliation, and normal Lance branch deletion.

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
cargo run -p dataset-manager -- \
  --database-url sqlite://dataset-manager.db
```

The gRPC service listens on `127.0.0.1:50051`, and the management UI is
available at `http://127.0.0.1:8080/revisions`. Use `--address` and
`--http-address` to change the listeners. The UI renders the newest 50 matching
revisions, supports filtering and sorting, and allows retention updates while a
revision is active. Crusoe and Oracle registration are enabled with
`--crusoe-monthly-micro-usd-per-gib` and
`--oracle-monthly-micro-usd-per-gib`, respectively.

### Preview the management UI

Run the demo script to create a temporary catalog with three revisions, start
the manager, and open the UI:

```sh
bash scripts/preview-ui.sh
```

The temporary database is removed when the script exits. To start the manager
manually against a persistent catalog database instead:

```sh
cargo run -p dataset-manager -- \
  --database-url sqlite://dataset-manager.db \
  --http-address 127.0.0.1:8080
```

Then open the UI:

```sh
open http://127.0.0.1:8080/revisions
```

The empty state is shown when the catalog has no revisions. To exercise the
list, filters, detail page, and retention form, use a database populated through
the gRPC `RegisterRevision` API; registration is intentionally not exposed in
the management UI.

Run the reconciler against the same database:

```sh
cargo run -p dataset-reconciler -- \
  --database-url sqlite://dataset-manager.db
```

The worker performs normal Lance branch deletion. Poll interval, lease duration,
cleanup timeout, connection count, and concurrency are configurable through
command-line flags; run `dataset-reconciler --help` for the full list.
Concurrency defaults to 256 workers and is capped at 256; the worker claims
at most 256 tasks per scan and passes them through a bounded queue. The polling
interval defaults to and is bounded below by 300 seconds. Cleanup timeout
defaults to 30 seconds via `--cleanup-timeout-ms`.
