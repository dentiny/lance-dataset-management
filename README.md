# lance-dataset-management

Rust control plane for cataloging, browsing, retaining, and reconciling
pipeline-published [Lance](https://lance.org/) dataset revisions.

![Management UI showing managed Lance revisions](docs/images/management-ui.png)

## What it does

- Registers a committed Lance revision under the global identity
  `(root_uri, branch, version)`.
- Inspects the referenced revision and records its overall storage size and
  estimated monthly cost.
- Serves a versioned tonic gRPC API and supported Rust client SDK.
- Provides a server-rendered management UI for the newest 50 matching
  revisions, filtering, sorting, details, and active-only retention updates.
- Atomically schedules finite-retention revisions for reconciliation.
- Leases due tasks to a bounded worker pool, deletes their Lance branches, and
  records success or terminal failure.

Milestones 0 through 4 are implemented. Deferred production hardening and
future capabilities are tracked in [TODO.md](TODO.md).

## Architecture

```mermaid
flowchart LR
    Pipeline[Pipeline publisher] -->|Commit revision| Lance[Lance storage]
    Pipeline -->|RegisterRevision gRPC| Manager[Manager]
    Browser[Browser] -->|HTTP pages and forms| Manager
    Manager -->|Inspect revision| Lance
    Manager -->|Catalog operations| Repository[MetadataRepository]
    Reconciler[Reconciler] -->|Claim and update tasks| Repository
    Reconciler -->|Delete branch| Lance
    Repository --> SQLite[(SQLite catalog)]
```

The manager contains two surfaces:

- **tonic gRPC** on `127.0.0.1:50051` for pipeline registration and catalog
  clients.
- **Axum + Askama UI** on `127.0.0.1:8080` for browser workflows.

Both surfaces call the same in-process catalog repository. The reconciler is a
separate process that opens the same catalog database through the
`MetadataRepository` contract; neither the manager nor reconciler contains
SQLite-specific queries. The Lance adapter is responsible for revision
inspection and normal branch deletion.

V1 stores one dataset row and at most one durable reconciliation task per
managed revision. Forever-retained revisions have no task. Finite-retention
registration and retention updates schedule the task atomically with the
dataset row.

## Workspace

```text
apps/
  manager/               tonic gRPC service and Askama management UI
  reconciler/            Lease-safe polling and cleanup worker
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
scripts/                 Local preview helpers
```

## Preview the management UI

See the [management UI preview guide](docs/ui-preview.md) to launch a temporary
catalog populated with sample revisions.

## Run the system

### 1. Start the manager

```sh
cargo run -p dataset-manager -- \
  --database-url sqlite://dataset-manager.db \
  --address 127.0.0.1:50051 \
  --http-address 127.0.0.1:8080
```

The manager creates the initial SQLite schema when the database is empty.
Use `dataset-manager --help` to inspect all flags. Crusoe and Oracle
registration require `--crusoe-monthly-micro-usd-per-gib` and
`--oracle-monthly-micro-usd-per-gib`, respectively; local storage cost is zero.

### 2. Register committed revisions

After a pipeline commits a Lance revision, call the gRPC `RegisterRevision`
operation with its root URI, branch, version, creation time, retention, creator,
pipeline name, and storage provider. The manager verifies that the revision
exists before committing catalog metadata.

Use the Rust SDK in [`crates/client-sdk`](crates/client-sdk) or generate a gRPC
client from [`proto/dataset_manager/v1/catalog.proto`](proto/dataset_manager/v1/catalog.proto).
Registration is intentionally not exposed in the management UI.

### 3. Browse and manage retention

Open [http://127.0.0.1:8080/revisions](http://127.0.0.1:8080/revisions).

- Expand **Filters and sorting** to restrict creator, creation time, or deletion
  time and choose a sort order.
- Select a revision to inspect its identity, state, storage, cost, and
  retention.
- Update finite retention or retain a revision forever while its state is
  `active`. Retention editing disappears after the revision expires.

### 4. Start the reconciler

Run the reconciler against the same database:

```sh
cargo run -p dataset-reconciler -- \
  --database-url sqlite://dataset-manager.db
```

The worker periodically claims due tasks, passes them through a bounded queue,
and performs normal Lance branch deletion. Concurrency defaults to 256 and is
capped at 256. The polling interval defaults to and is bounded below by 300
seconds; cleanup timeout defaults to 30 seconds. Run
`dataset-reconciler --help` for every flag.
