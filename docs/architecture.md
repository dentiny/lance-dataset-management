# Initial architecture

## Scope

The V1 control plane catalogs pipeline-published Lance revisions, serves a
server-rendered management UI, and reconciles expired revisions by deleting
eligible leaf branches.

The global identity of a managed revision is:

```text
(root_uri, branch, version)
```

`root_uri` identifies the registered Lance location. A moved or copied dataset
is registered as a new catalog object at its new root. `branch` is
case-sensitive and uses the explicit value `main` for Lance's default branch.
Version numbers come from Lance; the catalog never allocates them.

## Components

```text
apps/manager
  tonic gRPC API + Axum server-rendered UI
       |
crates/catalog
  application ports and operations
       |
       +-- crates/persistence-sqlite
       +-- crates/lance-adapter

crates/grpc-api
  generated protobuf messages, client stubs, and server traits

crates/client-sdk
  supported Rust client around the generated gRPC stub

apps/reconciler
  polling, leases, terminal outcomes, cleanup orchestration
       |
crates/catalog + adapter ports

crates/domain
  backend-independent identities and state
```

Application crates must not issue SQL or call Lance directly. Backend-specific
locking and SQL remain in the persistence adapter. Lance reads and destructive
operations remain in the Lance adapter.

## Client/server protocol

Pipeline clients use the versioned gRPC service
`dataset_manager.v1.DatasetCatalogService`. The protobuf contract under
`proto/dataset_manager/v1` is the source of truth for wire compatibility.

The Rust SDK wraps the generated tonic client so callers do not depend on
server internals. The manager maps protobuf requests into catalog operations;
generated protobuf types do not enter the domain or persistence crates.

The server-rendered UI remains an Axum surface and calls the same catalog
application operations in-process. It is not a second public metadata API.

## Metadata model

V1 intentionally uses two tables:

- `datasets`: one row per managed revision, containing registration, retention,
  cost, and lifecycle metadata.
- `reconciliation_tasks`: at most one durable deletion workflow per managed
  revision, containing scheduling, lease expiration, terminal status, and
  result state. Forever-retained revisions have no task.

The canonical SQLite DDL is
[`migrations/sqlite/0001_initial.sql`](../migrations/sqlite/0001_initial.sql).
Other database adapters may use different physical SQL and indexes while
preserving the domain operations.

The catalog primary key is `(root_uri, branch, version)`, which rejects duplicate
registration of the same physical Lance revision.

## Registration

V1 uses post-commit registration:

1. A pipeline commits a Lance revision.
2. It submits the root URI, branch, version, retention, and storage provider.
3. The manager validates the Lance reference and obtains its storage size.
4. The provider-specific estimator calculates monthly cost.
5. The catalog atomically inserts the dataset and scheduled reconciliation
   task.

Only pipeline-published versions are cataloged. Lance remains authoritative for
all physical manifests, maintenance versions, branches, and tags.
Retry-safe registration is deferred to the write-intent TODO.

## Cost estimation

Cost estimation is a service port with implementations selected by the explicit
registration provider. Provider cannot be reliably inferred from an
S3-compatible URI.

- Crusoe uses a configurable micro-USD/GiB-month rate.
- Oracle uses a configurable micro-USD/GiB-month rate.
- Local always returns zero.

The manager, rather than the caller, calculates cost from Lance-reported storage
bytes. The provider is used only to select an estimator during registration;
it is not persisted. Each stored estimate contains storage bytes and monthly
micro-USD. Rates are configuration, not source-code constants.

`storage_bytes` is also presented directly in the list and detail UI as the
overall size of the managed Lance revision. It is the total size reported for
that revision, not only the incremental bytes introduced by that version.

## Retention

Finite retention is stored as whole seconds, and timestamps are UTC Unix
milliseconds:

```text
pending_deletion_timestamp = creation_timestamp_ms + retention_seconds * 1000
```

When both values are absent, the revision is retained forever and no
reconciliation task is scheduled. Changing between finite and forever retention
creates or removes the task in the same transaction as the dataset update.

Retention updates compare `expected_update_timestamp_ms` with the current row and are
accepted only while the revision is `active`. Every successful mutation assigns
a strictly newer `update_timestamp_ms`; a mismatch is a conflict. Claiming due
reconciliation work atomically changes the revision to `expired`, after which
retention can no longer be changed.

## Reconciliation

The controller/executor flow, logical schema, polling query, database write
ownership, deletion checks, and recovery behavior are specified in
[`reconciliation.md`](reconciliation.md).

Task states are:

```text
scheduled -> leased -> succeeded
                 `---> failed
```

V1 records safety blocks and operational errors as failed tasks with a status
reason. It does not automatically retry failures; a retry and backoff policy is
deferred.

V1 uses one long `lease_until_ms` timestamp, configured to at least ten times
the expected cleanup duration. It does not use lease owners, fencing tokens, or
renewal. Work whose process stops before recording a terminal outcome remains
leased until that deadline, after which another poll can reclaim it. The
initial deployment therefore runs one reconciler replica.

V1 deletes only when all of these remain true immediately before execution:

- The branch is not `main`.
- The target version is the branch head.
- The branch has no child branches.
- No Lance tag references any version on the target branch.
- Every managed revision on the branch is expired.
- The task lease has not expired.

The operation deletes the entire leaf branch through Lance. V1 does not delete
an isolated head version while retaining that branch, use force deletion, or
support external-root shallow clones. Failed topology checks move the task to
`failed` without performing a destructive operation.

## Lineage

V1 stores no application-level lineage and does not expose branch ancestry
through the API or UI. The reconciler still reads branch topology directly from
Lance when validating whether deletion is safe. Cross-dataset pipeline lineage
is out of scope.

## Deployment boundary

SQLite mode uses foreign keys and WAL journal mode. It is limited to a topology
that safely shares one database file. The repository
contract allows a future PostgreSQL or Spanner adapter to use backend-specific
transactions and locking.
