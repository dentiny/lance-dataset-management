# V1 gRPC contract

The canonical protocol is
[`proto/dataset_manager/v1/catalog.proto`](../proto/dataset_manager/v1/catalog.proto).
M0 generates Rust messages, client stubs, and server traits from this file.
M2 implements the service with tonic.

The package and service are:

```text
dataset_manager.v1.DatasetCatalogService
```

Timestamps are UTC Unix milliseconds, retention uses whole seconds, Lance
versions are unsigned 64-bit integers, and estimated cost is represented in
micro-USD.

## RegisterRevision

Registers one successfully committed pipeline revision. The request includes:

- Optional `dataset_id`; omitted for the first revision at a new root
- Root URI, branch, and Lance version
- Creation time, creator, and optional pipeline name
- Retention and required storage provider: Crusoe, Oracle, or local

The catalog assigns a UUIDv7 for a new root. Registration retry guarantees are
deferred to the write-intent TODO, where the intent ID becomes the idempotency
token.

The manager validates that the submitted Lance root, branch, and version exist
and obtains storage bytes before publishing metadata. The caller does not
provide cost:

- Crusoe and Oracle use their configured monthly GiB rates.
- Local always returns `0` micro-USD per month.

The response includes provider, overall revision storage bytes, estimated
monthly cost, and estimator/pricing version. Storage bytes are the total size
reported by Lance for that revision, not only the bytes introduced by that
version.

## ListRevisions

Supports:

- Dataset ID and creator filters
- Creation timestamp range
- Deletion timestamp range
- Creation, deletion, or estimated-cost sorting
- Ascending or descending direction

V1 returns at most 50 revisions. Unspecified sort and direction mean creation
time descending:

```text
created_at DESC, dataset_id ASC, branch ASC, version DESC
```

## GetRevision

Accepts a structured `LanceDatasetVersionId`, so hierarchical branch names
containing `/` require no URL escaping. The response includes catalog metadata
and the current reconciliation state.

## UpdateRetention

Accepts:

- Structured revision key
- New retention in seconds
- Expected metadata generation
- Identity of the actor performing the update

A successful call recomputes deletion time and increments generation. A stale
generation returns `ABORTED`. Deleted revisions cannot be revived in V1.

## Error mapping

- `INVALID_ARGUMENT`: malformed key, filters, retention, or cost
- `NOT_FOUND`: catalog revision or submitted Lance reference does not exist
- `ABORTED`: optimistic generation or lease was superseded
- `FAILED_PRECONDITION`: request violates lifecycle or leaf-deletion policy
- `UNAVAILABLE`: transient database, storage, or network failure
- `INTERNAL`: unexpected invariant or implementation failure

The Rust SDK returns tonic `Status` values without hiding their gRPC codes.
Automatic retries are not enabled in M0.
