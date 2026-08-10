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
- Creation timestamp, creator, and optional pipeline name
- Optional retention in seconds; omission means retain forever
- Required storage provider: Crusoe, Oracle, or local

The catalog assigns a UUIDv7 for a new root. Registration retry guarantees are
deferred to the write-intent TODO, where the intent ID becomes the idempotency
token.

The manager validates that the submitted Lance root, branch, and version exist
and obtains storage bytes before publishing metadata. The caller does not
provide cost:

- Crusoe and Oracle use their configured monthly GiB rates.
- Local always returns `0` micro-USD per month.

The response includes overall revision storage bytes and estimated monthly
cost. Storage bytes are the total size reported by Lance for that revision, not
only the bytes introduced by that version. Provider and estimator version are
not persisted or returned.

## ListRevisions

Supports:

- Dataset ID and creator filters
- Creation timestamp range
- Deletion timestamp range; forever-retained revisions do not match this filter
- Creation, deletion, or estimated-cost sorting
- Ascending or descending direction

V1 returns at most 50 revisions. Unspecified sort and direction mean creation
time descending:

```text
creation_timestamp DESC, dataset_id ASC, branch ASC, version DESC
```

## GetRevision

Accepts a structured `LanceDatasetVersionId`, so hierarchical branch names
containing `/` require no URL escaping. The response includes catalog metadata
and the current reconciliation state.

## UpdateRetention

Accepts:

- Structured revision key
- Optional new retention in seconds; omission means retain forever
- Expected `update_timestamp_ms` from the revision being edited
- Identity of the actor performing the update

A successful call recomputes or clears deletion time, atomically creates or
removes the reconciliation task, and assigns a strictly newer
`update_timestamp_ms`.
A timestamp mismatch returns `ABORTED`. Expired or deleted revisions cannot be
revived in V1.

## Error mapping

- `INVALID_ARGUMENT`: malformed key, filters, retention, or cost
- `NOT_FOUND`: catalog revision or submitted Lance reference does not exist
- `ABORTED`: `expected_update_timestamp_ms` does not match the current revision
- `FAILED_PRECONDITION`: request violates lifecycle or leaf-deletion policy
- `UNAVAILABLE`: transient database, storage, or network failure
- `INTERNAL`: unexpected invariant or implementation failure

The Rust SDK returns tonic `Status` values without hiding their gRPC codes.
Automatic retries are not enabled in M0.
