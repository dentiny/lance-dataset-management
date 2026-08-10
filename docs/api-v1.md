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
- Required pipeline-generated `idempotency_key`
- Root URI, branch, Lance version, and optional manifest identity
- Creation time, creator, and optional pipeline name
- Retention and required storage provider: Crusoe, Oracle, or local

The catalog assigns a UUIDv7 for a new root. Retrying an idempotency key with an
equivalent request returns the original revision. Reusing the key with a
different request returns `ALREADY_EXISTS`.

The manager validates that the submitted Lance root, branch, and version exist
and obtains storage bytes before publishing metadata. The caller does not
provide cost:

- Crusoe and Oracle use their configured standard-tier monthly GiB rates.
- Local always returns `0` micro-USD per month.

The response includes provider, tier, input storage bytes, estimated monthly
cost, estimation timestamp, and estimator/pricing version.

## ListRevisions

Supports:

- Dataset ID and creator filters
- Creation timestamp range
- Deletion timestamp range
- Creation, deletion, or estimated-cost sorting
- Ascending or descending direction
- Opaque keyset page tokens

A page size of zero means 50; the maximum accepted value is 200. Unspecified
sort and direction mean creation time descending:

```text
created_at DESC, dataset_id ASC, branch ASC, version DESC
```

The page token is versioned and bound to the filters, sort field, and direction.
Changing those values requires starting without a token.

## GetRevision

Accepts a structured `RevisionKey`, so hierarchical branch names containing
`/` require no URL escaping. The response includes catalog metadata, current
reconciliation state, and branch ancestry read from Lance.

## UpdateRetention

Accepts:

- Structured revision key
- New retention in seconds
- Expected metadata generation
- Identity of the actor performing the update

A successful call recomputes deletion time and increments generation. A stale
generation returns `ABORTED`. Deleted revisions cannot be revived in V1.

## Error mapping

- `INVALID_ARGUMENT`: malformed key, filters, page token, retention, or cost
- `NOT_FOUND`: catalog revision or submitted Lance reference does not exist
- `ALREADY_EXISTS`: conflicting registration idempotency key
- `ABORTED`: optimistic generation or lease was superseded
- `FAILED_PRECONDITION`: request violates lifecycle or leaf-deletion policy
- `UNAVAILABLE`: transient database, storage, or network failure
- `INTERNAL`: unexpected invariant or implementation failure

The Rust SDK returns tonic `Status` values without hiding their gRPC codes.
Automatic retries are not enabled in M0; callers may safely retry documented
idempotent operations with a deadline.
