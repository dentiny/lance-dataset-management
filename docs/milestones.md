# Delivery milestones

Each milestone ends in a demonstrable, testable increment. Destructive Lance
behavior is not enabled until task concurrency has been proven with a fake
cleaner.

## M0 — Contracts and component boundaries

Deliver the workspace structure, domain types, service traits, SQLite DDL,
versioned protobuf contract, generated tonic API crate, Rust client SDK
boundary, provider-specific cost-estimator port and implementations, lifecycle
policy, and deferred-work list.

Success means the workspace compiles, the migration expresses all agreed
constraints and indexes, protobuf code generation is reproducible, the SDK
compiles against it, and no unresolved design choice blocks M1.

## M1 — SQLite catalog

Implement migrations and `MetadataRepository` using an on-disk WAL database.
Add registration, lookup, filters, keyset pagination, retention compare-and-set,
atomic claims, lease renewal, fencing, retry, and completion.

Success means concurrent connections cannot claim the same fencing generation,
stale retention updates fail, required queries use their intended indexes, and
adapter contract tests pass against an on-disk database.

## M2 — Catalog service

Implement the tonic gRPC server, post-commit registration, UUIDv7 assignment,
read-only Lance validation, provider-selected cost estimation,
list/detail/retention RPCs, standard gRPC health checks, errors, deadlines,
and tracing.

Success means a real committed Lance revision can be registered, invalid
references leave no partial metadata, the Rust SDK passes service integration
tests, and RPC handlers contain no SQL.

## M3 — Management UI

Implement server-rendered pages for the newest 50 revisions, filters, sorting,
keyset navigation, revision details, Lance-derived branch ancestry, task state,
and retention updates.

Success means every agreed workflow works without JavaScript and stale retention
forms display a conflict instead of overwriting data.

## M4 — Reconciliation engine

Implement polling, bounded concurrency, lease renewal, fencing, backoff, retry
limits, shutdown, and crash recovery around a scripted fake cleaner.

Success means stale workers cannot update reclaimed tasks, retention extension
prevents deletion, and failures at each work boundary recover automatically.

## M5 — Lance leaf-branch deletion

Implement topology inspection and normal Lance branch deletion. Reject `main`,
non-head versions, child branches, tags, active managed revisions, and topology
changes. External-root shallow clones remain unsupported.

Success means only an eligible expired leaf branch is deleted, blocked branches
move to `gc_pending`, force deletion is never used, and retries are idempotent.

## M6 — V1 core hardening

Add release containers, validated configuration, signals, probes, metrics,
backup/restore procedures, migration testing, and a documented single-file
SQLite deployment topology.

Success means a clean deployment completes the registration-to-deletion flow,
survives process restarts, and exposes enough telemetry to diagnose overdue,
blocked, and failed tasks.

## M7 — Application write WAL

Add durable write intents and idempotent prepare/commit/abort APIs. Use the
write-intent ID as the registration idempotency token, recover commits that
occur before catalog publication, clean exclusively owned abandoned writes,
and prevent reconciliation from racing with an active writer.

Success means every failure boundary is idempotently recoverable and no
abandoned cleanup can remove committed or shared data.
