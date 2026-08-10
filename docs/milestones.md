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
Add registration, lookup, fixed-limit filtering and sorting, retention
updates, atomic claims, long lease timestamps, failure, and completion.

Success means concurrent connections cannot claim the same available task,
forever-retained revisions have no reconciliation task, stale timestamp CAS
updates fail, retention changes are rejected after a revision expires, required
query fields have declared indexes, and adapter contract tests pass against an
on-disk database.

## M2 — Catalog service

Implement the tonic gRPC server, post-commit registration, read-only Lance
validation, provider-selected cost estimation, list/detail/retention RPCs,
standard gRPC health checks, errors, and deadlines.

Success means a real committed Lance revision can be registered, invalid
references leave no partial metadata, the Rust SDK passes service integration
tests, and RPC handlers contain no SQL.

## M3 — Management UI

Implement server-rendered pages for the newest 50 revisions, filters, sorting,
human-readable overall storage size, revision details, and retention updates.

Success means every agreed workflow works without JavaScript and retention
editing is unavailable after a revision leaves the active state.

## M4 — Reconciliation engine

Implement polling, a bounded task queue, bounded concurrency, long lease
timestamps, terminal failure recording, and crash recovery around a scripted
fake cleaner.

Success means active leases prevent duplicate claims, retention extension
prevents deletion, and failures at each work boundary are recorded clearly.

## M5 — Lance branch deletion

Implement normal Lance branch deletion for leased reconciliation tasks. Rely on
Lance's own validation in this delivery increment.

Success means Lance deletion succeeds or its error is retained on the failed
task, and force deletion is never used.
