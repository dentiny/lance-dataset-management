# Roadmap and deferred work

## Required delivery milestones

- [x] M0: freeze architecture, gRPC contract, Rust SDK, and component boundaries
- [x] M1: implement the SQLite catalog and repository contract tests
- [x] M2: implement the tonic gRPC catalog service and read-only Lance inspection
- [ ] M3: implement the server-rendered management UI
- [x] M4: implement lease-safe reconciliation with a fake cleaner
- [ ] M5: implement normal Lance branch deletion

## Deferred V1 core hardening

- [ ] Build release containers for the manager and reconciler
- [ ] Validate production configuration at startup
- [ ] Add graceful reconciler shutdown and queue draining
- [ ] Add health probes, structured logs, and operational metrics
- [ ] Document and test SQLite backup, restore, and migration procedures
- [ ] Package a single-replica Kubernetes deployment with persistent storage
- [ ] Run restart and end-to-end retention tests

## Deferred schema evolution

- [ ] Add an ordered `schema_migrations` table with migration checksums
- [ ] Apply each pending migration exactly once in a transaction
- [ ] Reject modified migration checksums and databases newer than the binary
- [ ] Add upgrade tests from every supported historical schema fixture
- [ ] Add backend-specific migration sets for future PostgreSQL or Spanner adapters

## Deferred application write WAL

- [ ] Add durable `prepared`, `committed`, `aborted`, and `expired` write intents
- [ ] Add idempotent prepare, commit, and abort APIs
- [ ] Use the write-intent ID as the registration idempotency token
- [ ] Recover a Lance commit that occurred before catalog publication
- [ ] Clean abandoned data only when the intent has exclusive ownership
- [ ] Block branch deletion while a write intent can still publish
- [ ] Test crashes at every write/catalog boundary

This application-level WAL is distinct from SQLite WAL journal mode, which is
enabled as part of M1. It is not part of the M0–M5 delivery plan.

## Deferred capabilities

- [ ] Add configurable page size and keyset pagination to revision listing
- [ ] Add partitioned reconciliation scans so workers poll disjoint deletion candidates
- [ ] Expose Lance branch ancestry in the revision detail API and UI
- [ ] Add automatic reconciliation retries with backoff and retry limits
- [ ] Define retention and pruning for terminal reconciliation tasks without losing blocked/failure status
- [ ] Add PostgreSQL or Spanner persistence adapters
- [ ] Add safe registration and cleanup pins for external-root shallow clones
- [ ] Add application-level branch-head, child, tag, active-revision, and topology deletion guards
- [ ] Add authentication and authorization
- [ ] Add retention-change actor auditing
- [ ] Add retention and cost history if historical reporting becomes necessary
