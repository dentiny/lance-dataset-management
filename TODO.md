# Roadmap and deferred work

## Required delivery milestones

- [x] M0: freeze architecture, gRPC contract, Rust SDK, and component boundaries
- [ ] M1: implement the SQLite catalog and repository contract tests
- [ ] M2: implement the Axum catalog API and read-only Lance inspection
- [ ] M3: implement the server-rendered management UI
- [ ] M4: implement lease-safe reconciliation with a fake cleaner
- [ ] M5: implement conservative Lance leaf-branch deletion
- [ ] M6: package, observe, back up, and deploy the V1 core
- [ ] M7: add the required application-level write WAL

## M7 write WAL

The write WAL is required, but follows the core V1 lifecycle:

- [ ] Add durable `prepared`, `committed`, `aborted`, and `expired` write intents
- [ ] Add idempotent prepare, commit, and abort APIs
- [ ] Use the write-intent ID as the registration idempotency token
- [ ] Recover a Lance commit that occurred before catalog publication
- [ ] Clean abandoned data only when the intent has exclusive ownership
- [ ] Block branch deletion while a write intent can still publish
- [ ] Test crashes at every write/catalog boundary

This application-level WAL is distinct from SQLite WAL journal mode, which is
enabled as part of M1.

## Deferred capabilities

- [ ] Add PostgreSQL or Spanner persistence adapters
- [ ] Add safe registration and cleanup pins for external-root shallow clones
- [ ] Add authentication and authorization
- [ ] Add retention-change actor auditing
- [ ] Add retention and cost history if historical reporting becomes necessary
