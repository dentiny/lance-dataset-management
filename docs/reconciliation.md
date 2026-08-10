# Reconciliation design

## Responsibility boundaries

The manager and reconciler are separate processes:

```text
manager API                         reconciler
    |                                   |
    | register / update retention       | claim / record outcome
    +---------- MetadataRepository -----+
                         |
                    catalog database

reconciler execution
    |
    +-- LanceInspector: read branch topology
    `-- RevisionCleaner: normal Lance branch deletion
```

Both applications depend on the same `MetadataRepository` trait and point at
the same catalog database. They cannot share a literal `Arc` across process
boundaries. Within the reconciler, the controller and safety-checked cleaner
receive clones of the same `Arc<dyn MetadataRepository>`.

SQL is owned by the persistence adapter. Lance inspection and deletion are
owned by the Lance adapter. The physical deletion worker does not issue SQL;
the reconciliation engine records its outcome through `MetadataRepository`.

## Logical schema

Reconciliation uses two logical tables. Their canonical SQLite definition is
in
[`migrations/sqlite/0001_initial.sql`](../migrations/sqlite/0001_initial.sql).

### `datasets`

One row represents one managed Lance revision:

```text
primary key: (root_uri, branch, version)

retention:
  creation_timestamp_ms
  retention_seconds
  pending_deletion_timestamp

lifecycle:
  state = active | expired | deleted
  update_timestamp_ms
  actually_deleted_at_ms
```

An active finite-retention revision has a corresponding task. A
forever-retained revision has no task.

### `reconciliation_tasks`

At most one task exists for each managed revision:

```text
primary/foreign key: (root_uri, branch, version)

scheduling:
  scheduled_at_ms

lease:
  state
  lease_until_ms

outcome:
  status_reason
  result_json
  update_timestamp_ms
```

The runnable indexes cover scheduled tasks by `scheduled_at_ms` and leased
tasks by `lease_until_ms`.

## Task lifecycle

```text
scheduled --claim--> leased --deleted/absent--> succeeded
                         |
                         `--blocked/error-----> failed

leased --lease expires--> leased by a later claim
```

`failed` and `succeeded` are terminal in V1. A failed task retains a status
reason that distinguishes a safety block from an operational error. Automatic
retry and backoff are deferred.

Claiming a scheduled task also changes its dataset row from `active` to
`expired` in the same database transaction. Completion changes the task to
`succeeded` and its dataset row to `deleted` atomically.

## Controller polling

The controller repeatedly performs the following operation:

1. Read the current time from the injected clock.
2. Calculate `lease_until = now + lease_duration`.
3. Calculate available capacity as `worker_count - in_flight`.
4. Ask `MetadataRepository::claim_tasks` for at most that available capacity.
5. Start every returned task immediately.
6. Refill a worker slot as soon as its task finishes instead of waiting for
   other in-flight tasks.
7. When capacity remains but no task is available, wait for an in-flight task,
   the polling interval, or shutdown.

`worker_count` defaults to 256 and is constrained to the range `1..=256`. The
claim limit and execution limit are therefore always the same, and the
controller never leases work that has no local worker capacity.

The polling interval defaults to 300 seconds and cannot be configured below
300 seconds. Worker slots are still refilled immediately when in-flight work
finishes; the interval controls scans when capacity exists but no work is due.

The repository, not the controller, defines claim atomicity. A claim selects:

- scheduled tasks whose `scheduled_at_ms <= now` while their dataset is
  `active`; and
- leased tasks whose `lease_until_ms < now` while their dataset is `expired`.

The selected rows are updated to `leased` before they are returned. Competing
database connections therefore cannot claim the same available task.

Shutdown stops new claims, drains the already claimed batch, and then exits.

## Execution and deletion

Each claimed task carries `(root_uri, branch, version)`. The execution path is:

1. Reject `main`.
2. Inspect the current Lance branch topology.
3. Require the task version to equal the branch head.
4. Require no child branch to name the target as its parent.
5. Require no Lance tag to reference any version on the target branch.
6. Query the catalog and require every managed revision on the branch to be
   expired.
7. Pass the inspected snapshot to the Lance cleaner.
8. Reinspect and require the snapshot to be unchanged.
9. Call normal Lance branch deletion. Force deletion is never used.
10. Record the terminal result in the catalog.

Deletion removes the entire eligible leaf branch. It does not remove one
manifest version while preserving the branch.

An already absent branch is treated as a successful idempotent cleanup. This
allows recovery when physical deletion succeeded but recording completion
failed.

External-root shallow clones are rejected in V1. Ordinary Lance branches whose
base paths remain beneath the registered root are supported.

## Database updates and races

Database writes are divided as follows:

- The manager registers revisions and changes retention.
- `claim_tasks` owns scheduling-to-lease and active-to-expired transitions.
- The reconciliation engine records failure or successful completion.
- The Lance inspector and cleaner never update catalog metadata.

Registration uses a database-level guard that rejects a new active revision on
a branch while cleanup for that branch is leased. This closes the race between
the final active-revision check and physical branch deletion.

Topology is checked twice: once by the safety policy and once immediately
before deletion by the Lance adapter. Lance does not currently expose a branch
topology compare-and-swap operation, so this is validation rather than a
storage-level topology lock.

## Lease limitation

V1 uses a long lease configured to at least ten times the expected cleanup
duration and runs one reconciler replica. The current schema has no lease owner,
fencing token, or renewal operation.

Before enabling multiple reconciler replicas, claims must return a unique
fencing token. Renewal and every terminal update must compare that token so an
expired worker cannot update a task after a later worker has reclaimed it.
