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
    `-- RevisionCleaner: normal Lance branch deletion
```

Both applications depend on the same `MetadataRepository` trait and point at
the same catalog database. They cannot share a literal `Arc` across process
boundaries.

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
scheduled --claim--> leased --deleted--------> succeeded
                         |
                         `--Lance error-------> failed

leased --lease expires--> leased by a later claim
```

`failed` and `succeeded` are terminal in V1. A failed task retains the Lance or
catalog error as its status reason. Automatic retry and backoff are deferred.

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

Shutdown stops new claims, drains in-flight work, and then exits.

## Execution and deletion

Each claimed task carries `(root_uri, branch, version)`. The execution path is:

1. Open the registered Lance root.
2. Call Lance's normal `delete_branch` operation with the task branch. Force
   deletion is never used.
3. Apply `cleanup_timeout` to the deletion future. The default is 30 seconds.
4. Record success, a Lance error, or a timeout in the catalog.

When `cleanup_timeout` expires, Tokio drops the deletion future and the task is
recorded as failed. This bounds how long a worker remains occupied, but cannot
guarantee cancellation of an external object-store operation that already
completed remotely.

The task version determines which catalog revision schedules cleanup, but this
PR does not compare it with the current Lance branch head. Application-level
head, child, tag, active-revision, and topology checks are deferred.

## Database updates and races

Database writes are divided as follows:

- The manager registers revisions and changes retention.
- `claim_tasks` owns scheduling-to-lease and active-to-expired transitions.
- The reconciliation engine records failure or successful completion.
- The Lance inspector and cleaner never update catalog metadata.

## Lease limitation

V1 uses a long lease configured to at least ten times the cleanup timeout and
runs one reconciler replica. The current schema intentionally has
no lease owner, fencing token, or renewal operation. Multi-replica
reconciliation is unsupported.
