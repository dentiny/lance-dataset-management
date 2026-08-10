-- SQLite connection setup must enable:
--   PRAGMA foreign_keys = ON;
--   PRAGMA journal_mode = WAL;
--   PRAGMA busy_timeout = <configured milliseconds>;

CREATE TABLE datasets (
    dataset_id TEXT NOT NULL,
    branch TEXT NOT NULL,
    version INTEGER NOT NULL,

    root_uri TEXT NOT NULL,

    creation_timestamp_ms INTEGER NOT NULL,
    creator TEXT NOT NULL,
    pipeline_name TEXT,

    -- Both NULL means retain forever.
    retention_seconds INTEGER,
    deletion_at_ms INTEGER,

    storage_bytes INTEGER NOT NULL,
    estimated_monthly_cost_microusd INTEGER NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',

    state TEXT NOT NULL DEFAULT 'active'
        CHECK (state IN ('active', 'expired', 'deleted')),
    registered_at_ms INTEGER NOT NULL,
    update_timestamp_ms INTEGER NOT NULL,
    actually_deleted_at_ms INTEGER,

    PRIMARY KEY (dataset_id, branch, version),

    CHECK (length(dataset_id) > 0),
    CHECK (length(branch) BETWEEN 1 AND 512),
    CHECK (version >= 1),
    CHECK (retention_seconds IS NULL OR retention_seconds >= 0),
    CHECK (
        (
            retention_seconds IS NULL AND
            deletion_at_ms IS NULL
        ) OR (
            retention_seconds IS NOT NULL AND
            deletion_at_ms IS NOT NULL AND
            deletion_at_ms =
                creation_timestamp_ms + retention_seconds * 1000
        )
    ),
    CHECK (storage_bytes >= 0),
    CHECK (estimated_monthly_cost_microusd >= 0),
    CHECK (json_valid(metadata_json))
) STRICT, WITHOUT ROWID;

CREATE TABLE reconciliation_tasks (
    dataset_id TEXT NOT NULL,
    branch TEXT NOT NULL,
    version INTEGER NOT NULL,

    state TEXT NOT NULL DEFAULT 'scheduled'
        CHECK (state IN (
            'scheduled',
            'leased',
            'gc_pending',
            'succeeded',
            'failed'
        )),
    -- Exclusive claim deadline; set only while leased and configured to at
    -- least 10x the expected maximum cleanup duration.
    lease_until_ms INTEGER,

    scheduled_at_ms INTEGER NOT NULL,
    status_reason TEXT,
    result_json TEXT,
    creation_timestamp_ms INTEGER NOT NULL,
    update_timestamp_ms INTEGER NOT NULL,

    PRIMARY KEY (dataset_id, branch, version),
    FOREIGN KEY (dataset_id, branch, version)
        REFERENCES datasets(dataset_id, branch, version)
        ON DELETE RESTRICT,

    CHECK (result_json IS NULL OR json_valid(result_json)),
    CHECK (
        (
            state = 'leased' AND
            lease_until_ms IS NOT NULL
        ) OR state != 'leased'
    )
) STRICT, WITHOUT ROWID;

CREATE INDEX idx_datasets_recent
ON datasets (
    creation_timestamp_ms DESC,
    dataset_id,
    branch,
    version DESC
);

CREATE INDEX idx_datasets_creator_recent
ON datasets (
    creator,
    creation_timestamp_ms DESC,
    dataset_id,
    branch,
    version DESC
);

CREATE INDEX idx_datasets_deletion
ON datasets (
    deletion_at_ms DESC,
    dataset_id,
    branch,
    version DESC
);

CREATE INDEX idx_datasets_cost
ON datasets (
    estimated_monthly_cost_microusd DESC,
    dataset_id,
    branch,
    version DESC
);

CREATE INDEX idx_datasets_due
ON datasets (
    deletion_at_ms,
    dataset_id,
    branch,
    version
)
WHERE state = 'active' AND deletion_at_ms IS NOT NULL;

CREATE INDEX idx_reconciliation_runnable
ON reconciliation_tasks (
    scheduled_at_ms,
    dataset_id,
    branch,
    version
)
WHERE state = 'scheduled';

CREATE INDEX idx_reconciliation_expired_lease
ON reconciliation_tasks (
    lease_until_ms,
    dataset_id,
    branch,
    version
)
WHERE state = 'leased';
