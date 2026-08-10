-- SQLite connection setup must enable:
--   PRAGMA foreign_keys = ON;
--   PRAGMA journal_mode = WAL;
--   PRAGMA busy_timeout = <configured milliseconds>;

CREATE TABLE datasets (
    dataset_id TEXT NOT NULL,
    branch TEXT NOT NULL,
    version INTEGER NOT NULL,

    registration_idempotency_key TEXT NOT NULL UNIQUE,
    root_uri TEXT NOT NULL,
    manifest_id TEXT,

    created_at_ms INTEGER NOT NULL,
    creator TEXT NOT NULL,
    pipeline_name TEXT,

    retention_seconds INTEGER NOT NULL,
    deletion_at_ms INTEGER NOT NULL,

    storage_provider TEXT NOT NULL,
    storage_tier TEXT NOT NULL,
    estimated_storage_bytes INTEGER NOT NULL,
    estimated_monthly_cost_microusd INTEGER NOT NULL,
    cost_estimated_at_ms INTEGER NOT NULL,
    cost_estimator_version TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',

    state TEXT NOT NULL DEFAULT 'active'
        CHECK (state IN ('active', 'expired', 'deleted')),
    generation INTEGER NOT NULL DEFAULT 1,
    registered_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    actually_deleted_at_ms INTEGER,

    PRIMARY KEY (dataset_id, branch, version),

    CHECK (length(dataset_id) > 0),
    CHECK (length(branch) BETWEEN 1 AND 512),
    CHECK (version >= 1),
    CHECK (retention_seconds >= 0),
    CHECK (
        deletion_at_ms =
        created_at_ms + retention_seconds * 1000
    ),
    CHECK (storage_provider IN ('crusoe', 'oracle', 'local')),
    CHECK (storage_tier IN ('standard', 'local')),
    CHECK (estimated_storage_bytes >= 0),
    CHECK (estimated_monthly_cost_microusd >= 0),
    CHECK (length(cost_estimator_version) > 0),
    CHECK (
        (
            storage_provider = 'local' AND
            storage_tier = 'local' AND
            estimated_monthly_cost_microusd = 0
        ) OR (
            storage_provider IN ('crusoe', 'oracle') AND
            storage_tier = 'standard'
        )
    ),
    CHECK (generation >= 1),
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
            'retry_wait',
            'gc_pending',
            'succeeded',
            'dead'
        )),
    expected_generation INTEGER,

    lease_owner TEXT,
    lease_until_ms INTEGER,
    fence_token INTEGER NOT NULL DEFAULT 0,

    next_attempt_at_ms INTEGER NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    result_json TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,

    PRIMARY KEY (dataset_id, branch, version),
    FOREIGN KEY (dataset_id, branch, version)
        REFERENCES datasets(dataset_id, branch, version)
        ON DELETE RESTRICT,

    CHECK (expected_generation IS NULL OR expected_generation >= 1),
    CHECK (fence_token >= 0),
    CHECK (attempt_count >= 0),
    CHECK (result_json IS NULL OR json_valid(result_json)),
    CHECK (
        (
            state = 'leased' AND
            lease_owner IS NOT NULL AND
            lease_until_ms IS NOT NULL AND
            expected_generation IS NOT NULL
        ) OR state != 'leased'
    )
) STRICT, WITHOUT ROWID;

CREATE INDEX idx_datasets_recent
ON datasets (
    created_at_ms DESC,
    dataset_id,
    branch,
    version DESC
);

CREATE INDEX idx_datasets_creator_recent
ON datasets (
    creator,
    created_at_ms DESC,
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
WHERE state = 'active';

CREATE INDEX idx_reconciliation_runnable
ON reconciliation_tasks (
    next_attempt_at_ms,
    dataset_id,
    branch,
    version
)
WHERE state IN ('scheduled', 'retry_wait', 'gc_pending');

CREATE INDEX idx_reconciliation_expired_lease
ON reconciliation_tasks (
    lease_until_ms,
    dataset_id,
    branch,
    version
)
WHERE state = 'leased';
