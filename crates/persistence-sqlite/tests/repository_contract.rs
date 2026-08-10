mod common;

use common::{TestDatabase, registration};
use dataset_manager_catalog::{
    CatalogErrorKind, ClaimTasks, CompleteTask, MetadataRepository, RevisionFilter, RevisionQuery,
    UpdateRetention,
};
use dataset_manager_domain::{
    BranchName, DatasetState, LanceDatasetVersionId, RetentionSeconds, SortDirection, SortField,
    TimestampMillis,
};
use sqlx::Row;

#[tokio::test]
async fn registers_finite_and_forever_revisions() {
    let database = TestDatabase::new(2).await;

    #[rustfmt::skip]
    let finite = database
        .repository
        .register_revision(registration(
            /*root_uri=*/"file:///datasets/dataset-a",
            /*branch=*/"feature",
            /*version=*/1,
            /*creation_timestamp=*/1_000,
            /*retention_seconds=*/Some(60),
            /*creator=*/"alice",
            /*monthly_cost=*/100,
        ))
        .await
        .expect("register finite revision");
    assert_eq!(
        finite.pending_deletion_timestamp,
        Some(TimestampMillis(61_000))
    );
    assert_eq!(finite.state, DatasetState::Active);

    #[rustfmt::skip]
    let forever = database
        .repository
        .register_revision(registration(
            /*root_uri=*/"file:///datasets/dataset-a",
            /*branch=*/"main",
            /*version=*/2,
            /*creation_timestamp=*/2_000,
            /*retention_seconds=*/None,
            /*creator=*/"alice",
            /*monthly_cost=*/200,
        ))
        .await
        .expect("register forever revision");
    assert_eq!(forever.pending_deletion_timestamp, None);

    let task_count: i64 = sqlx::query("SELECT COUNT(*) AS count FROM reconciliation_tasks")
        .fetch_one(database.repository.pool())
        .await
        .expect("count tasks")
        .get("count");
    assert_eq!(task_count, 1);

    let fetched = database
        .repository
        .get_revision(key("file:///datasets/dataset-a", "feature", 1))
        .await
        .expect("get revision")
        .expect("revision exists");
    assert_eq!(fetched, finite);
    assert!(
        database
            .repository
            .get_revision(key("file:///datasets/dataset-a", "missing", 1))
            .await
            .expect("get missing revision")
            .is_none()
    );

    #[rustfmt::skip]
    let duplicate_request = registration(
        /*root_uri=*/"file:///datasets/dataset-a",
        /*branch=*/"feature",
        /*version=*/1,
        /*creation_timestamp=*/1_000,
        /*retention_seconds=*/Some(60),
        /*creator=*/"alice",
        /*monthly_cost=*/100,
    );
    let duplicate = database
        .repository
        .register_revision(duplicate_request)
        .await
        .expect_err("duplicate physical revision must fail");
    assert_eq!(duplicate.kind, CatalogErrorKind::Conflict);
}

#[tokio::test]
async fn retention_uses_timestamp_cas_and_manages_tasks() {
    let database = TestDatabase::new(2).await;
    #[rustfmt::skip]
    let revision = database
        .repository
        .register_revision(registration(
            /*root_uri=*/"file:///datasets/dataset-a",
            /*branch=*/"feature",
            /*version=*/1,
            /*creation_timestamp=*/1_000,
            /*retention_seconds=*/Some(60),
            /*creator=*/"alice",
            /*monthly_cost=*/100,
        ))
        .await
        .expect("register revision");

    let forever = database
        .repository
        .update_retention(UpdateRetention {
            key: revision.key.clone(),
            retention: None,
            expected_update_timestamp: revision.update_timestamp,
            now: TimestampMillis(2_000),
        })
        .await
        .expect("retain forever");
    assert_eq!(forever.retention, None);
    assert_eq!(forever.pending_deletion_timestamp, None);
    assert_eq!(task_count(&database).await, 0);

    let finite = database
        .repository
        .update_retention(UpdateRetention {
            key: revision.key.clone(),
            retention: Some(RetentionSeconds(10)),
            expected_update_timestamp: forever.update_timestamp,
            now: TimestampMillis(3_000),
        })
        .await
        .expect("restore finite retention");
    assert_eq!(
        finite.pending_deletion_timestamp,
        Some(TimestampMillis(11_000))
    );
    assert_eq!(task_count(&database).await, 1);

    let stale = database
        .repository
        .update_retention(UpdateRetention {
            key: revision.key,
            retention: Some(RetentionSeconds(20)),
            expected_update_timestamp: revision.update_timestamp,
            now: TimestampMillis(4_000),
        })
        .await
        .expect_err("stale timestamp must fail");
    assert_eq!(stale.kind, CatalogErrorKind::Conflict);
}

#[tokio::test]
async fn concurrent_claims_are_exclusive_and_expire_the_dataset() {
    let database = TestDatabase::new(4).await;
    #[rustfmt::skip]
    let revision = database
        .repository
        .register_revision(registration(
            /*root_uri=*/"file:///datasets/dataset-a",
            /*branch=*/"feature",
            /*version=*/1,
            /*creation_timestamp=*/1_000,
            /*retention_seconds=*/Some(1),
            /*creator=*/"alice",
            /*monthly_cost=*/100,
        ))
        .await
        .expect("register revision");

    let claim = ClaimTasks {
        now: TimestampMillis(2_000),
        lease_until: TimestampMillis(12_000),
        limit: 1,
    };
    let (left, right) = tokio::join!(
        database.repository.claim_tasks(claim.clone()),
        database.repository.claim_tasks(claim)
    );
    let claimed = left.expect("left claim").len() + right.expect("right claim").len();
    assert_eq!(claimed, 1);

    let expired = database
        .repository
        .get_revision(revision.key.clone())
        .await
        .expect("get revision")
        .expect("revision exists");
    assert_eq!(expired.state, DatasetState::Expired);

    let update = database
        .repository
        .update_retention(UpdateRetention {
            key: revision.key.clone(),
            retention: None,
            expected_update_timestamp: expired.update_timestamp,
            now: TimestampMillis(3_000),
        })
        .await
        .expect_err("expired revision cannot change retention");
    assert_eq!(update.kind, CatalogErrorKind::FailedPrecondition);

    database
        .repository
        .complete_task(CompleteTask {
            key: revision.key.clone(),
            result_json: r#"{"deleted":true}"#.to_owned(),
            actually_deleted_at: TimestampMillis(4_000),
        })
        .await
        .expect("complete task");

    let deleted = database
        .repository
        .get_revision(revision.key)
        .await
        .expect("get revision")
        .expect("revision exists");
    assert_eq!(deleted.state, DatasetState::Deleted);
    assert_eq!(deleted.actually_deleted_at, Some(TimestampMillis(4_000)));
}

#[tokio::test]
async fn lists_with_filters_sorts_and_fixed_limit() {
    let database = TestDatabase::new(2).await;
    for version in 1..=55 {
        #[rustfmt::skip]
        database
            .repository
            .register_revision(registration(
                /*root_uri=*/"file:///datasets/dataset-a",
                /*branch=*/"main",
                /*version=*/version,
                /*creation_timestamp=*/i64::try_from(version).expect("version") * 1_000,
                /*retention_seconds=*/if version == 1 { None } else { Some(100) },
                /*creator=*/if version % 2 == 0 { "alice" } else { "bob" },
                /*monthly_cost=*/1_000 - version,
            ))
            .await
            .expect("register fixture");
    }

    let recent = database
        .repository
        .list_revisions(query(
            RevisionFilter {
                creator: None,
                creation_timestamp_start: None,
                creation_timestamp_end: None,
                pending_deletion_timestamp_start: None,
                pending_deletion_timestamp_end: None,
            },
            SortField::CreationTimestamp,
            SortDirection::Descending,
        ))
        .await
        .expect("list recent");
    assert_eq!(recent.len(), 50);
    assert_eq!(recent[0].key.version, 55);

    let alice = database
        .repository
        .list_revisions(query(
            RevisionFilter {
                creator: Some("alice".to_owned()),
                creation_timestamp_start: Some(TimestampMillis(10_000)),
                creation_timestamp_end: Some(TimestampMillis(20_000)),
                pending_deletion_timestamp_start: None,
                pending_deletion_timestamp_end: None,
            },
            SortField::EstimatedMonthlyCost,
            SortDirection::Ascending,
        ))
        .await
        .expect("list alice revisions");
    assert!(alice.iter().all(|revision| revision.creator == "alice"));
    assert!(alice.windows(2).all(|window| {
        window[0].cost_estimate.monthly_cost <= window[1].cost_estimate.monthly_cost
    }));

    let finite = database
        .repository
        .list_revisions(query(
            RevisionFilter {
                creator: None,
                creation_timestamp_start: None,
                creation_timestamp_end: None,
                pending_deletion_timestamp_start: Some(TimestampMillis(0)),
                pending_deletion_timestamp_end: None,
            },
            SortField::PendingDeletionTimestamp,
            SortDirection::Ascending,
        ))
        .await
        .expect("list finite revisions");
    assert!(
        finite
            .iter()
            .all(|revision| revision.pending_deletion_timestamp.is_some())
    );
}

fn key(root_uri: &str, branch: &str, version: u64) -> LanceDatasetVersionId {
    LanceDatasetVersionId::new(root_uri, BranchName::new(branch).expect("branch"), version)
        .expect("revision key")
}

fn query(filter: RevisionFilter, sort: SortField, direction: SortDirection) -> RevisionQuery {
    RevisionQuery {
        filter,
        sort,
        direction,
    }
}

async fn task_count(database: &TestDatabase) -> i64 {
    sqlx::query("SELECT COUNT(*) AS count FROM reconciliation_tasks")
        .fetch_one(database.repository.pool())
        .await
        .expect("count tasks")
        .get("count")
}
