mod common;

use common::{TestDatabase, get_registration_request};
use dataset_manager_catalog::{
    CatalogErrorKind, ClaimTasks, CompleteTask, MetadataRepository, RevisionFilter, RevisionQuery,
    UpdateRetention,
};
use dataset_manager_domain::{
    DatasetState, MicroUsd, RetentionSeconds, SortDirection, SortField, TimestampMillis,
};
use sqlx::Row;

const ROOT_URI: &str = "file:///datasets/dataset-a";

#[tokio::test]
async fn registration_and_retention_contract() {
    let database = TestDatabase::new(2).await;

    let finite = database
        .repository
        .register_revision(get_registration_request(
            /*root_uri=*/ ROOT_URI, /*branch=*/ "feature", /*version=*/ 1,
        ))
        .await
        .expect("register finite revision");
    assert_eq!(
        finite.pending_deletion_timestamp,
        Some(TimestampMillis(61_000))
    );

    let mut forever_request = get_registration_request(
        /*root_uri=*/ ROOT_URI, /*branch=*/ "main", /*version=*/ 2,
    );
    forever_request.retention = None;
    let forever = database
        .repository
        .register_revision(forever_request)
        .await
        .expect("register forever revision");
    assert_eq!(forever.pending_deletion_timestamp, None);
    assert_eq!(task_count(&database).await, 1);

    let fetched = database
        .repository
        .get_revision(finite.key.clone())
        .await
        .expect("get revision");
    assert_eq!(fetched, Some(finite.clone()));

    let duplicate = database
        .repository
        .register_revision(get_registration_request(
            /*root_uri=*/ ROOT_URI, /*branch=*/ "feature", /*version=*/ 1,
        ))
        .await
        .expect_err("duplicate registration must fail");
    assert_eq!(duplicate.kind, CatalogErrorKind::Conflict);

    let retained_forever = database
        .repository
        .update_retention(UpdateRetention {
            key: finite.key.clone(),
            retention: None,
            expected_update_timestamp: finite.update_timestamp,
            now: TimestampMillis(2_000),
        })
        .await
        .expect("retain forever");
    assert_eq!(retained_forever.pending_deletion_timestamp, None);
    assert_eq!(task_count(&database).await, 0);

    let finite_again = database
        .repository
        .update_retention(UpdateRetention {
            key: finite.key.clone(),
            retention: Some(RetentionSeconds(10)),
            expected_update_timestamp: retained_forever.update_timestamp,
            now: TimestampMillis(3_000),
        })
        .await
        .expect("restore finite retention");
    assert_eq!(
        finite_again.pending_deletion_timestamp,
        Some(TimestampMillis(11_000))
    );
    assert_eq!(task_count(&database).await, 1);

    let elapsed = database
        .repository
        .update_retention(UpdateRetention {
            key: finite.key.clone(),
            retention: Some(RetentionSeconds(1)),
            expected_update_timestamp: finite_again.update_timestamp,
            now: TimestampMillis(4_000),
        })
        .await
        .expect_err("elapsed retention must fail");
    assert_eq!(elapsed.kind, CatalogErrorKind::InvalidInput);
    assert_eq!(elapsed.message, "retention period has already elapsed");

    let overflow = database
        .repository
        .update_retention(UpdateRetention {
            key: finite.key.clone(),
            retention: Some(RetentionSeconds(i64::MAX as u64)),
            expected_update_timestamp: finite_again.update_timestamp,
            now: TimestampMillis(4_000),
        })
        .await
        .expect_err("overflowing retention must fail");
    assert_eq!(overflow.kind, CatalogErrorKind::InvalidInput);

    let stale = database
        .repository
        .update_retention(UpdateRetention {
            key: finite.key,
            retention: Some(RetentionSeconds(20)),
            expected_update_timestamp: finite.update_timestamp,
            now: TimestampMillis(4_000),
        })
        .await
        .expect_err("stale timestamp must fail");
    assert_eq!(stale.kind, CatalogErrorKind::Conflict);
}

#[tokio::test]
async fn claims_are_exclusive_and_complete_atomically() {
    let database = TestDatabase::new(4).await;
    let mut request = get_registration_request(
        /*root_uri=*/ ROOT_URI, /*branch=*/ "feature", /*version=*/ 1,
    );
    request.retention = Some(RetentionSeconds(1));
    let revision = database
        .repository
        .register_revision(request)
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
    assert_eq!(
        left.expect("left claim").len() + right.expect("right claim").len(),
        1
    );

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

    let still_leased = database
        .repository
        .claim_tasks(ClaimTasks {
            now: TimestampMillis(12_000),
            lease_until: TimestampMillis(22_000),
            limit: 1,
        })
        .await
        .expect("claim at lease deadline");
    assert!(still_leased.is_empty());

    let recovered = database
        .repository
        .claim_tasks(ClaimTasks {
            now: TimestampMillis(12_001),
            lease_until: TimestampMillis(22_001),
            limit: 1,
        })
        .await
        .expect("recover expired lease");
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].key, revision.key);

    database
        .repository
        .complete_task(CompleteTask {
            key: revision.key.clone(),
            result_json: r#"{"deleted":true}"#.to_owned(),
            actually_deleted_at: TimestampMillis(13_000),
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
    assert_eq!(deleted.actually_deleted_at, Some(TimestampMillis(13_000)));
}

#[tokio::test]
async fn list_contract() {
    let database = TestDatabase::new(2).await;
    for version in 1..=55 {
        let mut request = get_registration_request(
            /*root_uri=*/ ROOT_URI, /*branch=*/ "main", /*version=*/ version,
        );
        request.retention = (version != 1).then_some(RetentionSeconds(100));
        request.creator = if version % 2 == 0 { "alice" } else { "bob" }.to_owned();
        request.cost_estimate.monthly_cost = MicroUsd(1_000 - version);
        database
            .repository
            .register_revision(request)
            .await
            .expect("register fixture");
    }

    let recent = database
        .repository
        .list_revisions(query(
            RevisionFilter::default(),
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
                ..RevisionFilter::default()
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

    let pending = database
        .repository
        .list_revisions(query(
            RevisionFilter {
                pending_deletion_timestamp_start: Some(TimestampMillis(0)),
                ..RevisionFilter::default()
            },
            SortField::PendingDeletionTimestamp,
            SortDirection::Ascending,
        ))
        .await
        .expect("list pending deletion revisions");
    assert!(
        pending
            .iter()
            .all(|revision| revision.pending_deletion_timestamp.is_some())
    );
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
