use super::fixture::{Fixture, caller};
use mayhem_broker::{Broker, caller::Grant};
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::sqlx::{self, PgConnection};

async fn reserve(connection: &mut PgConnection) -> (i32, i64) {
    sqlx::query_as("SELECT pg_backend_pid(), nextval(pg_get_serial_sequence('deliveries', 'id'))")
        .fetch_one(connection)
        .await
        .unwrap()
}

async fn insert(connection: &mut PgConnection, id: i64, key: &str) {
    let result = sqlx::query(
        "WITH msg AS (
             INSERT INTO messages (_created_at, _updated_at, message_key, ref_workspace_id,
                 profile, ref_sender_session_id, sender_incarnation, delivery_type,
                 ref_target_session_id, message_kind, operation, payload_type, payload,
                 accepted_at, expires_at)
             SELECT 1, 1, 'msg_' || $2, s.ref_workspace_id, s.profile, s.id, s.incarnation,
                    'DIRECT', r.id, 'STANDARD', 'messages.send', 'text', to_jsonb($2::text),
                    1, 9223372036854775807
             FROM sessions s CROSS JOIN sessions r
             WHERE s.session_key = 'alice' AND r.session_key = 'bob'
             RETURNING id, ref_target_session_id
         )
         INSERT INTO deliveries (id, _created_at, _updated_at, delivery_key, ref_message_id,
             ref_recipient_session_id, recipient_incarnation, stream, expires_at, receipt_history)
         SELECT $1, 1, 1, 'dly_' || $2, id, ref_target_session_id, 1,
                'inbox', 9223372036854775807, '[]' FROM msg",
    )
    .bind(id)
    .bind(key)
    .execute(connection)
    .await
    .unwrap();
    assert_eq!(result.rows_affected(), 1);
}

#[tokio::test]
#[ignore = "requires the parent harness's disposable PostgreSQL server"]
async fn postgres_reversed_commits() {
    let fixture = Fixture::postgres().await;
    let store = fixture.migrate_and_seed().await;
    let pool = store.database().get_postgres_connection_pool();
    let reader = Broker::new(fixture.connect().await);
    let bob = caller("bob", Grant::ReadInbox);

    let mut late = pool.begin().await.unwrap();
    let mut early = pool.begin().await.unwrap();
    let (late_pid, low) = reserve(&mut late).await;
    let (early_pid, high) = reserve(&mut early).await;
    assert_ne!(late_pid, early_pid);
    assert!(low < high);
    insert(&mut early, high, "early").await;
    let (_, lookahead) = reserve(&mut early).await;
    insert(&mut early, lookahead, "lookahead").await;
    early.commit().await.unwrap();

    insert(&mut late, low, "late").await;
    let first = reader
        .read_inbox(&bob, &bob.scope, false, None, 1)
        .await
        .unwrap();
    let [anchor] = first.items.as_slice() else {
        panic!("expected early anchor")
    };
    assert_eq!(anchor.delivery_id.as_str(), "dly_early");
    assert!(first.has_more);
    let cursor = first.next_cursor.as_deref().expect("retained lookahead");
    let visible = reader
        .read_inbox(&bob, &bob.scope, false, Some(cursor), 2)
        .await
        .unwrap();
    let [item] = visible.items.as_slice() else {
        panic!("late transaction must be invisible")
    };
    assert_eq!(item.delivery_id.as_str(), "dly_lookahead");
    assert!(!visible.has_more);

    late.commit().await.unwrap();
    let tail = reader
        .read_inbox(&bob, &bob.scope, false, Some(cursor), 2)
        .await
        .unwrap();
    let [first, second] = tail.items.as_slice() else {
        panic!("cursor skipped a committed delivery")
    };
    assert_eq!(
        (first.delivery_id.as_str(), second.delivery_id.as_str()),
        ("dly_lookahead", "dly_late")
    );
    assert!(!tail.has_more);
    assert!(tail.next_cursor.is_none());
}

#[tokio::test]
#[ignore = "requires the parent harness's disposable PostgreSQL server"]
async fn postgres_populated_migration_roundtrip() {
    let fixture = Fixture::postgres().await;
    let store = fixture.migrate_and_seed().await;
    let db = store.database();
    let pool = db.get_postgres_connection_pool();
    let mut txn = pool.begin().await.unwrap();
    let (_, low) = reserve(&mut txn).await;
    let (_, high) = reserve(&mut txn).await;
    assert!(low < high);
    // Publish in reverse ID order so retaining old positions cannot pass the backfill check.
    insert(&mut txn, high, "high").await;
    insert(&mut txn, low, "low").await;
    txn.commit().await.unwrap();

    // Compare all business columns (including FK targets and JSON payloads) across the upgrade.
    let business_rows = "SELECT (to_jsonb(d) - 'publication_position')::text, to_jsonb(m)::text
                         FROM deliveries d JOIN messages m ON m.id = d.ref_message_id ORDER BY d.id";
    let before: Vec<(String, String)> =
        sqlx::query_as(business_rows).fetch_all(pool).await.unwrap();
    assert_eq!(before.len(), 2);
    let steps = Migrator::migrations().iter().rev()
        .position(|migration| migration.name() == "m20261201_000010_pg_delivery_publication")
        .expect("publication migration") + 1;
    Migrator::down(db, Some(steps as u32)).await.unwrap();
    let column_absent: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT FROM information_schema.columns WHERE table_schema = current_schema()
         AND table_name = 'deliveries' AND column_name = 'publication_position')",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(column_absent);
    Migrator::up(db, Some(1)).await.unwrap();
    let after: Vec<(String, String)> = sqlx::query_as(business_rows).fetch_all(pool).await.unwrap();
    assert_eq!(before, after);
    let positions: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT id, publication_position FROM deliveries ORDER BY publication_position",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    let [first, second] = positions.as_slice() else {
        panic!("expected two backfilled positions")
    };
    assert_eq!((first.0, second.0), (low, high));
    assert!(first.1 < second.1);

    let mut txn = pool.begin().await.unwrap();
    let (_, next) = reserve(&mut txn).await;
    insert(&mut txn, next, "new").await;
    txn.commit().await.unwrap();
    let position: i64 =
        sqlx::query_scalar("SELECT publication_position FROM deliveries WHERE id = $1")
            .bind(next)
            .fetch_one(pool)
            .await
            .unwrap();
    assert!(position > second.1);

    // All objects in the unique schema belong to this test; never reset the database itself.
    Migrator::down(db, None).await.unwrap();
    assert!(
        Migrator::get_applied_migrations(db)
            .await
            .unwrap()
            .is_empty()
    );
    fixture.migrate_and_seed().await;
}
