use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm_migration::sea_orm::{
    ConnectionTrait, Database, DatabaseConnection, DbErr, QueryResult, Statement,
};

const NAMES: [&str; 12] = [
    "m20261121_000001_initial_schema",
    "m20261201_000002_session_introductions",
    "m20261201_000003_rpc_intake_source",
    "m20261201_000004_announce_stream",
    "m20261201_000005_topic_streams",
    "m20261201_000006_lease_clock",
    "m20261201_000007_resource_value_text",
    "m20261201_000008_inbox_retention",
    "m20261201_000009_rpc_cancel_intent",
    "m20261201_000010_pg_delivery_publication",
    "m20261202_000011_session_machine_name",
    "m20261202_000012_session_cwd",
];

async fn rows(db: &DatabaseConnection, sql: &str) -> Result<Vec<QueryResult>, DbErr> {
    db.query_all_raw(Statement::from_string(
        db.get_database_backend(),
        sql.to_owned(),
    ))
    .await
}

async fn scalar(db: &DatabaseConnection, sql: &str) -> Result<i64, DbErr> {
    rows(db, sql).await?[0].try_get("", "n")
}

async fn history(db: &DatabaseConnection) -> Result<Vec<String>, DbErr> {
    rows(db, "SELECT version FROM seaql_migrations ORDER BY version")
        .await?
        .iter()
        .map(|r| r.try_get("", "version"))
        .collect()
}

async fn setup() -> Result<DatabaseConnection, DbErr> {
    let db = Database::connect("sqlite::memory:").await?;
    db.execute_unprepared("PRAGMA foreign_keys = ON").await?;
    Ok(db)
}

async fn seed(db: &DatabaseConnection) -> Result<(), DbErr> {
    for sql in [
        "INSERT INTO workspace (id, _created_at, _updated_at, workspace_key) VALUES (11, 1, 1, 'w')",
        "INSERT INTO sessions (id, _created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at, resume_secret_digest) VALUES (12, 1, 1, 's', 'p', 11, 'p', 'PI', '[]', 1, 'ONLINE', 1, 999, X'010203')",
        "INSERT INTO subscriptions (id, _created_at, _updated_at, subscription_key, ref_workspace_id, ref_session_id, profile, topic, incarnation, mode, subscribed_at) VALUES (13, 1, 1, 'sub', 11, 12, 'p', 't', 1, 'DURABLE', 1)",
        "INSERT INTO messages (id, _created_at, _updated_at, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, ref_target_session_id, message_kind, operation, payload_type, payload, accepted_at, expires_at, rpc_status, rpc_intake_source, semantic_digest, claim_proof_digest, result) VALUES (21, 1, 123, 'cancel', 11, 'p', 12, 1, 'DIRECT', 12, 'RPC_REQUEST', 'rpc.request', 'json', '{\"arg\":1}', 1, 999, 'CANCEL_REQUESTED', 'mayhem.ask', X'ABCD', X'1234', '{\"ok\":true}'), (22, 1, 124, 'running', 11, 'p', 12, 1, 'DIRECT', 12, 'RPC_REQUEST', 'rpc.request', 'json', '{\"arg\":2}', 1, 999, 'RUNNING', 'rpc.request', NULL, NULL, NULL), (23, 1, 125, 'ordinary', 11, 'p', 12, 1, 'DIRECT', 12, 'STANDARD', 'messages.send', 'json', '{}', 1, 999, 'CANCEL_REQUESTED', NULL, NULL, NULL, NULL)",
        "INSERT INTO deliveries (id, _created_at, _updated_at, delivery_key, ref_message_id, ref_recipient_session_id, recipient_incarnation, stream, expires_at, receipt_history) VALUES (31, 1, 1, 'd', 21, 12, 1, 'inbox', 999, '[{\"evidence\":1}]')",
        "INSERT INTO resources (id, _created_at, _updated_at, ref_workspace_id, profile, resource_key, ref_owner_session_id, owner_principal, owner_incarnation, fencing_token, last_applied_fencing_token, value) VALUES (41, 1, 1, 11, 'p', 'sql-null', 12, 'p', 1, 8, 7, NULL), (42, 1, 1, 11, 'p', 'json-null', 12, 'p', 1, 8, 7, 'null'), (43, 1, 1, 11, 'p', 'object', 12, 'p', 1, 8, 7, '{\"a\":1}'), (44, 1, 1, 11, 'p', 'real', 12, 'p', 1, 8, 7, 1.5), (45, 1, 1, 11, 'p', 'integer', 12, 'p', 1, 8, 7, 42)",
    ] {
        db.execute_unprepared(sql).await?;
    }
    Ok(())
}

async fn preserved(db: &DatabaseConnection) -> Result<(), DbErr> {
    assert_eq!(
        scalar(
            db,
            "SELECT count(*) n FROM sessions WHERE id=12 AND hex(resume_secret_digest)='010203'"
        )
        .await?,
        1
    );
    assert_eq!(scalar(db, "SELECT count(*) n FROM messages WHERE id=21 AND payload='{\"arg\":1}' AND rpc_intake_source='mayhem.ask' AND hex(semantic_digest)='ABCD' AND hex(claim_proof_digest)='1234' AND result='{\"ok\":true}'").await?, 1);
    assert_eq!(
        scalar(
            db,
            "SELECT count(*) n FROM deliveries WHERE id=31 AND receipt_history='[{\"evidence\":1}]'"
        )
        .await?,
        1
    );
    assert_eq!(scalar(db, "SELECT count(*) n FROM resources WHERE id BETWEEN 41 AND 45 AND ref_owner_session_id=12 AND fencing_token=8 AND last_applied_fencing_token=7").await?, 5);
    assert_eq!(scalar(db, "SELECT count(*) n FROM resources WHERE (id=41 AND value IS NULL) OR (id=42 AND value='null') OR (id=43 AND value='{\"a\":1}') OR (id=44 AND value=1.5) OR (id=45 AND value=42)").await?, 5);
    Ok(())
}

#[tokio::test]
async fn ordered_empty_migrations_are_idempotent() -> Result<(), DbErr> {
    let db = setup().await?;
    let names: Vec<_> = Migrator::migrations()
        .iter()
        .map(|m| m.name().to_owned())
        .collect();
    assert_eq!(names, NAMES);
    Migrator::up(&db, None).await?;
    assert_eq!(history(&db).await?, NAMES);
    Migrator::up(&db, None).await?;
    assert_eq!(history(&db).await?, NAMES);
    Ok(())
}

async fn exercise_stream_floors(db: &DatabaseConnection) -> Result<(), DbErr> {
    for sql in [
        "UPDATE sessions SET last_heartbeat_at=2 WHERE id=12",
        "DELETE FROM announce_events WHERE sequence=1",
        "UPDATE sessions SET last_heartbeat_at=3 WHERE id=12",
        "INSERT INTO messages (id,_created_at,_updated_at,message_key,ref_workspace_id,profile,ref_sender_session_id,sender_incarnation,delivery_type,topic,message_kind,operation,payload_type,payload,accepted_at,expires_at)
            VALUES (24,1,1,'topic-1',11,'p',12,1,'TOPIC','t','STANDARD','topics.publish','json','{}',1,999),
                   (25,1,1,'topic-2',11,'p',12,1,'TOPIC','t','STANDARD','topics.publish','json','{}',1,999)",
        "INSERT INTO deliveries (id,_created_at,_updated_at,delivery_key,ref_message_id,ref_recipient_session_id,recipient_incarnation,stream,expires_at,receipt_history)
            VALUES (32,1,1,'topic-1',24,12,1,'subscription/sub',999,'[]'),
                   (33,1,1,'topic-2',25,12,1,'subscription/sub',999,'[]')",
    ] {
        db.execute_unprepared(sql).await?;
    }
    assert_eq!(
        scalar(
            db,
            "SELECT sequence n FROM announce_floors WHERE workspace_key='w' AND profile='p'"
        )
        .await?,
        1
    );
    assert_eq!(
        scalar(
            db,
            "SELECT count(*) n FROM topic_stream_deliveries WHERE subscription_id=13"
        )
        .await?,
        2
    );
    db.execute_unprepared("DELETE FROM deliveries WHERE id=33")
        .await?;
    assert_eq!(
        scalar(
            db,
            "SELECT retention_floor n FROM topic_stream_state WHERE ref_subscription_id=13"
        )
        .await?,
        0
    );
    db.execute_unprepared("DELETE FROM deliveries WHERE id=32")
        .await?;
    assert_eq!(
        scalar(
            db,
            "SELECT retention_floor n FROM topic_stream_state WHERE ref_subscription_id=13"
        )
        .await?,
        32
    );
    assert_eq!(
        scalar(db, "SELECT count(*) n FROM inbox_retention_floors").await?,
        0
    );
    Ok(())
}

#[tokio::test]
async fn populated_upgrade_and_named_single_step_downgrades() -> Result<(), DbErr> {
    let db = setup().await?;
    Migrator::up(&db, Some(3)).await?;
    seed(&db).await?;
    assert_eq!(scalar(&db, "SELECT count(*) n FROM resources WHERE (id=44 AND typeof(value)='real') OR (id=45 AND typeof(value)='integer')").await?, 2);
    Migrator::up(&db, None).await?;
    assert_eq!(history(&db).await?, NAMES);
    preserved(&db).await?;
    assert_eq!(
        scalar(
            &db,
            "SELECT count(*) n FROM resources WHERE id BETWEEN 42 AND 45 AND typeof(value)='text'"
        )
        .await?,
        4
    );
    assert_eq!(scalar(&db, "SELECT count(*) n FROM messages WHERE (id=21 AND rpc_cancel_requested_at=123) OR (id IN (22,23) AND rpc_cancel_requested_at IS NULL)").await?, 3);
    assert_eq!(
        scalar(
            &db,
            "SELECT count(*) n FROM lease_clock WHERE id=1 AND now_ms=0"
        )
        .await?,
        1
    );
    assert_eq!(scalar(&db, "SELECT count(*) n FROM topic_stream_state WHERE ref_subscription_id=13 AND length(signing_key)=32 AND retention_floor=0").await?, 1);
    exercise_stream_floors(&db).await?;
    db.execute_unprepared("INSERT INTO subscriptions (id, _created_at, _updated_at, subscription_key, ref_workspace_id, ref_session_id, profile, topic, incarnation, mode, subscribed_at) VALUES (14, 1, 1, 'new', 11, 12, 'p', 't', 1, 'DURABLE', 1)").await?;
    assert_eq!(scalar(&db, "SELECT count(*) n FROM topic_stream_state WHERE ref_subscription_id=14 AND length(signing_key)=32 AND retention_floor=0").await?, 1);
    db.execute_unprepared("UPDATE topic_stream_state SET retention_floor=9223372036854775807 WHERE ref_subscription_id=13").await?;
    for sql in [
        "UPDATE topic_stream_state SET retention_floor=-1 WHERE ref_subscription_id=13",
        "UPDATE topic_stream_state SET signing_key=X'01' WHERE ref_subscription_id=13",
        "INSERT INTO topic_stream_state(ref_subscription_id) VALUES (999)",
        "UPDATE lease_clock SET now_ms=-1 WHERE id=1",
        "INSERT INTO lease_clock(id, now_ms) VALUES (2, 0)",
        "UPDATE resources SET fencing_token=-1 WHERE id=41",
        "UPDATE resources SET last_applied_fencing_token=-1 WHERE id=41",
        "INSERT INTO inbox_retention_floors VALUES (12, 0)",
        "INSERT INTO inbox_retention_floors VALUES (999, 1)",
    ] {
        assert!(db.execute_unprepared(sql).await.is_err(), "accepted {sql}");
    }
    db.execute_unprepared("INSERT INTO inbox_retention_floors VALUES (12, 31)")
        .await?;
    for remaining in (3..NAMES.len()).rev() {
        assert_eq!(history(&db).await?.last().unwrap(), NAMES[remaining]);
        Migrator::down(&db, Some(1)).await?;
        assert_eq!(history(&db).await?, NAMES[..remaining]);
        preserved(&db).await?;
    }
    assert_eq!(scalar(&db, "SELECT count(*) n FROM resources WHERE (id=44 AND typeof(value)='real') OR (id=45 AND typeof(value)='integer')").await?, 2);
    Ok(())
}

#[tokio::test]
async fn malformed_legacy_json_rolls_back_007_without_history_or_schema_drift() -> Result<(), DbErr>
{
    let db = setup().await?;
    Migrator::up(&db, Some(3)).await?;
    seed(&db).await?;
    db.execute_unprepared("UPDATE resources SET value='{bad json' WHERE id=43")
        .await?;
    Migrator::up(&db, Some(3)).await?;
    let before_history = history(&db).await?;
    let schema = |r: QueryResult| -> Result<(String, String), DbErr> {
        Ok((r.try_get("", "name")?, r.try_get("", "sql")?))
    };
    let before: Vec<_> = rows(
        &db,
        "SELECT name, sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY name",
    )
    .await?
    .into_iter()
    .map(schema)
    .collect::<Result<_, _>>()?;
    assert!(Migrator::up(&db, Some(1)).await.is_err());
    assert_eq!(history(&db).await?, before_history);
    let after: Vec<_> = rows(
        &db,
        "SELECT name, sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY name",
    )
    .await?
    .into_iter()
    .map(schema)
    .collect::<Result<_, _>>()?;
    assert_eq!(after, before);
    assert_eq!(
        scalar(
            &db,
            "SELECT count(*) n FROM resources WHERE id=43 AND value='{bad json'"
        )
        .await?,
        1
    );
    db.execute_unprepared("UPDATE resources SET value='{\"a\":1}' WHERE id=43")
        .await?;
    Migrator::up(&db, Some(1)).await?;
    preserved(&db).await?;
    Ok(())
}
