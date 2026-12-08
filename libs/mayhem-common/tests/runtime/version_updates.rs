use mayhem_common::{
    crud::service::CRUDService, delivery, message, resource, session, subscription, workspace,
};
use sea_orm::{
    ActiveValue::Set, ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DbErr, EntityTrait,
    Schema,
};

async fn database() -> Result<DatabaseConnection, DbErr> {
    let mut options = ConnectOptions::new("sqlite::memory:");
    options.max_connections(1);
    database_with_options(options).await
}

async fn database_with_options(options: ConnectOptions) -> Result<DatabaseConnection, DbErr> {
    let db = Database::connect(options).await?;
    db.execute_unprepared("PRAGMA foreign_keys = ON").await?;
    let schema = Schema::new(db.get_database_backend());
    for table in [
        schema.create_table_from_entity(workspace::entity::Entity),
        schema.create_table_from_entity(session::entity::Entity),
        schema.create_table_from_entity(message::entity::Entity),
        schema.create_table_from_entity(delivery::entity::Entity),
        schema.create_table_from_entity(subscription::entity::Entity),
        schema.create_table_from_entity(resource::entity::Entity),
    ] {
        db.execute(&table).await?;
    }
    for sql in [
        "INSERT INTO workspace (id, _created_at, _updated_at, workspace_key) VALUES (1, 1, 1, 'first'), (2, 1, 1, 'second')",
        "INSERT INTO sessions (id, _created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at) VALUES (1, 1, 1, 's', 'p', 1, 'p', 'PI', '[]', 1, 'ONLINE', 1, 2)",
        "INSERT INTO messages (id, _created_at, _updated_at, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, message_kind, operation, payload_type, payload, accepted_at, expires_at) VALUES (1, 1, 1, 'm', 1, 'p', 1, 1, 'TOPIC', 'STANDARD', 'op', 'json', '{}', 1, 2)",
        "INSERT INTO deliveries (id, _created_at, _updated_at, delivery_key, ref_message_id, ref_recipient_session_id, recipient_incarnation, stream, expires_at, receipt_history) VALUES (1, 1, 1, 'd', 1, 1, 1, 'inbox', 2, '[]')",
        "INSERT INTO subscriptions (id, _created_at, _updated_at, subscription_key, ref_workspace_id, ref_session_id, profile, topic, incarnation, mode, subscribed_at) VALUES (1, 1, 1, 'sub', 1, 1, 'p', 't', 1, 'DURABLE', 1)",
        "INSERT INTO resources (id, _created_at, _updated_at, ref_workspace_id, profile, resource_key) VALUES (1, 1, 1, 1, 'p', 'key')",
    ] {
        db.execute_unprepared(sql).await?;
    }
    Ok(db)
}

#[tokio::test]
async fn crud_updates_increment_and_return_versions_for_all_entities() -> Result<(), DbErr> {
    let db = database().await?;

    macro_rules! check_service {
        ($service:expr, $module:ident) => {{
            let service = $service;
            let updated = service.update_one_by_id(1, $module::entity::ActiveModel {
                id: Set(999),
                _updated_at: Set(2),
                _version: Set(100),
                ..Default::default()
            }).await?;
            assert_eq!((updated.id, updated._updated_at, updated._version), (1, 2, 2));
            let updated = service.update_one_by_id(1, $module::entity::ActiveModel {
                _version: Set(1),
                ..Default::default()
            }).await?;
            assert_eq!(updated._version, 3);
            assert_eq!(service.find_one_by_id(1).await?.unwrap()._version, 3);
            assert!(matches!(
                service.update_one_by_id(999, $module::entity::ActiveModel::default()).await,
                Err(DbErr::RecordNotUpdated)
            ));
        }};
    }

    check_service!(workspace::service::WorkspaceService::new(db.clone()), workspace);
    check_service!(session::service::SessionService::new(db.clone()), session);
    check_service!(message::service::MessageService::new(db.clone()), message);
    check_service!(delivery::service::DeliveryService::new(db.clone()), delivery);
    check_service!(subscription::service::SubscriptionService::new(db.clone()), subscription);
    check_service!(resource::service::ResourceService::new(db), resource);
    Ok(())
}

#[tokio::test]
async fn failed_updates_do_not_increment_and_direct_updates_are_not_versioned() -> Result<(), DbErr> {
    let db = database().await?;
    let service = workspace::service::WorkspaceService::new(db.clone());
    let result = service.update_one_by_id(1, workspace::entity::ActiveModel {
        workspace_key: Set("second".into()),
        ..Default::default()
    }).await;
    assert!(result.is_err());
    assert_eq!(service.find_one_by_id(1).await?.unwrap()._version, 1);

    workspace::entity::Entity::update_many()
        .set(workspace::entity::ActiveModel {
            _updated_at: Set(5),
            ..Default::default()
        })
        .exec(&db)
        .await?;
    assert_eq!(service.find_one_by_id(1).await?.unwrap()._version, 1);
    assert_eq!(service.find_one_by_id(2).await?.unwrap()._version, 1);
    Ok(())
}

#[tokio::test]
async fn concurrent_crud_updates_return_their_own_versions() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::temp_dir().join(format!(
        "mayhem-version-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_nanos()
    ));
    let mut options = ConnectOptions::new(format!("sqlite://{}?mode=rwc", path.display()));
    options.min_connections(2).max_connections(2);
    let db = database_with_options(options).await?;
    let service = workspace::service::WorkspaceService::new(db.clone());
    let (first, second) = tokio::join!(
        service.update_one_by_id(1, workspace::entity::ActiveModel {
            _updated_at: Set(10),
            ..Default::default()
        }),
        service.update_one_by_id(1, workspace::entity::ActiveModel {
            _updated_at: Set(20),
            ..Default::default()
        }),
    );
    let first = first?;
    let second = second?;
    assert_eq!(first._updated_at, 10);
    assert_eq!(second._updated_at, 20);
    let mut versions = [first._version, second._version];
    versions.sort();
    assert_eq!(versions, [2, 3]);
    assert_eq!(service.find_one_by_id(1).await?.unwrap()._version, 3);
    drop(service);
    db.close().await?;
    std::fs::remove_file(path)?;
    Ok(())
}
