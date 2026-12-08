use mayhem_common::{crud::service::CRUDService, workspace::{entity, service::WorkspaceService}};
use sea_orm::{ActiveValue::Set, ConnectionTrait, Database, DbErr, Schema};

#[tokio::test]
async fn workspace_crud_uses_requested_id() -> Result<(), DbErr> {
    let db = Database::connect("sqlite::memory:").await?;
    let schema = Schema::new(db.get_database_backend());
    db.execute(&schema.create_table_from_entity(entity::Entity)).await?;
    let service = WorkspaceService::new(db);
    let first = service.create_one(entity::ActiveModel {
        _created_at: Set(1),
        _updated_at: Set(1),
        workspace_key: Set("first".into()),
        ..Default::default()
    }).await?;
    let second = service.create_one(entity::ActiveModel {
        _created_at: Set(1),
        _updated_at: Set(1),
        workspace_key: Set("second".into()),
        ..Default::default()
    }).await?;
    assert_eq!(service.find_many(1, 0).await?.len(), 1);
    assert_eq!(service.find_one_by_key("first").await?, Some(first.clone()));
    let updated = service.update_one_by_id(first.id, entity::ActiveModel {
        id: Set(second.id),
        display_name: Set(Some("updated".into())),
        ..Default::default()
    }).await?;
    assert_eq!(updated.id, first.id);
    assert_eq!(updated.display_name.as_deref(), Some("updated"));
    assert_eq!(service.find_one_by_id(second.id).await?, Some(second));
    assert_eq!(service.delete_one_by_id(first.id).await?.rows_affected, 1);
    assert!(service.find_one_by_id(first.id).await?.is_none());
    assert_eq!(service.delete_one_by_id(first.id).await?.rows_affected, 0);
    Ok(())
}
