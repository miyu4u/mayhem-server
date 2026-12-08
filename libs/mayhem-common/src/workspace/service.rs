use sea_orm::{ColumnTrait, DatabaseConnection, DbErr, EntityTrait, QueryFilter};

use crate::crud::service::CRUDService;
use super::entity;

pub struct WorkspaceService {
    db: DatabaseConnection,
}

impl WorkspaceService {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }

    pub async fn find_one_by_key(&self, key: &str) -> Result<Option<entity::Model>, DbErr> {
        entity::Entity::find()
            .filter(entity::Column::WorkspaceKey.eq(key))
            .one(&self.db)
            .await
    }
}

impl CRUDService<entity::Entity> for WorkspaceService {
    fn db(&self) -> &DatabaseConnection {
        &self.db
    }
}
