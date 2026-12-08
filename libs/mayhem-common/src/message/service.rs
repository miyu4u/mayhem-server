use sea_orm::DatabaseConnection;

use crate::crud::service::CRUDService;
use super::entity;

pub struct MessageService {
    db: DatabaseConnection,
}

impl MessageService {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }
}

impl CRUDService<entity::Entity> for MessageService {
    fn db(&self) -> &DatabaseConnection {
        &self.db
    }
}
