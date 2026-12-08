use sea_orm::DatabaseConnection;

use crate::crud::service::CRUDService;
use super::entity;

pub struct ResourceService {
    db: DatabaseConnection,
}

impl ResourceService {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }
}

impl CRUDService<entity::Entity> for ResourceService {
    fn db(&self) -> &DatabaseConnection {
        &self.db
    }
}
