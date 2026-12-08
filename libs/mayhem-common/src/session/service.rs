use sea_orm::DatabaseConnection;

use crate::crud::service::CRUDService;
use super::entity;

pub struct SessionService {
    db: DatabaseConnection,
}

impl SessionService {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }
}

impl CRUDService<entity::Entity> for SessionService {
    fn db(&self) -> &DatabaseConnection {
        &self.db
    }
}
