use sea_orm::DatabaseConnection;

use crate::crud::service::CRUDService;
use super::entity;

pub struct DeliveryService {
    db: DatabaseConnection,
}

impl DeliveryService {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }
}

impl CRUDService<entity::Entity> for DeliveryService {
    fn db(&self) -> &DatabaseConnection {
        &self.db
    }
}
