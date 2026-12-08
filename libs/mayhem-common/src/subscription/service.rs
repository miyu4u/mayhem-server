use sea_orm::DatabaseConnection;

use crate::crud::service::CRUDService;
use super::entity;

pub struct SubscriptionService {
    db: DatabaseConnection,
}

impl SubscriptionService {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }
}

impl CRUDService<entity::Entity> for SubscriptionService {
    fn db(&self) -> &DatabaseConnection {
        &self.db
    }
}
