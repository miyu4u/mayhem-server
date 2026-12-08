//! GraphQL output objects for the persisted domain models.
//!
//! IDs are decimal strings in the GraphQL `ID` scalar. Signed 64-bit values
//! use `StringNumber`, a decimal-string scalar, to avoid precision loss in
//! clients. Timestamps are Unix milliseconds. For nullable JSON columns,
//! the corresponding `*Present` field distinguishes SQL NULL from JSON null.
//! All six domain objects implement the registered `DomainObject` interface
//! for their ID, creation time, update time, and version. These types do not
//! expose persistence digests.

use async_graphql::{EmptySubscription, Schema};
use mayhem_common::{
    delivery::service::DeliveryService, message::service::MessageService,
    resource::service::ResourceService, session::service::SessionService,
    subscription::service::SubscriptionService, workspace::service::WorkspaceService,
};
use sea_orm::DatabaseConnection;

use super::{mutation::MutationRoot, query::QueryRoot};

pub(crate) mod conversion;
pub mod delivery;
pub mod interface;
pub mod message;
pub mod resource;
pub mod session;
pub mod subscription;
pub mod workspace;

pub use delivery::Delivery;
pub use interface::DomainObject;
pub use message::Message;
pub use resource::Resource;
pub use session::Session;
pub use subscription::Subscription;
pub use workspace::Workspace;

/// GraphQL schema backed by an already migrated database.
pub type AppSchema = Schema<QueryRoot, MutationRoot, EmptySubscription>;

pub fn build_schema(db: DatabaseConnection) -> AppSchema {
    Schema::build(QueryRoot::default(), MutationRoot::default(), EmptySubscription)
        .register_output_type::<DomainObject>()
        .data(WorkspaceService::new(db.clone()))
        .data(SessionService::new(db.clone()))
        .data(MessageService::new(db.clone()))
        .data(DeliveryService::new(db.clone()))
        .data(SubscriptionService::new(db.clone()))
        .data(ResourceService::new(db))
        .finish()
}

#[cfg(test)]
#[path = "mod.spec.rs"]
mod spec;