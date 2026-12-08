//! Read operations for persisted domain models.

use async_graphql::MergedObject;

use super::schema::{
    delivery::DeliveryQuery, message::MessageQuery, resource::ResourceQuery, session::SessionQuery,
    subscription::SubscriptionQuery, workspace::WorkspaceQuery,
};

#[cfg(test)]
use super::crud_resolver::{pagination, parse_id};
#[cfg(test)]
use async_graphql::ID;

#[derive(Default, MergedObject)]
pub struct QueryRoot(
    WorkspaceQuery,
    SessionQuery,
    MessageQuery,
    DeliveryQuery,
    SubscriptionQuery,
    ResourceQuery,
);

#[cfg(test)]
#[path = "mod.spec.rs"]
mod spec;
