//! Mutations for persisted domain objects.

use async_graphql::MergedObject;

use super::schema::{
    delivery::DeliveryMutation, message::MessageMutation, resource::ResourceMutation,
    session::SessionMutation, subscription::SubscriptionMutation, workspace::WorkspaceMutation,
};

#[derive(Default, MergedObject)]
pub struct MutationRoot(
    WorkspaceMutation,
    SessionMutation,
    MessageMutation,
    DeliveryMutation,
    SubscriptionMutation,
    ResourceMutation,
);
