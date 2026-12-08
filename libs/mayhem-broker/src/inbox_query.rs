use std::{
    future::Future,
    hash::{DefaultHasher, Hash, Hasher},
};

use crate::{
    Broker, BrokerError, DeliveryId, MessageId, StoreError,
    caller::{CallerContext, Grant, Scope, SessionActor},
};

#[derive(Debug, PartialEq)]
pub struct InboxItem {
    pub delivery_id: DeliveryId,
    pub message_id: MessageId,
    pub payload: serde_json::Value,
}

#[derive(Debug, PartialEq)]
pub struct InboxRows {
    pub items: Vec<InboxItem>,
    pub has_more: bool,
}

#[derive(Debug, PartialEq)]
pub struct InboxPage {
    pub items: Vec<InboxItem>,
    pub has_more: bool,
    pub next_cursor: Option<String>,
    cursor_prefix: String,
}

impl InboxPage {
    /// Create a continuation after an item from this snapshot, including after an ACK.
    pub fn cursor_at(&self, index: usize) -> Option<String> {
        self.items
            .get(index)
            .map(|item| format!("{}{}", self.cursor_prefix, item.delivery_id.as_str()))
    }
}

#[derive(Debug, PartialEq)]
pub struct MessageStatus {
    pub message_id: MessageId,
    pub delivery_id: DeliveryId,
    pub status: String,
    pub stage: String,
    pub receipt_history: serde_json::Value,
    pub last_receipt_at: Option<i64>,
}

pub trait InboxQueryStore: Send + Sync {
    /// Revalidate actor ownership, scope and current incarnation in the read snapshot.
    /// Check anchor ownership and retention in the recipient's inbox stream independently
    /// of include_acked, so acknowledging an anchor does not invalidate a cursor.
    /// Return None if the anchor is missing from that stream. Apply include_acked
    /// before LIMIT and determine has_more from the same filtered rows. The delivery ID
    /// is a public business key.
    fn read_inbox_rows(
        &self,
        actor: SessionActor<'_>,
        include_acked: bool,
        after: Option<&DeliveryId>,
        limit: usize,
    ) -> impl Future<Output = Result<Option<InboxRows>, StoreError>> + Send;

    /// Revalidate actor in the same snapshot and restrict the message to its authorized scope.
    fn read_message_status(
        &self,
        actor: SessionActor<'_>,
        message_id: &MessageId,
    ) -> impl Future<Output = Result<MessageStatus, StoreError>> + Send;
}

impl<S: InboxQueryStore> Broker<S> {
    pub async fn read_inbox(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        include_acked: bool,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<InboxPage, BrokerError> {
        let actor = caller.authorize_query(scope, Grant::ReadInbox)?;
        if !(1..=100).contains(&limit) {
            return Err(BrokerError::InvalidInput);
        }
        let mut hasher = DefaultHasher::new();
        (
            "inbox:v1",
            actor.principal,
            actor.scope,
            &actor.binding.session_id,
            actor.binding.incarnation.get(),
            include_acked,
        )
            .hash(&mut hasher);
        let prefix = format!("inbox:v1:{:016x}:", hasher.finish());
        // The query fingerprint identifies the stream. The store independently
        // validates the public delivery key against the authorized snapshot.
        let after = cursor
            .map(|cursor| {
                cursor
                    .strip_prefix(&prefix)
                    .filter(|key| !key.is_empty())
                    .map(DeliveryId::new)
                    .ok_or(BrokerError::CursorExpired)
            })
            .transpose()?;
        let InboxRows { items, has_more } = self
            .store
            .read_inbox_rows(actor, include_acked, after.as_ref(), limit)
            .await?
            .ok_or(BrokerError::CursorExpired)?;
        let next_cursor = if has_more {
            let last = items.last().ok_or(StoreError::Failure)?;
            Some(format!("{prefix}{}", last.delivery_id.as_str()))
        } else {
            None
        };
        Ok(InboxPage {
            items,
            has_more,
            next_cursor,
            cursor_prefix: prefix,
        })
    }

    pub async fn message_status(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        message_id: &MessageId,
    ) -> Result<MessageStatus, BrokerError> {
        let actor = caller.authorize_query(scope, Grant::ReadMessageStatus)?;
        Ok(self.store.read_message_status(actor, message_id).await?)
    }
}

#[cfg(test)]
#[path = "inbox_query.spec.rs"]
mod spec;
