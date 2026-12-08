use std::{future::Future, io};

use hmac::{Hmac, KeyInit, Mac};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    Broker, BrokerError, DeliveryId, MessageId, ReceiptAccepted, ReceiptReport, StoreError,
    caller::{CallerContext, Grant, Scope, SessionActor},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TopicGrant {
    Subscribe(String),
    Publish(String),
    ReadOwn,
    AckOwn,
    UnsubscribeOwn,
}

pub fn normalize_topic(topic: &str) -> Result<String, BrokerError> {
    if topic.len() > 255
        || topic.split('/').any(|part| {
            matches!(part, "" | "." | "..")
                || !part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        })
    {
        return Err(BrokerError::InvalidInput);
    }
    Ok(topic.to_ascii_lowercase())
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SubscriptionMode {
    #[default]
    Durable,
    Ephemeral,
}

#[derive(Debug, Eq, PartialEq)]
pub struct TopicSubscription {
    pub subscription_id: String,
    pub topic: String,
    pub mode: SubscriptionMode,
    pub active: bool,
    pub cursor: i64,
}

#[derive(Clone, Copy, Debug)]
pub struct TopicPublish<'a> {
    pub topic: &'a str,
    pub payload_type: &'a str,
    pub payload: &'a Value,
    pub ttl_ms: Option<i64>,
    pub idempotency_key: Option<&'a str>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct TopicPublished {
    pub message_id: MessageId,
    pub delivery_ids: Vec<DeliveryId>,
}

#[derive(Debug, PartialEq)]
pub struct TopicItem {
    pub delivery_id: DeliveryId,
    pub message_id: MessageId,
    pub sequence: i64,
    pub payload_type: String,
    pub payload: Value,
}

#[derive(Debug, PartialEq)]
pub struct TopicPage {
    pub items: Vec<TopicItem>,
    pub has_more: bool,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct TopicAck {
    pub receipt: ReceiptAccepted,
    pub cursor: i64,
}

pub struct TopicWrite<'a> {
    pub topic: &'a str,
    pub payload_type: &'a str,
    pub payload_json: String,
    pub ttl_ms: i64,
    pub idempotency_key: Option<&'a str>,
    pub digest: Option<[u8; 32]>,
}

#[derive(Clone, Copy)]
pub struct TopicRead<'a> {
    pub subscription_id: &'a str,
    pub include_acked: bool,
    pub cursor: Option<&'a str>,
    pub limit: usize,
}

impl TopicRead<'_> {
    fn authenticator(
        self,
        key: &[u8],
        actor: SessionActor<'_>,
        sequence: i64,
        expired_tail: i64,
    ) -> Hmac<Sha256> {
        let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
        mac.update(b"mayhem:topics.read:v1\0");
        for part in [
            actor.scope.workspace.as_str(),
            actor.scope.profile.as_str(),
            actor.principal.as_str(),
            actor.binding.session_id.as_str(),
            self.subscription_id,
        ] {
            mac.update(&(part.len() as u64).to_be_bytes());
            mac.update(part.as_bytes());
        }
        mac.update(&[u8::from(self.include_acked)]);
        mac.update(&sequence.to_be_bytes());
        mac.update(&expired_tail.to_be_bytes());
        mac
    }

    /// Only the storage layer has the signing key. The caller's current incarnation is
    /// checked separately: binding it here would invalidate a durable cursor on resume.
    pub fn encode_cursor(
        self,
        key: &[u8],
        actor: SessionActor<'_>,
        sequence: i64,
        expired_tail: i64,
    ) -> String {
        let tag = self
            .authenticator(key, actor, sequence, expired_tail)
            .finalize()
            .into_bytes();
        format!("topic1:{sequence}:{expired_tail}:{}", hex::encode(tag))
    }

    pub fn decode_cursor(
        self,
        cursor: &str,
        key: &[u8],
        actor: SessionActor<'_>,
    ) -> Result<(i64, i64), BrokerError> {
        let invalid = BrokerError::CursorExpired;
        if cursor.len() > 120 {
            return Err(invalid);
        }
        let mut parts = cursor.strip_prefix("topic1:").ok_or(invalid)?.split(':');
        let number = |field: Option<&str>| {
            let s = field.ok_or(invalid)?;
            if s.is_empty()
                || (s.starts_with('0') && s.len() != 1)
                || !s.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(invalid);
            }
            s.parse::<i64>().map_err(|_| invalid)
        };
        let sequence = number(parts.next())?;
        let expired_tail = number(parts.next())?;
        let mut tag = [0; 32];
        hex::decode_to_slice(parts.next().ok_or(invalid)?, &mut tag).map_err(|_| invalid)?;
        if parts.next().is_some() {
            return Err(invalid);
        }
        self.authenticator(key, actor, sequence, expired_tail)
            .verify_slice(&tag)
            .map_err(|_| invalid)?;
        Ok((sequence, expired_tail))
    }
}

pub trait TopicStore: Send + Sync {
    fn subscribe(
        &self,
        actor: SessionActor<'_>,
        topic: &str,
        mode: SubscriptionMode,
    ) -> impl Future<Output = Result<TopicSubscription, StoreError>> + Send;

    fn unsubscribe(
        &self,
        actor: SessionActor<'_>,
        id: &str,
    ) -> impl Future<Output = Result<TopicSubscription, StoreError>> + Send;

    fn publish(
        &self,
        actor: SessionActor<'_>,
        write: TopicWrite<'_>,
    ) -> impl Future<Output = Result<TopicPublished, StoreError>> + Send;

    fn read(
        &self,
        actor: SessionActor<'_>,
        view: TopicRead<'_>,
    ) -> impl Future<Output = Result<TopicPage, BrokerError>> + Send;

    fn ack(
        &self,
        actor: SessionActor<'_>,
        id: &str,
        report: ReceiptReport<'_>,
    ) -> impl Future<Output = Result<TopicAck, StoreError>> + Send;
}

impl<S: TopicStore> Broker<S> {
    pub async fn subscribe_topic(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        topic: &str,
        mode: SubscriptionMode,
    ) -> Result<TopicSubscription, BrokerError> {
        let topic = normalize_topic(topic)?;
        let actor = authorize_named(
            caller,
            scope,
            |grant| matches!(grant, TopicGrant::Subscribe(name) if name == &topic),
        )?;
        Ok(self.store.subscribe(actor, &topic, mode).await?)
    }

    pub async fn unsubscribe_topic(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        id: &str,
    ) -> Result<TopicSubscription, BrokerError> {
        let actor = caller.authorize_query(scope, Grant::Topic(TopicGrant::UnsubscribeOwn))?;
        Ok(self.store.unsubscribe(actor, id).await?)
    }

    pub async fn publish_topic(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        input: TopicPublish<'_>,
    ) -> Result<TopicPublished, BrokerError> {
        let topic = normalize_topic(input.topic)?;
        let actor = authorize_named(
            caller,
            scope,
            |grant| matches!(grant, TopicGrant::Publish(name) if name == &topic),
        )?;
        let ttl_ms = input.ttl_ms.unwrap_or(86_400_000);
        if !(1..=604_800_000).contains(&ttl_ms)
            || !(1..=128).contains(&input.payload_type.len())
            || !input
                .payload_type
                .bytes()
                .all(|b| (0x20..=0x7e).contains(&b))
            || input.idempotency_key.is_some_and(|key| {
                !(1..=128).contains(&key.len()) || !key.bytes().all(|b| (0x21..=0x7e).contains(&b))
            })
        {
            return Err(BrokerError::InvalidInput);
        }
        let mut bytes = PayloadBytes(Vec::new());
        serde_json::to_writer(&mut bytes, input.payload).map_err(|_| BrokerError::InvalidInput)?;
        // serde_json can be compiled with preserve_order by an unrelated workspace caller.
        // The same object must still have the same digest regardless of key order.
        if input.idempotency_key.is_some() && !sorted_keys(input.payload) {
            let mut sorted = input.payload.clone();
            sorted.sort_all_objects();
            bytes.0.clear();
            serde_json::to_writer(&mut bytes, &sorted).map_err(|_| BrokerError::InvalidInput)?;
        }
        let digest = input.idempotency_key.map(|_| {
            let mut hash = Sha256::new();
            hash.update(b"mayhem:topics.publish:v1\0");
            hash.update(ttl_ms.to_be_bytes());
            for value in [topic.as_bytes(), input.payload_type.as_bytes(), &bytes.0] {
                hash.update((value.len() as u64).to_be_bytes());
                hash.update(value);
            }
            hash.finalize().into()
        });
        let write = TopicWrite {
            topic: &topic,
            payload_type: input.payload_type,
            payload_json: String::from_utf8(bytes.0).map_err(|_| StoreError::Failure)?,
            ttl_ms,
            idempotency_key: input.idempotency_key,
            digest,
        };
        Ok(self.store.publish(actor, write).await?)
    }

    pub async fn read_topic(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        id: &str,
        include_acked: bool,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<TopicPage, BrokerError> {
        let actor = caller.authorize_query(scope, Grant::Topic(TopicGrant::ReadOwn))?;
        if !(1..=200).contains(&limit) {
            return Err(BrokerError::InvalidInput);
        }
        self.store
            .read(
                actor,
                TopicRead {
                    subscription_id: id,
                    include_acked,
                    cursor,
                    limit,
                },
            )
            .await
    }

    pub async fn ack_topic(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        id: &str,
        report: ReceiptReport<'_>,
    ) -> Result<TopicAck, BrokerError> {
        let actor = caller.authorize_query(scope, Grant::Topic(TopicGrant::AckOwn))?;
        if id.is_empty() || report.delivery_id.as_str().is_empty() {
            return Err(BrokerError::InvalidInput);
        }
        report.validate(actor.binding)?;
        Ok(self.store.ack(actor, id, report).await?)
    }
}

fn authorize_named<'a>(
    caller: &'a CallerContext,
    scope: &Scope,
    accepts: impl Fn(&TopicGrant) -> bool,
) -> Result<SessionActor<'a>, BrokerError> {
    caller.require_scope(scope)?;
    if !caller
        .grants
        .iter()
        .any(|g| matches!(g, Grant::Topic(t) if accepts(t)))
    {
        return Err(BrokerError::GrantDenied);
    }
    caller.session_actor()
}

struct PayloadBytes(Vec<u8>);

impl io::Write for PayloadBytes {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > 65_536 - self.0.len() {
            return Err(io::Error::other("topic payload exceeds 64 KiB"));
        }
        self.0.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn sorted_keys(value: &Value) -> bool {
    match value {
        Value::Object(obj) => obj.keys().is_sorted() && obj.values().all(sorted_keys),
        Value::Array(array) => array.iter().all(sorted_keys),
        _ => true,
    }
}
