use mayhem_broker::{
    BrokerError, DeliveryId, MessageId, ReceiptReport, StoreError,
    caller::SessionActor,
    store::ReceiptWrite,
    topics::{
        SubscriptionMode, TopicAck, TopicItem, TopicPage, TopicPublished, TopicRead, TopicStore,
        TopicSubscription, TopicWrite,
    },
};
use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseTransaction, FromQueryResult, Statement, Value,
};
use uuid::Uuid;

use super::{
    ActorRow, SeaOrmBrokerStore, active_actor_session, db_failure, finish_write, now_ms, receipts,
};

fn sql<const N: usize>(query: &str, values: [Value; N]) -> Statement {
    Statement::from_sql_and_values(DatabaseBackend::Sqlite, query, values)
}

async fn integer(tx: &DatabaseTransaction, query: Statement) -> Result<i64, StoreError> {
    tx.query_one_raw(query)
        .await
        .map_err(db_failure)?
        .ok_or(StoreError::Failure)?
        .try_get_by_index(0)
        .map_err(db_failure)
}

async fn ensure_capacity(tx: &DatabaseTransaction, additional: i64) -> Result<(), StoreError> {
    let count = integer(
        tx,
        sql(
            "SELECT (SELECT count(*) FROM sessions) + (SELECT count(*) FROM messages)
              + (SELECT count(*) FROM deliveries) + (SELECT count(*) FROM subscriptions)
              + (SELECT count(*) FROM resources) + (SELECT count(*) FROM workspace)",
            [],
        ),
    )
    .await?;
    if count > 30_000 - additional {
        return Err(StoreError::Failure);
    }
    Ok(())
}

fn mode_name(mode: SubscriptionMode) -> &'static str {
    match mode {
        SubscriptionMode::Durable => "DURABLE",
        SubscriptionMode::Ephemeral => "EPHEMERAL",
    }
}

#[derive(FromQueryResult)]
struct Subscription {
    id: i64,
    subscription_key: String,
    topic: String,
    mode: String,
    active: bool,
    incarnation: i64,
    cursor_delivery_id: i64,
}

impl Subscription {
    fn into_record(self) -> Result<TopicSubscription, StoreError> {
        Ok(TopicSubscription {
            subscription_id: self.subscription_key,
            topic: self.topic,
            mode: match self.mode.as_str() {
                "DURABLE" => SubscriptionMode::Durable,
                "EPHEMERAL" => SubscriptionMode::Ephemeral,
                _ => return Err(StoreError::Failure),
            },
            active: self.active,
            cursor: self.cursor_delivery_id,
        })
    }
}

async fn owned(
    tx: &DatabaseTransaction,
    owner: &ActorRow,
    profile: &str,
    key: &str,
    require_active: bool,
) -> Result<Subscription, StoreError> {
    let sub = Subscription::find_by_statement(sql(
        "SELECT * FROM subscriptions WHERE subscription_key = ?1 AND ref_workspace_id = ?2
             AND profile = ?3 AND ref_session_id = ?4",
        [
            key.into(),
            owner.workspace_id.into(),
            profile.into(),
            owner.id.into(),
        ],
    ))
    .one(tx)
    .await
    .map_err(db_failure)?
    .ok_or(StoreError::NotFound)?;
    if require_active && !sub.active {
        return Err(StoreError::NotFound);
    }
    match sub.mode.as_str() {
        "EPHEMERAL" if sub.incarnation != owner.incarnation => Err(StoreError::StaleIncarnation),
        "DURABLE" | "EPHEMERAL" => Ok(sub),
        _ => Err(StoreError::Failure),
    }
}

async fn rebind(
    tx: &DatabaseTransaction,
    sub: &Subscription,
    owner: &ActorRow,
    now: i64,
) -> Result<(), StoreError> {
    if sub.mode == "DURABLE" && sub.incarnation != owner.incarnation {
        tx.execute_raw(sql(
            "UPDATE subscriptions SET incarnation = ?1, _updated_at = ?2, _version = _version + 1
             WHERE id = ?3",
            [owner.incarnation.into(), now.into(), sub.id.into()],
        ))
        .await
        .map_err(db_failure)?;
    }
    Ok(())
}

impl TopicStore for SeaOrmBrokerStore {
    async fn subscribe(
        &self,
        actor: SessionActor<'_>,
        topic: &str,
        mode: SubscriptionMode,
    ) -> Result<TopicSubscription, StoreError> {
        let tx = self.begin_write().await?;
        let result =
            async {
                let now = now_ms()?;
                let owner = active_actor_session(&tx, actor, now).await?;
                let profile = actor.scope.profile.as_str();
                tx.execute_raw(sql(
                    "UPDATE subscriptions SET active = 0, _updated_at = ?1, _version = _version + 1
                 WHERE ref_session_id = ?2 AND ref_workspace_id = ?3 AND profile = ?4
                   AND active = 1 AND mode = 'EPHEMERAL' AND incarnation <> ?5",
                    [
                        now.into(),
                        owner.id.into(),
                        owner.workspace_id.into(),
                        profile.into(),
                        owner.incarnation.into(),
                    ],
                ))
                .await
                .map_err(db_failure)?;
                if let Some(sub) = Subscription::find_by_statement(sql(
                    "SELECT * FROM subscriptions WHERE ref_workspace_id = ?1 AND profile = ?2
                 AND topic = ?3 AND ref_session_id = ?4 AND mode = ?5 AND active = 1",
                    [
                        owner.workspace_id.into(),
                        profile.into(),
                        topic.into(),
                        owner.id.into(),
                        mode_name(mode).into(),
                    ],
                ))
                .one(&tx)
                .await
                .map_err(db_failure)?
                {
                    rebind(&tx, &sub, &owner, now).await?;
                    return sub.into_record();
                }
                if integer(&tx, sql(
                "SELECT count(*) FROM subscriptions WHERE ref_session_id = ?1 AND active = 1",
                [owner.id.into()],
            )).await? >= 256 {
                return Err(StoreError::Failure);
            }
                ensure_capacity(&tx, 1).await?;
                let key = format!("sub_{}", Uuid::new_v4());
                let sub = Subscription::find_by_statement(sql(
                    "INSERT INTO subscriptions (_created_at, _updated_at, subscription_key,
                    ref_workspace_id, profile, ref_session_id, incarnation, topic, mode,
                    cursor_delivery_id, subscribed_at)
                 VALUES (?1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8,
                    coalesce((SELECT seq FROM sqlite_sequence WHERE name = 'deliveries'), 0), ?1)
                 RETURNING *",
                    [
                        now.into(),
                        key.into(),
                        owner.workspace_id.into(),
                        profile.into(),
                        owner.id.into(),
                        owner.incarnation.into(),
                        topic.into(),
                        mode_name(mode).into(),
                    ],
                ))
                .one(&tx)
                .await
                .map_err(db_failure)?
                .ok_or(StoreError::Failure)?;
                sub.into_record()
            }
            .await;
        finish_write(tx, result).await
    }

    async fn unsubscribe(
        &self,
        actor: SessionActor<'_>,
        id: &str,
    ) -> Result<TopicSubscription, StoreError> {
        let tx = self.begin_write().await?;
        let result = async {
            let now = now_ms()?;
            let owner = active_actor_session(&tx, actor, now).await?;
            let mut sub = owned(&tx, &owner, &actor.scope.profile, id, false).await?;
            if sub.active {
                tx.execute_raw(sql(
                    "UPDATE subscriptions SET active = 0, incarnation = ?1, _updated_at = ?2,
                     _version = _version + 1 WHERE id = ?3",
                    [owner.incarnation.into(), now.into(), sub.id.into()],
                ))
                .await
                .map_err(db_failure)?;
                sub.active = false;
            }
            sub.into_record()
        }
        .await;
        let sub = finish_write(tx, result).await?;
        if let Some(signals) = &self.signals {
            signals.committed(actor.scope, crate::storage::signals::Stream::Topic, id);
        }
        Ok(sub)
    }

    async fn publish(
        &self,
        actor: SessionActor<'_>,
        write: TopicWrite<'_>,
    ) -> Result<TopicPublished, StoreError> {
        let tx = self.begin_write().await?;
        let mut notified = Vec::new();
        let result = publish(&tx, actor, write, &mut notified).await;
        let published = finish_write(tx, result).await?;
        if let Some(signals) = &self.signals {
            for id in notified {
                signals.committed(actor.scope, crate::storage::signals::Stream::Topic, &id);
            }
        }
        Ok(published)
    }

    async fn read(
        &self,
        actor: SessionActor<'_>,
        view: TopicRead<'_>,
    ) -> Result<TopicPage, BrokerError> {
        // A successful durable read can rebind the subscription. Acquire the write lock
        // before checking the actor; never promote a stale read snapshot after a resume.
        let tx = self.begin_write().await?;
        super::metrics(self.database.get_database_backend())
            .topic_pages
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        match read_page(&tx, actor, view).await {
            Ok(page) => {
                tx.commit().await.map_err(db_failure)?;
                Ok(page)
            }
            Err(error) => {
                tx.rollback().await.map_err(db_failure)?;
                Err(error)
            }
        }
    }

    async fn ack(
        &self,
        actor: SessionActor<'_>,
        id: &str,
        report: ReceiptReport<'_>,
    ) -> Result<TopicAck, StoreError> {
        let tx = self.begin_write().await?;
        let result = async {
            let now = now_ms()?;
            let owner = active_actor_session(&tx, actor, now).await?;
            let sub = owned(&tx, &owner, &actor.scope.profile, id, true).await?;
            if integer(&tx, sql(
                "SELECT EXISTS(SELECT 1 FROM topic_stream_deliveries
                 WHERE subscription_id = ?1 AND delivery_key = ?2 AND expires_at > ?3)",
                [sub.id.into(), report.delivery_id.as_str().into(), now.into()],
            )).await? == 0 {
                return Err(StoreError::NotFound);
            }
            let stream = format!("subscription/{id}");
            let receipt = receipts::advance(&tx, ReceiptWrite { actor, report }, &stream).await?;
            // Delivery IDs are global, not dense within a stream. Advance through
            // the acknowledged prefix only; an expired but unacknowledged gap is not evidence.
            let cursor = integer(&tx, sql(
                "SELECT coalesce(max(sequence), ?2) FROM topic_stream_deliveries
                 WHERE subscription_id = ?1 AND sequence > ?2 AND stage <> 'QUEUED'
                   AND sequence <= coalesce((SELECT min(sequence) FROM topic_stream_deliveries
                       WHERE subscription_id = ?1 AND sequence > ?2 AND stage = 'QUEUED'), 9223372036854775807)",
                [sub.id.into(), sub.cursor_delivery_id.into()],
            )).await?;
            if cursor != sub.cursor_delivery_id || sub.incarnation != owner.incarnation {
                tx.execute_raw(sql(
                    "UPDATE subscriptions SET cursor_delivery_id = ?1, incarnation = ?2,
                     _updated_at = ?3, _version = _version + 1 WHERE id = ?4",
                    [cursor.into(), owner.incarnation.into(), now.into(), sub.id.into()],
                )).await.map_err(db_failure)?;
            }
            Ok(TopicAck { receipt, cursor })
        }.await;
        finish_write(tx, result).await
    }
}

#[derive(FromQueryResult)]
struct ExistingPublication {
    id: i64,
    message_key: String,
    semantic_digest: Vec<u8>,
}

#[derive(FromQueryResult)]
struct Recipient {
    subscription_key: String,
    session_id: i64,
    incarnation: i64,
    pending_after: i64,
}

async fn publish(
    tx: &DatabaseTransaction,
    actor: SessionActor<'_>,
    write: TopicWrite<'_>,
    notified: &mut Vec<String>,
) -> Result<TopicPublished, StoreError> {
    let now = now_ms()?;
    let sender = active_actor_session(tx, actor, now).await?;
    let profile = actor.scope.profile.as_str();
    if let Some(key) = write.idempotency_key
        && let Some(existing) = ExistingPublication::find_by_statement(sql(
            "SELECT id, message_key, semantic_digest FROM messages
             WHERE ref_sender_session_id = ?1 AND operation = 'topics.publish'
               AND idempotency_key = ?2 AND ref_workspace_id = ?3 AND profile = ?4",
            [
                sender.id.into(),
                key.into(),
                sender.workspace_id.into(),
                profile.into(),
            ],
        ))
        .one(tx)
        .await
        .map_err(db_failure)?
    {
        if write.digest.as_ref().map(|d| d.as_slice()) != Some(existing.semantic_digest.as_slice())
        {
            return Err(StoreError::IdempotencyConflict);
        }
        let rows = tx
            .query_all_raw(sql(
                "SELECT delivery_key FROM deliveries WHERE ref_message_id = ?1 ORDER BY id",
                [existing.id.into()],
            ))
            .await
            .map_err(db_failure)?;
        let delivery_ids = rows
            .into_iter()
            .map(|row| {
                row.try_get_by_index::<String>(0)
                    .map(DeliveryId::new)
                    .map_err(db_failure)
            })
            .collect::<Result<_, _>>()?;
        return Ok(TopicPublished {
            message_id: MessageId::new(existing.message_key),
            delivery_ids,
        });
    }
    tx.execute_raw(sql(
        "UPDATE subscriptions SET active = 0, _updated_at = ?1, _version = _version + 1
         WHERE ref_workspace_id = ?2 AND profile = ?3 AND topic = ?4 AND active = 1
           AND mode = 'EPHEMERAL' AND NOT EXISTS (
               SELECT 1 FROM sessions s WHERE s.id = subscriptions.ref_session_id
                 AND s.ref_workspace_id = ?2 AND s.profile = ?3 AND s.status = 'ONLINE'
                 AND s.expires_at > ?1 AND s.incarnation = subscriptions.incarnation)",
        [
            now.into(),
            sender.workspace_id.into(),
            profile.into(),
            write.topic.into(),
        ],
    ))
    .await
    .map_err(db_failure)?;
    let recipients = Recipient::find_by_statement(sql(
        "SELECT sub.subscription_key, s.id AS session_id, s.incarnation,
                count(*) OVER (PARTITION BY s.id) + (SELECT count(*)
                   FROM deliveries d JOIN messages m ON m.id = d.ref_message_id
                   WHERE d.ref_recipient_session_id = s.id AND m.ref_workspace_id = ?1 AND m.profile = ?2
                     AND d.stage = 'QUEUED' AND d.expires_at > ?4 AND m.expires_at > ?4
                     AND (m.rpc_status IS NULL OR m.rpc_status NOT IN ('SUCCEEDED','FAILED','CANCELLED')))
                AS pending_after
         FROM subscriptions sub JOIN sessions s ON s.id = sub.ref_session_id
            AND s.ref_workspace_id = sub.ref_workspace_id AND s.profile = sub.profile
         WHERE sub.ref_workspace_id = ?1 AND sub.profile = ?2 AND sub.topic = ?3 AND sub.active = 1
           AND (sub.mode = 'DURABLE' OR (sub.mode = 'EPHEMERAL' AND sub.incarnation = s.incarnation
               AND s.status = 'ONLINE' AND s.expires_at > ?4))
         ORDER BY sub.id",
        [sender.workspace_id.into(), profile.into(), write.topic.into(), now.into()],
    )).all(tx).await.map_err(db_failure)?;
    if recipients.iter().any(|r| r.pending_after > 1_024) {
        return Err(StoreError::Failure);
    }
    ensure_capacity(tx, 1 + recipients.len() as i64).await?;

    let expires_at = now
        .checked_add(write.ttl_ms)
        .ok_or(StoreError::InvalidInput)?;
    let message_key = format!("msg_{}", Uuid::new_v4());
    // A SQLite column declared JSON has NUMERIC affinity. Bind scalar numbers as
    // UTF-8 bytes so a JSON u64 or decimal is not silently converted to REAL.
    let payload: Value = if write
        .payload_json
        .starts_with(|c: char| c == '-' || c.is_ascii_digit())
    {
        write.payload_json.into_bytes().into()
    } else {
        write.payload_json.into()
    };
    let result = tx.execute_raw(sql(
        "INSERT INTO messages (_created_at, _updated_at, message_key, ref_workspace_id, profile,
            ref_sender_session_id, sender_incarnation, delivery_type, topic, message_kind, operation,
            payload_type, payload, accepted_at, expires_at, idempotency_key, semantic_digest)
         VALUES (?1, ?1, ?2, ?3, ?4, ?5, ?6, 'TOPIC', ?7, 'STANDARD', 'topics.publish',
                 ?8, ?9, ?1, ?10, ?11, ?12)",
        [now.into(), message_key.as_str().into(), sender.workspace_id.into(), profile.into(),
         sender.id.into(), sender.incarnation.into(), write.topic.into(), write.payload_type.into(),
         payload, expires_at.into(), write.idempotency_key.into(),
         write.digest.map(Vec::from).into()],
    )).await.map_err(db_failure)?;
    let message_row = i64::try_from(result.last_insert_id()).map_err(|_| StoreError::Failure)?;
    let mut delivery_ids = Vec::with_capacity(recipients.len());
    for recipient in recipients {
        let key = format!("dly_{}", Uuid::new_v4());
        tx.execute_raw(sql(
            "INSERT INTO deliveries (_created_at, _updated_at, delivery_key, ref_message_id,
                ref_recipient_session_id, recipient_incarnation, stream, expires_at, stage, receipt_history)
             VALUES (?1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, 'QUEUED', '[]')",
            [now.into(), key.as_str().into(), message_row.into(), recipient.session_id.into(),
             recipient.incarnation.into(), format!("subscription/{}", recipient.subscription_key).into(),
             expires_at.into()],
        )).await.map_err(db_failure)?;
        delivery_ids.push(DeliveryId::new(key));
        notified.push(recipient.subscription_key);
    }
    Ok(TopicPublished {
        message_id: MessageId::new(message_key),
        delivery_ids,
    })
}

#[derive(FromQueryResult)]
struct StreamState {
    signing_key: Vec<u8>,
    retention_floor: i64,
}

#[derive(FromQueryResult)]
struct Item {
    sequence: i64,
    delivery_key: String,
    message_key: String,
    payload_type: String,
    payload_json: String,
}

async fn expired_tail(
    tx: &DatabaseTransaction,
    id: i64,
    sequence: i64,
    include_acked: bool,
    now: i64,
) -> Result<i64, StoreError> {
    integer(
        tx,
        sql(
            "SELECT count(*) FROM topic_stream_deliveries WHERE subscription_id = ?1
         AND sequence > ?2 AND (?3 OR stage = 'QUEUED') AND expires_at <= ?4",
            [id.into(), sequence.into(), include_acked.into(), now.into()],
        ),
    )
    .await
}

async fn read_page(
    tx: &DatabaseTransaction,
    actor: SessionActor<'_>,
    view: TopicRead<'_>,
) -> Result<TopicPage, BrokerError> {
    let now = now_ms()?;
    let owner = active_actor_session(tx, actor, now).await?;
    let sub = owned(tx, &owner, &actor.scope.profile, view.subscription_id, true).await?;
    let state = StreamState::find_by_statement(sql(
        "SELECT signing_key, retention_floor FROM topic_stream_state WHERE ref_subscription_id = ?1",
        [sub.id.into()],
    )).one(tx).await.map_err(db_failure)?.ok_or(StoreError::Failure)?;
    let start = if let Some(cursor) = view.cursor {
        let (anchor, previously_expired) = view.decode_cursor(cursor, &state.signing_key, actor)?;
        if anchor < sub.cursor_delivery_id
            || anchor < state.retention_floor
            || (anchor != state.retention_floor
                && integer(
                    tx,
                    sql(
                        "SELECT EXISTS(SELECT 1 FROM topic_stream_deliveries
                 WHERE subscription_id = ?1 AND sequence = ?2 AND expires_at > ?3)",
                        [sub.id.into(), anchor.into(), now.into()],
                    ),
                )
                .await?
                    == 0)
            || previously_expired
                != expired_tail(tx, sub.id, anchor, view.include_acked, now).await?
        {
            return Err(BrokerError::CursorExpired);
        }
        anchor
    } else {
        // Restart on this exact stream. Expiry need not be ordered by publish sequence;
        // jumping to the last expired delivery would skip still-live earlier entries.
        sub.cursor_delivery_id.max(state.retention_floor)
    };
    let mut rows = Item::find_by_statement(sql(
        "SELECT sequence, delivery_key, message_key, payload_type, CAST(payload AS TEXT) AS payload_json
         FROM topic_stream_deliveries WHERE subscription_id = ?1 AND sequence > ?2
           AND (?3 OR stage = 'QUEUED') AND expires_at > ?4
         ORDER BY sequence LIMIT ?5",
        [sub.id.into(), start.into(), view.include_acked.into(), now.into(), (view.limit as i64 + 1).into()],
    )).all(tx).await.map_err(db_failure)?;
    let has_more = rows.len() > view.limit;
    rows.truncate(view.limit);
    let next_cursor = if has_more {
        let sequence = rows.last().ok_or(StoreError::Failure)?.sequence;
        // Remember expired holes already excluded from this page's retained view. A
        // subsequent loss invalidates this cursor, but not a freshly recovered page.
        let expired = expired_tail(tx, sub.id, sequence, view.include_acked, now).await?;
        Some(view.encode_cursor(&state.signing_key, actor, sequence, expired))
    } else {
        None
    };
    let items = rows
        .into_iter()
        .map(|row| {
            Ok(TopicItem {
                sequence: row.sequence,
                delivery_id: DeliveryId::new(row.delivery_key),
                message_id: MessageId::new(row.message_key),
                payload_type: row.payload_type,
                payload: serde_json::from_str(&row.payload_json)
                    .map_err(|_| StoreError::Failure)?,
            })
        })
        .collect::<Result<_, StoreError>>()?;
    rebind(tx, &sub, &owner, now).await?;
    Ok(TopicPage {
        items,
        has_more,
        next_cursor,
    })
}
