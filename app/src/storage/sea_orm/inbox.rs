use mayhem_broker::{
    DeliveryId, MessageId, StoreError,
    caller::SessionActor,
    inbox_query::{InboxItem, InboxQueryStore, InboxRows, MessageStatus},
};
use mayhem_common::{delivery::entity as deliveries, message::entity as messages};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, FromQueryResult,
    QueryFilter, QueryOrder, QuerySelect, Statement,
    sea_query::{Alias, Expr, ExprTrait, Order},
};
use serde_json::Value;

use super::{SeaOrmBrokerStore, active_actor_session, db_failure, message_status, now_ms};

impl InboxQueryStore for SeaOrmBrokerStore {
    async fn read_inbox_rows(
        &self,
        actor: SessionActor<'_>,
        include_acked: bool,
        after: Option<&DeliveryId>,
        limit: usize,
    ) -> Result<Option<InboxRows>, StoreError> {
        let txn = self.begin_read().await?;
        super::metrics(self.database.get_database_backend())
            .inbox_pages
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let rows = read_page(&txn, actor, include_acked, after, limit).await?;
        txn.commit().await.map_err(db_failure)?;
        Ok(rows)
    }

    async fn read_message_status(
        &self,
        actor: SessionActor<'_>,
        message_id: &MessageId,
    ) -> Result<MessageStatus, StoreError> {
        message_status::read(self, actor, message_id).await
    }
}

async fn read_page(
    txn: &DatabaseTransaction,
    actor: SessionActor<'_>,
    include_acked: bool,
    after: Option<&DeliveryId>,
    limit: usize,
) -> Result<Option<InboxRows>, StoreError> {
    use deliveries::Column as D;
    use messages::Column as M;

    let now = now_ms()?;
    let owner = active_actor_session(txn, actor, now).await?;
    let postgres = txn.get_database_backend() == DbBackend::Postgres;
    let floor = if postgres {
        None
    } else {
        txn.query_one_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            "SELECT through_delivery_id FROM inbox_retention_floors WHERE ref_recipient_session_id = ?",
            [owner.id.into()],
        ))
        .await
        .map_err(db_failure)?
        .map(|row| row.try_get::<i64>("", "through_delivery_id"))
        .transpose()
        .map_err(db_failure)?
    };
    let publication = || Expr::col((deliveries::Entity, Alias::new("publication_position")));
    let retained = || {
        let rows = deliveries::Entity::find()
            .select_only()
            .inner_join(messages::Entity)
            .filter(D::RefRecipientSessionId.eq(owner.id))
            .filter(D::Stream.eq("inbox"))
            .filter(D::ExpiresAt.gt(now))
            .filter(M::RefWorkspaceId.eq(owner.workspace_id))
            .filter(M::Profile.eq(actor.scope.profile.as_str()))
            .filter(M::DeliveryType.eq("DIRECT"))
            .filter(M::RefTargetSessionId.eq(owner.id))
            .filter(M::ExpiresAt.gt(now));
        match floor {
            Some(floor) => rows.filter(D::Id.gt(floor)),
            None => rows,
        }
    };
    let mut page = retained();
    if let Some(key) = after {
        // An ACK changes visibility, not the position of a retained delivery.
        let anchor_query = if postgres {
            retained().expr_as(publication(), "position")
        } else {
            retained().column(D::Id)
        };
        let anchor: Option<i64> = anchor_query
            .filter(D::DeliveryKey.eq(key.as_str()))
            .into_tuple()
            .one(txn)
            .await
            .map_err(db_failure)?;
        let Some(id) = anchor else { return Ok(None) };
        page = if postgres {
            page.filter(publication().gt(id))
        } else {
            page.filter(D::Id.gt(id))
        };
    }
    if !include_acked {
        page = page.filter(D::Stage.eq("QUEUED"));
    }
    let page = if postgres {
        page.order_by(publication(), Order::Asc)
    } else {
        page.order_by_asc(D::Id)
    };
    let rows = page
        .column(D::DeliveryKey)
        .columns([
            M::MessageKey,
            M::MessageKind,
            M::RequestKey,
            M::RpcOperation,
            M::Payload,
        ])
        .limit((limit as u64).saturating_add(1))
        .into_model::<InboxRow>()
        .all(txn)
        .await
        .map_err(db_failure)?;
    let has_more = rows.len() > limit;
    let items = rows
        .into_iter()
        .take(limit)
        .map(InboxRow::into_item)
        .collect::<Result<_, _>>()?;
    Ok(Some(InboxRows { items, has_more }))
}

#[derive(FromQueryResult)]
struct InboxRow {
    delivery_key: String,
    message_key: String,
    message_kind: String,
    request_key: Option<String>,
    rpc_operation: Option<String>,
    payload: Value,
}

impl InboxRow {
    fn into_item(self) -> Result<InboxItem, StoreError> {
        let payload = match self.message_kind.as_str() {
            "STANDARD" => self.payload,
            "RPC_REQUEST" => Value::from_iter([
                ("kind", Value::from("rpc.request")),
                (
                    "operation",
                    Value::from(self.rpc_operation.ok_or(StoreError::Failure)?),
                ),
                (
                    "request_id",
                    Value::from(self.request_key.ok_or(StoreError::Failure)?),
                ),
                ("payload", self.payload),
            ]),
            _ => return Err(StoreError::Failure),
        };
        Ok(InboxItem {
            delivery_id: DeliveryId::new(self.delivery_key),
            message_id: MessageId::new(self.message_key),
            payload,
        })
    }
}
