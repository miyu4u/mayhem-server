use mayhem_broker::{
    Incarnation, PrincipalId, SessionId, StoreError,
    caller::SessionActor,
    leases::{
        LeaseChange, LeaseRequest, LeaseStore, MAX_LEASE_KEYS, ResourceSnapshot, check_fence,
    },
};
use mayhem_common::resource::entity as resource;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseBackend, DatabaseTransaction, EntityTrait,
    FromQueryResult, PaginatorTrait, QueryFilter, Set, Statement, sea_query::Expr,
};

use super::{SeaOrmBrokerStore, active_actor_session, actor_session, db_failure, finish_write};

impl LeaseStore for SeaOrmBrokerStore {
    async fn transact_lease(
        &self,
        request: LeaseRequest<'_>,
    ) -> Result<ResourceSnapshot, StoreError> {
        let tx = self.begin_write().await?;
        let result = apply(&tx, request).await;
        finish_write(tx, result).await
    }
}

#[derive(FromQueryResult)]
struct ResourceRow {
    id: i64,
    version: i64,
    resource_key: String,
    owner: Option<String>,
    owner_principal: Option<String>,
    owner_incarnation: Option<i64>,
    expires_at: Option<i64>,
    fencing_token: i64,
    last_applied_fencing_token: i64,
    value_text: Option<String>,
}

impl ResourceRow {
    fn snapshot(self) -> Result<ResourceSnapshot, StoreError> {
        Ok(ResourceSnapshot {
            resource_key: self.resource_key,
            version: self.version,
            owner: self.owner.map(SessionId::new),
            owner_principal: self.owner_principal.map(PrincipalId::new),
            owner_incarnation: self
                .owner_incarnation
                .map(|n| Incarnation::new(n).ok_or(StoreError::Failure))
                .transpose()?,
            expires_at: self.expires_at,
            fencing_token: self.fencing_token,
            last_applied_fencing_token: self.last_applied_fencing_token,
            value: self
                .value_text
                .map(|text| serde_json::from_str(&text))
                .transpose()
                .map_err(|_| StoreError::Failure)?,
        })
    }
}

async fn apply(
    tx: &DatabaseTransaction,
    request: LeaseRequest<'_>,
) -> Result<ResourceSnapshot, StoreError> {
    let actor = request.actor;
    let now = request.now_ms;
    let session = active_actor_session(tx, actor, now)
        .await
        .map_err(|error| match error {
            StoreError::NotFound => StoreError::LeaseOwnerDenied,
            other => other,
        })?;
    advance_clock(tx, now).await?;
    let row = load_resource(
        tx,
        session.workspace_id,
        &actor.scope.profile,
        request.resource_key,
        request.reads_value(),
    )
    .await?;
    apply_resource(tx, request, session, row).await
}

async fn advance_clock(tx: &DatabaseTransaction, now: i64) -> Result<(), StoreError> {
    let clock = tx
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "UPDATE lease_clock SET now_ms = ?1 WHERE id = 1 AND now_ms <= ?1",
            [now.into()],
        ))
        .await
        .map_err(db_failure)?;
    if clock.rows_affected() != 1 {
        return Err(StoreError::ClockRollback);
    }
    Ok(())
}

async fn load_resource(
    tx: &DatabaseTransaction,
    workspace_id: i64,
    profile: &str,
    key: &str,
    reads_value: bool,
) -> Result<Option<ResourceRow>, StoreError> {
    ResourceRow::find_by_statement(Statement::from_sql_and_values(DatabaseBackend::Sqlite,
        "SELECT r.id, r._version AS version, r.resource_key, s.session_key AS owner,
                r.owner_principal, r.owner_incarnation, r.expires_at, r.fencing_token,
                r.last_applied_fencing_token, CASE WHEN ?4 THEN CAST(r.value AS TEXT) END AS value_text
         FROM resources r LEFT JOIN sessions s ON s.id = r.ref_owner_session_id
         WHERE r.ref_workspace_id = ?1 AND r.profile = ?2 AND r.resource_key = ?3",
        [workspace_id.into(), profile.into(), key.into(), reads_value.into()]))
        .one(tx).await.map_err(db_failure)
}

pub(super) async fn validate_proof(
    tx: &DatabaseTransaction,
    actor: SessionActor<'_>,
    key: &str,
    token: i64,
    now: i64,
) -> Result<(), StoreError> {
    let session = actor_session(tx, actor).await?;
    advance_clock(tx, now).await?;
    let row = load_resource(tx, session.workspace_id, &actor.scope.profile, key, false)
        .await?
        .ok_or(StoreError::LeaseExpired)?
        .snapshot()?;
    check_fence(&row, actor, token, now)
}

async fn apply_resource(
    tx: &DatabaseTransaction,
    request: LeaseRequest<'_>,
    session: super::ActorRow,
    row: Option<ResourceRow>,
) -> Result<ResourceSnapshot, StoreError> {
    use resource::Column as C;
    let now = request.now_ms;
    let actor = request.actor;
    let stored = row.as_ref().map(|r| (r.id, r.version));
    let has_counter = row.as_ref().is_some_and(|r| r.fencing_token > 0);
    let (snapshot, change) = request.transition(row.map(ResourceRow::snapshot).transpose()?)?;
    if matches!(change, LeaseChange::Unchanged) {
        return Ok(snapshot);
    }
    if matches!(change, LeaseChange::Claim)
        && !has_counter
        && resource::Entity::find()
            .filter(C::FencingToken.gt(0))
            .count(tx)
            .await
            .map_err(db_failure)?
            >= MAX_LEASE_KEYS
    {
        return Err(StoreError::LimitExceeded);
    }
    let Some((id, version)) = stored else {
        // transition은 현재 행이 없는 경우 claim만 허용한다.
        resource::Entity::insert(resource::ActiveModel {
            _created_at: Set(now),
            _updated_at: Set(now),
            ref_workspace_id: Set(session.workspace_id),
            profile: Set(actor.scope.profile.clone()),
            resource_key: Set(snapshot.resource_key.clone()),
            ref_owner_session_id: Set(Some(session.id)),
            owner_principal: Set(Some(actor.principal.as_str().to_owned())),
            owner_incarnation: Set(Some(session.incarnation)),
            expires_at: Set(snapshot.expires_at),
            fencing_token: Set(snapshot.fencing_token),
            ..Default::default()
        })
        .exec(tx)
        .await
        .map_err(db_failure)?;
        return Ok(snapshot);
    };

    let mut update = resource::Entity::update_many()
        .filter(C::Id.eq(id))
        .filter(C::Version.eq(version))
        .col_expr(C::UpdatedAt, Expr::val(now))
        .col_expr(C::Version, Expr::val(snapshot.version));
    if !matches!(change, LeaseChange::Claim) {
        // 업무 판정과 실제 갱신 모두 같은 writer 예약 아래 수행한다.
        update = update
            .filter(C::RefOwnerSessionId.eq(session.id))
            .filter(C::OwnerPrincipal.eq(actor.principal.as_str()))
            .filter(C::OwnerIncarnation.eq(session.incarnation))
            .filter(C::ExpiresAt.gt(now))
            .filter(C::FencingToken.eq(snapshot.fencing_token));
    }
    let update = match change {
        LeaseChange::Claim => update
            .col_expr(C::RefOwnerSessionId, Expr::val(session.id))
            .col_expr(
                C::OwnerPrincipal,
                Expr::val(actor.principal.as_str()),
            )
            .col_expr(C::OwnerIncarnation, Expr::val(session.incarnation))
            .col_expr(C::ExpiresAt, Expr::val(snapshot.expires_at))
            .col_expr(C::FencingToken, Expr::val(snapshot.fencing_token)),
        LeaseChange::Renew => update.col_expr(C::ExpiresAt, Expr::val(snapshot.expires_at)),
        LeaseChange::Release => update
            .col_expr(C::RefOwnerSessionId, Expr::val(None::<i64>))
            .col_expr(C::OwnerPrincipal, Expr::val(None::<String>))
            .col_expr(C::OwnerIncarnation, Expr::val(None::<i64>))
            .col_expr(C::ExpiresAt, Expr::val(None::<i64>)),
        LeaseChange::Write { json } => update.col_expr(C::Value, Expr::val(json)).col_expr(
            C::LastAppliedFencingToken,
            Expr::val(snapshot.fencing_token),
        ),
        LeaseChange::Unchanged => unreachable!(),
    };
    if update.exec(tx).await.map_err(db_failure)?.rows_affected != 1 {
        return Err(StoreError::VersionConflict);
    }
    Ok(snapshot)
}

#[cfg(test)]
#[path = "leases.spec.rs"]
mod spec;
