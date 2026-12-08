use mayhem_broker::{
    Incarnation, SessionId, StoreError, Version,
    caller::{SessionActor, SessionBinding},
    sessions::store::{IntroductionWrite, RegistrationIntake, RegistrationWrite, SessionStore},
    sessions::{
        IntroductionChange, SessionIntroduction, SessionMetadata, SessionRegistrationRecord,
        validate_capabilities,
    },
    store::SessionHeartbeatWrite,
};
use mayhem_common::{session::entity as session, workspace::entity as workspace};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseBackend, DatabaseTransaction, EntityTrait,
    FromQueryResult, QueryFilter, QuerySelect, Set, Statement, sea_query::Expr,
};
use uuid::Uuid;

use super::{SeaOrmBrokerStore, db_failure, finish_write};

impl SessionStore for SeaOrmBrokerStore {
    async fn register_session(
        &self,
        write: RegistrationWrite<'_>,
    ) -> Result<SessionRegistrationRecord, StoreError> {
        let txn = self.begin_write().await?;
        let scope = write.scope;
        let result = register(&txn, write).await;
        let record = finish_write(txn, result).await?;
        if record.binding.incarnation.get() > 1
            && let Some(signals) = &self.signals
        {
            signals.binding_changed(scope, record.binding.session_id.as_str());
        }
        Ok(record)
    }

    async fn update_session_introduction(
        &self,
        write: IntroductionWrite<'_>,
    ) -> Result<SessionIntroduction, StoreError> {
        let txn = self.begin_write().await?;
        let result = update_introduction(&txn, write).await;
        finish_write(txn, result).await
    }

    async fn close_session(
        &self,
        actor: SessionActor<'_>,
        now_ms: i64,
    ) -> Result<Version, StoreError> {
        let txn = self.begin_write().await?;
        let result = close(&txn, actor, now_ms).await;
        let version = finish_write(txn, result).await?;
        if let Some(signals) = &self.signals {
            signals.binding_changed(actor.scope, actor.binding.session_id.as_str());
        }
        Ok(version)
    }
}

fn version_after(value: i64) -> Result<Version, StoreError> {
    value
        .checked_add(1)
        .and_then(Version::new)
        .ok_or(StoreError::Failure)
}

fn incarnation_after(value: i64) -> Result<Incarnation, StoreError> {
    value
        .checked_add(1)
        .and_then(Incarnation::new)
        .ok_or(StoreError::Failure)
}

fn registration_record(row: &session::Model) -> Result<SessionRegistrationRecord, StoreError> {
    Ok(SessionRegistrationRecord {
        binding: SessionBinding {
            session_id: SessionId::new(row.session_key.clone()),
            incarnation: Incarnation::new(row.incarnation).ok_or(StoreError::Failure)?,
        },
        introduction: row.introduction.clone(),
        introduction_updated_at_ms: row.introduction_updated_at,
        expires_at_ms: row.expires_at,
    })
}

async fn register(
    txn: &DatabaseTransaction,
    write: RegistrationWrite<'_>,
) -> Result<SessionRegistrationRecord, StoreError> {
    use session::Column as C;
    let workspace_id: i64 = workspace::Entity::find()
        .select_only()
        .column(workspace::Column::Id)
        .filter(workspace::Column::WorkspaceKey.eq(write.scope.workspace.as_str()))
        .into_tuple()
        .one(txn)
        .await
        .map_err(db_failure)?
        .ok_or(StoreError::NotFound)?;

    match write.intake {
        RegistrationIntake::New { introduction, machine_name } => {
            let session_key = format!("ses_{}", Uuid::new_v4());
            let capabilities = serde_json::to_value(write.metadata.capabilities.unwrap_or(&[]))
                .map_err(|_| StoreError::Failure)?;
            session::Entity::insert(session::ActiveModel {
                _created_at: Set(write.now_ms),
                _updated_at: Set(write.now_ms),
                _version: Set(1),
                session_key: Set(session_key.clone()),
                principal: Set(write.principal.as_str().to_owned()),
                ref_workspace_id: Set(workspace_id),
                profile: Set(write.scope.profile.clone()),
                host_kind: Set(write.host_kind.to_ascii_uppercase()),
                display_name: Set(write.metadata.display_name.map(str::to_owned)),
                machine_name: Set(machine_name.map(str::to_owned)),
                cwd: Set(write.cwd.map(str::to_owned)),
                capabilities: Set(capabilities),
                incarnation: Set(1),
                status: Set("ONLINE".to_owned()),
                host_status: Set(write.metadata.host_status.map(str::to_ascii_uppercase)),
                last_heartbeat_at: Set(write.now_ms),
                expires_at: Set(write.expires_at_ms),
                resume_secret_digest: Set(Some(write.replacement_digest.as_bytes().to_vec())),
                reconnect_until: Set(Some(write.reconnect_until_ms)),
                introduction: Set(introduction.map(|value| value.as_str().to_owned())),
                introduction_updated_at: Set(introduction.map(|_| write.now_ms)),
                ..Default::default()
            })
            .exec(txn)
            .await
            .map_err(db_failure)?;
            let row = session::Entity::find()
                .filter(C::SessionKey.eq(session_key))
                .one(txn)
                .await
                .map_err(db_failure)?
                .ok_or(StoreError::Failure)?;
            registration_record(&row)
        }
        RegistrationIntake::Resume { session_id, digest } => {
            let row = session::Entity::find()
                .filter(C::SessionKey.eq(session_id.as_str()))
                .filter(C::RefWorkspaceId.eq(workspace_id))
                .filter(C::Profile.eq(write.scope.profile.as_str()))
                .filter(C::Principal.eq(write.principal.as_str()))
                .one(txn)
                .await
                .map_err(db_failure)?
                .ok_or(StoreError::NotFound)?;
            if !matches!(row.status.as_str(), "ONLINE" | "STALE")
                || row
                    .reconnect_until
                    .is_none_or(|deadline| write.now_ms >= deadline)
            {
                return Err(StoreError::ResumeUnavailable);
            }
            if !digest.matches(
                row.resume_secret_digest
                    .as_deref()
                    .ok_or(StoreError::ResumeUnavailable)?,
            ) {
                return Err(StoreError::ResumeSecretMismatch);
            }
            if !row.host_kind.eq_ignore_ascii_case(write.host_kind) {
                return Err(StoreError::InvalidInput);
            }
            let next_incarnation = incarnation_after(row.incarnation)?;
            let next_version = version_after(row._version)?;
            let (display_name, host_status, capabilities) = metadata_values(&row, write.metadata)?;
            let mut update = session::Entity::update_many()
                .filter(C::Id.eq(row.id))
                .filter(C::Version.eq(row._version))
                .filter(C::Incarnation.eq(row.incarnation))
                .col_expr(C::Incarnation, Expr::val(next_incarnation.get()))
                .col_expr(C::Version, Expr::val(next_version.get()))
                .col_expr(C::UpdatedAt, Expr::val(write.now_ms))
                .col_expr(C::Status, Expr::val("ONLINE"))
                .col_expr(C::DisplayName, Expr::val(display_name))
                .col_expr(C::HostStatus, Expr::val(host_status))
                .col_expr(C::Capabilities, Expr::val(capabilities))
                .col_expr(C::LastHeartbeatAt, Expr::val(write.now_ms))
                .col_expr(C::ExpiresAt, Expr::val(write.expires_at_ms))
                .col_expr(
                    C::ReconnectUntil,
                    Expr::val(Some(write.reconnect_until_ms)),
                )
                .col_expr(
                    C::ResumeSecretDigest,
                    Expr::val(Some(write.replacement_digest.as_bytes().to_vec())),
                );
            if let Some(cwd) = write.cwd {
                update = update.col_expr(C::Cwd, Expr::val(cwd));
            }
            let updated = update.exec(txn).await.map_err(db_failure)?;
            if updated.rows_affected != 1 {
                return Err(StoreError::VersionConflict);
            }
            let updated_row = session::Entity::find_by_id(row.id)
                .one(txn)
                .await
                .map_err(db_failure)?
                .ok_or(StoreError::Failure)?;
            registration_record(&updated_row)
        }
    }
}

fn metadata_values(
    row: &session::Model,
    metadata: SessionMetadata<'_>,
) -> Result<(Option<String>, Option<String>, serde_json::Value), StoreError> {
    if let Some(values) = metadata.capabilities {
        validate_capabilities(&row.host_kind.to_ascii_lowercase(), values)
            .map_err(|_| StoreError::InvalidInput)?;
    }
    let capabilities = match metadata.capabilities {
        Some(values) => serde_json::to_value(values).map_err(|_| StoreError::Failure)?,
        None => row.capabilities.clone(),
    };
    Ok((
        metadata
            .display_name
            .map(str::to_owned)
            .or_else(|| row.display_name.clone()),
        metadata
            .host_status
            .map(str::to_ascii_uppercase)
            .or_else(|| row.host_status.clone()),
        capabilities,
    ))
}

async fn active_actor(
    txn: &DatabaseTransaction,
    actor: SessionActor<'_>,
    now_ms: i64,
) -> Result<session::Model, StoreError> {
    let actor_row = super::active_actor_session(txn, actor, now_ms).await?;
    session::Entity::find_by_id(actor_row.id)
        .one(txn)
        .await
        .map_err(db_failure)?
        .ok_or(StoreError::NotFound)
}

pub(super) async fn heartbeat(
    store: &SeaOrmBrokerStore,
    write: SessionHeartbeatWrite<'_>,
) -> Result<Version, StoreError> {
    let txn = store.begin_write().await?;
    let result = async {
        use session::Column as C;
        let row = active_actor(&txn, write.actor, write.heartbeat_at_ms).await?;
        if write
            .expected_version
            .is_some_and(|version| version.get() != row._version)
        {
            return Err(StoreError::VersionConflict);
        }
        let (display_name, host_status, capabilities) = metadata_values(&row, write.metadata)?;
        if row.last_heartbeat_at == write.heartbeat_at_ms
            && row.expires_at == write.expires_at_ms
            && row.reconnect_until == Some(write.reconnect_until_ms)
            && row.display_name == display_name
            && row.host_status == host_status
            && row.capabilities == capabilities
        {
            return Version::new(row._version).ok_or(StoreError::Failure);
        }
        let next = version_after(row._version)?;
        let updated = session::Entity::update_many()
            .filter(C::Id.eq(row.id))
            .filter(C::Incarnation.eq(row.incarnation))
            .filter(C::Version.eq(row._version))
            .col_expr(C::Version, Expr::val(next.get()))
            .col_expr(C::UpdatedAt, Expr::val(write.heartbeat_at_ms))
            .col_expr(C::Status, Expr::val("ONLINE"))
            .col_expr(C::DisplayName, Expr::val(display_name))
            .col_expr(C::HostStatus, Expr::val(host_status))
            .col_expr(C::Capabilities, Expr::val(capabilities))
            .col_expr(C::LastHeartbeatAt, Expr::val(write.heartbeat_at_ms))
            .col_expr(C::ExpiresAt, Expr::val(write.expires_at_ms))
            .col_expr(
                C::ReconnectUntil,
                Expr::val(Some(write.reconnect_until_ms)),
            )
            .exec(&txn)
            .await
            .map_err(db_failure)?;
        if updated.rows_affected != 1 {
            return Err(StoreError::VersionConflict);
        }
        Ok(next)
    }
    .await;
    finish_write(txn, result).await
}

#[derive(FromQueryResult)]
struct HistoryRow {
    previous_introduction: String,
    introduction: String,
    changed_at: i64,
}

async fn introduction_history(
    txn: &DatabaseTransaction,
    id: i64,
) -> Result<Vec<IntroductionChange>, StoreError> {
    let backend = txn.get_database_backend();
    let sql = match backend {
        DatabaseBackend::Postgres => {
            "SELECT previous_introduction, introduction, changed_at FROM session_introduction_history WHERE ref_session_id = $1 ORDER BY id DESC LIMIT 3"
        }
        _ => {
            "SELECT previous_introduction, introduction, changed_at FROM session_introduction_history WHERE ref_session_id = ? ORDER BY id DESC LIMIT 3"
        }
    };
    let rows =
        HistoryRow::find_by_statement(Statement::from_sql_and_values(backend, sql, [id.into()]))
            .all(txn)
            .await
            .map_err(db_failure)?;
    Ok(rows
        .into_iter()
        .map(|row| IntroductionChange {
            previous_introduction: row.previous_introduction,
            introduction: row.introduction,
            changed_at_ms: row.changed_at,
        })
        .collect())
}

async fn update_introduction(
    txn: &DatabaseTransaction,
    write: IntroductionWrite<'_>,
) -> Result<SessionIntroduction, StoreError> {
    use session::Column as C;
    let row = active_actor(txn, write.actor, write.now_ms).await?;
    let value = write.introduction.as_str();
    let updated_at = if row.introduction.as_deref() == Some(value) {
        row.introduction_updated_at.ok_or(StoreError::Failure)?
    } else {
        let next = version_after(row._version)?;
        let updated = session::Entity::update_many()
            .filter(C::Id.eq(row.id))
            .filter(C::Incarnation.eq(row.incarnation))
            .filter(C::Version.eq(row._version))
            .col_expr(C::Introduction, Expr::val(Some(value.to_owned())))
            .col_expr(
                C::IntroductionUpdatedAt,
                Expr::val(Some(write.now_ms)),
            )
            .col_expr(C::UpdatedAt, Expr::val(write.now_ms))
            .col_expr(C::Version, Expr::val(next.get()))
            .exec(txn)
            .await
            .map_err(db_failure)?;
        if updated.rows_affected != 1 {
            return Err(StoreError::VersionConflict);
        }
        if let Some(previous) = row.introduction {
            let backend = txn.get_database_backend();
            let insert = match backend {
                DatabaseBackend::Postgres => {
                    "INSERT INTO session_introduction_history (ref_session_id, previous_introduction, introduction, changed_at) VALUES ($1, $2, $3, $4)"
                }
                _ => {
                    "INSERT INTO session_introduction_history (ref_session_id, previous_introduction, introduction, changed_at) VALUES (?, ?, ?, ?)"
                }
            };
            let prune = match backend {
                DatabaseBackend::Postgres => {
                    "DELETE FROM session_introduction_history WHERE ref_session_id = $1 AND id NOT IN (SELECT id FROM session_introduction_history WHERE ref_session_id = $2 ORDER BY id DESC LIMIT 10)"
                }
                _ => {
                    "DELETE FROM session_introduction_history WHERE ref_session_id = ? AND id NOT IN (SELECT id FROM session_introduction_history WHERE ref_session_id = ? ORDER BY id DESC LIMIT 10)"
                }
            };
            txn.execute_raw(Statement::from_sql_and_values(
                backend,
                insert,
                [
                    row.id.into(),
                    previous.into(),
                    value.to_owned().into(),
                    write.now_ms.into(),
                ],
            ))
            .await
            .map_err(db_failure)?;
            txn.execute_raw(Statement::from_sql_and_values(
                backend,
                prune,
                [row.id.into(), row.id.into()],
            ))
            .await
            .map_err(db_failure)?;
        }
        write.now_ms
    };
    let history = introduction_history(txn, row.id).await?;
    Ok(SessionIntroduction {
        session_id: write.actor.binding.session_id.clone(),
        introduction: value.to_owned(),
        introduction_updated_at_ms: updated_at,
        introduction_history: history,
    })
}

async fn close(
    txn: &DatabaseTransaction,
    actor: SessionActor<'_>,
    now_ms: i64,
) -> Result<Version, StoreError> {
    use session::Column as C;
    let row = active_actor(txn, actor, now_ms).await?;
    let next = version_after(row._version)?;
    let updated = session::Entity::update_many()
        .filter(C::Id.eq(row.id))
        .filter(C::Incarnation.eq(row.incarnation))
        .filter(C::Version.eq(row._version))
        .col_expr(C::Status, Expr::val("ENDED"))
        .col_expr(C::ResumeSecretDigest, Expr::val(None::<Vec<u8>>))
        .col_expr(C::ReconnectUntil, Expr::val(None::<i64>))
        .col_expr(C::UpdatedAt, Expr::val(now_ms))
        .col_expr(C::Version, Expr::val(next.get()))
        .exec(txn)
        .await
        .map_err(db_failure)?;
    if updated.rows_affected != 1 {
        return Err(StoreError::VersionConflict);
    }
    Ok(next)
}
