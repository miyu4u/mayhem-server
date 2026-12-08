use mayhem_broker::{
    SessionId, StoreError,
    announce::{
        AnnounceEvent, AnnounceQuery, AnnounceRows, AnnounceSession, AnnounceStore, ChangeRows,
        SnapshotPosition,
    },
    caller::Scope,
    session_query::SessionVisibility,
};
use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseTransaction, QueryResult, Statement, Value,
};

use super::{SeaOrmBrokerStore, active_actor_session, db_failure, finish_write};

impl AnnounceStore for SeaOrmBrokerStore {
    async fn announce_cursor_key(&self) -> Result<[u8; 32], StoreError> {
        let row = self
            .database
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT secret FROM announce_cursor_key WHERE id = 1",
            ))
            .await
            .map_err(db_failure)?
            .ok_or(StoreError::Failure)?;
        row.try_get::<Vec<u8>>("", "secret")
            .map_err(db_failure)?
            .try_into()
            .map_err(|_| StoreError::Failure)
    }

    async fn read_announce_snapshot(
        &self,
        query: AnnounceQuery<'_>,
        position: Option<SnapshotPosition>,
    ) -> Result<Option<AnnounceRows>, StoreError> {
        let txn = self.begin_write().await?;
        let result = async {
            let view = View::prepare(&txn, query).await?;
            if position.is_some_and(|p| p.sequence != view.sequence) {
                return Ok(None);
            }
            view.snapshot(&txn, position.map_or(0, |p| p.after_id))
                .await
                .map(Some)
        }
        .await;
        finish_write(txn, result).await
    }

    async fn read_announce_changes(
        &self,
        query: AnnounceQuery<'_>,
        after: Option<i64>,
    ) -> Result<Option<ChangeRows>, StoreError> {
        let txn = self.begin_write().await?;
        let result = async {
            let view = View::prepare(&txn, query).await?;
            match after {
                Some(after) if after > view.sequence => Ok(None),
                Some(after) if after >= view.floor => view.changes(&txn, after).await.map(Some),
                _ => Ok(Some(ChangeRows::Resync(view.snapshot(&txn, 0).await?))),
            }
        }
        .await;
        finish_write(txn, result).await
    }
}

const SESSION_SCOPE: &str = "ref_workspace_id = (SELECT id FROM workspace WHERE workspace_key = ?)
    AND profile = ?";
const EVENT_SCOPE: &str = "workspace_key = ? AND profile = ?";
const PROJECTION: &str = "session_key, incarnation, host_kind, host_status, status, display_name,
    capabilities, introduction, introduction_updated_at, last_heartbeat_at, expires_at";

struct View<'a> {
    scope: &'a Scope,
    limit: usize,
    filter: String,
    params: Vec<Value>,
    sequence: i64,
    floor: i64,
}

impl<'a> View<'a> {
    async fn prepare(
        txn: &DatabaseTransaction,
        query: AnnounceQuery<'a>,
    ) -> Result<Self, StoreError> {
        if let Some(actor) = query.actor {
            if actor.scope != query.scope {
                return Err(StoreError::NotFound);
            }
            active_actor_session(txn, actor, query.now_ms).await?;
        }

        let mut filter = String::new();
        let scope_params = || {
            [
                Value::from(query.scope.workspace.as_str().to_owned()),
                Value::from(query.scope.profile.clone()),
            ]
        };
        let mut params = Vec::from(scope_params());
        if let SessionVisibility::Only(ids) = query.visibility {
            filter.push_str(" AND session_key IN (SELECT value FROM json_each(?))");
            let keys = ids.into_iter().map(SessionId::as_str).collect::<Vec<_>>();
            params.push(
                serde_json::to_string(&keys)
                    .map_err(|_| StoreError::Failure)?
                    .into(),
            );
        }
        if let Some(actor) = query.actor {
            filter.push_str(" AND session_key <> ?");
            params.push(actor.binding.session_id.as_str().to_owned().into());
        }

        // 허용된 범위와 현재 바인딩을 확인한 뒤, 이 조회에서 보이는 행만 조정한다.
        // 만료 시각과 재개 기한은 연장하지 않는다. 상태 변경과 이벤트 추가는 원자적이다.
        let mut sweep = params.clone();
        sweep.push(query.now_ms.into());
        let sql = format!(
            "UPDATE sessions SET status = 'STALE', _updated_at = MAX(_updated_at, expires_at),
                _version = _version + 1
             WHERE {SESSION_SCOPE}{filter} AND status = 'ONLINE' AND expires_at <= ?"
        );
        txn.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            sql,
            sweep,
        ))
        .await
        .map_err(db_failure)?;

        // 마지막 이벤트까지 지워져도 이 범위의 기준 순번은 후퇴하지 않는다.
        let sql = format!(
            "SELECT COALESCE((SELECT MAX(sequence) FROM announce_events WHERE {EVENT_SCOPE}), 0) AS head,
                    COALESCE((SELECT sequence FROM announce_floors WHERE {EVENT_SCOPE}), 0) AS floor"
        );
        let row = txn
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                sql,
                scope_params().into_iter().chain(scope_params()),
            ))
            .await
            .map_err(db_failure)?
            .ok_or(StoreError::Failure)?;
        let head: i64 = row.try_get("", "head").map_err(db_failure)?;
        let floor: i64 = row.try_get("", "floor").map_err(db_failure)?;
        Ok(Self {
            scope: query.scope,
            limit: query.limit,
            filter,
            params,
            sequence: head.max(floor),
            floor,
        })
    }

    async fn snapshot(
        self,
        txn: &DatabaseTransaction,
        after: i64,
    ) -> Result<AnnounceRows, StoreError> {
        let mut params = self.params;
        params.extend([Value::from(after), Value::from(self.limit as i64 + 1)]);
        let sql = format!(
            "SELECT id, {PROJECTION} FROM sessions WHERE {SESSION_SCOPE}{} AND id > ?
             ORDER BY id LIMIT ?",
            self.filter
        );
        let rows = txn
            .query_all_raw(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                sql,
                params,
            ))
            .await
            .map_err(db_failure)?;
        let next_after_id = if rows.len() > self.limit {
            Some(rows[self.limit - 1].try_get("", "id").map_err(db_failure)?)
        } else {
            None
        };
        let items = rows
            .into_iter()
            .take(self.limit)
            .map(|row| session(&row, self.scope))
            .collect::<Result<_, _>>()?;
        Ok(AnnounceRows {
            sequence: self.sequence,
            items,
            next_after_id,
        })
    }

    async fn changes(
        self,
        txn: &DatabaseTransaction,
        after: i64,
    ) -> Result<ChangeRows, StoreError> {
        let mut params = self.params;
        params.extend([Value::from(after), Value::from(self.limit as i64 + 1)]);
        let sql = format!(
            "SELECT sequence, kind, observed_at_ms, {PROJECTION}
             FROM announce_events WHERE {EVENT_SCOPE}{} AND sequence > ?
             ORDER BY sequence LIMIT ?",
            self.filter
        );
        let rows = txn
            .query_all_raw(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                sql,
                params,
            ))
            .await
            .map_err(db_failure)?;
        let has_more = rows.len() > self.limit;
        let through = if has_more {
            rows[self.limit - 1]
                .try_get("", "sequence")
                .map_err(db_failure)?
        } else {
            // 필터가 숨긴 마지막 이벤트도 건너뛰어 빈 마지막 페이지를 반복하지 않는다.
            self.sequence
        };
        let events = rows
            .into_iter()
            .take(self.limit)
            .map(|row| event(&row, self.scope))
            .collect::<Result<_, _>>()?;
        Ok(ChangeRows::Page {
            events,
            through,
            has_more,
        })
    }
}

fn session(row: &QueryResult, scope: &Scope) -> Result<AnnounceSession, StoreError> {
    Ok(AnnounceSession {
        scope: scope.clone(),
        session_id: SessionId::new(
            row.try_get::<String>("", "session_key")
                .map_err(db_failure)?,
        ),
        incarnation: row.try_get("", "incarnation").map_err(db_failure)?,
        host_kind: row.try_get("", "host_kind").map_err(db_failure)?,
        host_status: row.try_get("", "host_status").map_err(db_failure)?,
        status: row.try_get("", "status").map_err(db_failure)?,
        display_name: row.try_get("", "display_name").map_err(db_failure)?,
        capabilities: row.try_get("", "capabilities").map_err(db_failure)?,
        introduction: row.try_get("", "introduction").map_err(db_failure)?,
        introduction_updated_at_ms: row
            .try_get("", "introduction_updated_at")
            .map_err(db_failure)?,
        last_heartbeat_at_ms: row.try_get("", "last_heartbeat_at").map_err(db_failure)?,
        expires_at_ms: row.try_get("", "expires_at").map_err(db_failure)?,
    })
}

fn event(row: &QueryResult, scope: &Scope) -> Result<AnnounceEvent, StoreError> {
    let kind: String = row.try_get("", "kind").map_err(db_failure)?;
    let session = if kind == "removed" {
        None
    } else {
        Some(session(row, scope)?)
    };
    Ok(AnnounceEvent {
        scope: scope.clone(),
        sequence: row.try_get("", "sequence").map_err(db_failure)?,
        observed_at_ms: row.try_get("", "observed_at_ms").map_err(db_failure)?,
        incarnation: row.try_get("", "incarnation").map_err(db_failure)?,
        session_id: SessionId::new(
            row.try_get::<String>("", "session_key")
                .map_err(db_failure)?,
        ),
        kind,
        session,
    })
}
