use mayhem_broker::{
    SessionId, StoreError,
    session_query::{
        CwdFilter, DiscoveredSession, INTRODUCTION_HISTORY_LIMIT, SESSION_PAGE_SIZE, SessionPage,
        SessionQuery, SessionQueryRows, SessionQueryStore, SessionVisibility,
    },
    sessions::IntroductionChange,
};
use sea_orm::{ConnectionTrait, DatabaseBackend, Statement, Value};
use serde_json::{Value as JsonValue, json};

use crate::storage::SeaOrmBrokerStore;

impl SessionQueryStore for SeaOrmBrokerStore {
    async fn read_session_page(
        &self,
        query: SessionQuery<'_>,
    ) -> Result<Option<SessionQueryRows>, StoreError> {
        let txn = self.begin_read().await?;
        let backend = txn.get_database_backend();
        let mut current_cwd = None;
        if let Some(actor) = query.actor {
            if actor.scope != query.scope {
                return Err(StoreError::NotFound);
            }
            let row = txn
                .query_one_raw(Statement::from_sql_and_values(
                    backend,
                    match backend {
                        DatabaseBackend::Postgres => "SELECT s.incarnation, s.status, s.expires_at, s.cwd FROM sessions s JOIN workspace w ON w.id = s.ref_workspace_id WHERE w.workspace_key = $1 AND s.profile = $2 AND s.principal = $3 AND s.session_key = $4",
                        _ => "SELECT s.incarnation, s.status, s.expires_at, s.cwd FROM sessions s JOIN workspace w ON w.id = s.ref_workspace_id WHERE w.workspace_key = ? AND s.profile = ? AND s.principal = ? AND s.session_key = ?",
                    },
                    vec![
                        actor.scope.workspace.as_str().to_owned().into(),
                        actor.scope.profile.clone().into(),
                        actor.principal.as_str().to_owned().into(),
                        actor.binding.session_id.as_str().to_owned().into(),
                    ],
                ))
                .await
                .map_err(|_| StoreError::Failure)?
                .ok_or(StoreError::NotFound)?;
            let incarnation: i64 = row
                .try_get("", "incarnation")
                .map_err(|_| StoreError::Failure)?;
            if incarnation != actor.binding.incarnation.get() {
                return Err(StoreError::StaleIncarnation);
            }
            let status: String = row.try_get("", "status").map_err(|_| StoreError::Failure)?;
            let expires_at: i64 = row
                .try_get("", "expires_at")
                .map_err(|_| StoreError::Failure)?;
            if status != "ONLINE" || expires_at <= query.now_ms {
                return Err(StoreError::InactiveSession);
            }
            if matches!(query.filters.cwd, CwdFilter::Current) {
                current_cwd = row
                    .try_get::<Option<String>>("", "cwd")
                    .map_err(|_| StoreError::Failure)?;
            }
        }
        let mut conditions = vec![
            format!("w.workspace_key = {}", placeholder(backend, 1)),
            format!("s.profile = {}", placeholder(backend, 2)),
        ];
        let mut values: Vec<Value> = vec![
            query.scope.workspace.as_str().to_owned().into(),
            query.scope.profile.clone().into(),
        ];
        if query.filters.active_only {
            values.push(query.now_ms.into());
            conditions.push(format!(
                "s.status = 'ONLINE' AND s.expires_at > {}",
                placeholder(backend, values.len())
            ));
        }
        if let SessionVisibility::Only(ids) = query.visibility {
            let keys: Vec<_> = ids.into_iter().map(SessionId::as_str).collect();
            values.push(json!(keys).to_string().into());
            let param = placeholder(backend, values.len());
            conditions.push(if backend == DatabaseBackend::Postgres {
                format!("s.session_key IN (SELECT json_array_elements_text({param}::text::json))")
            } else {
                format!("s.session_key IN (SELECT value FROM json_each({param}))")
            });
        }
        if let Some(exclude) = query.actor.map(|actor| &actor.binding.session_id) {
            values.push(exclude.as_str().to_owned().into());
            conditions.push(format!(
                "s.session_key <> {}",
                placeholder(backend, values.len())
            ));
        }
        let cwd = match query.filters.cwd {
            CwdFilter::Any => None,
            CwdFilter::Exact(cwd) => Some(cwd.to_owned()),
            CwdFilter::Current => Some(current_cwd.ok_or(StoreError::InvalidInput)?),
        };
        for (column, value) in [
            ("machine_name", query.filters.machine_name.map(str::to_owned)),
            ("cwd", cwd),
        ] {
            if let Some(value) = value {
                values.push(value.into());
                conditions.push(format!(
                    "s.{column} = {}",
                    placeholder(backend, values.len())
                ));
            }
        }
        let result = read_page(
            &txn,
            query.after,
            query.page_size.min(SESSION_PAGE_SIZE),
            &conditions.join(" AND "),
            values,
        )
        .await?;
        txn.commit().await.map_err(|_| StoreError::Failure)?;
        Ok(result)
    }
}

fn placeholder(backend: DatabaseBackend, index: usize) -> String {
    if backend == DatabaseBackend::Postgres {
        format!("${index}")
    } else {
        "?".to_owned()
    }
}

async fn read_page(
    txn: &sea_orm::DatabaseTransaction,
    after: Option<&str>,
    page_size: usize,
    predicate: &str,
    values: Vec<Value>,
) -> Result<Option<SessionQueryRows>, StoreError> {
    let backend = txn.get_database_backend();
    let from = " FROM sessions s JOIN workspace w ON w.id = s.ref_workspace_id WHERE ";
    let anchor = if let Some(cursor) = after {
        let mut params = values.clone();
        params.push(cursor.to_owned().into());
        let sql = format!(
            "SELECT s.id{from}{predicate} AND s.session_key = {}",
            placeholder(backend, params.len())
        );
        let row = txn
            .query_one_raw(Statement::from_sql_and_values(backend, sql, params))
            .await
            .map_err(|_| StoreError::Failure)?;
        match row {
            Some(row) => Some(
                row.try_get::<i64>("", "id")
                    .map_err(|_| StoreError::Failure)?,
            ),
            None => return Ok(None),
        }
    } else {
        None
    };

    let mut params = values;
    let mut sql = format!(
        "SELECT s.id, s.session_key, s.machine_name, s.cwd, s.introduction, s.introduction_updated_at{from}{predicate}"
    );
    if let Some(id) = anchor {
        params.push(id.into());
        sql.push_str(&format!(
            " AND s.id > {}",
            placeholder(backend, params.len())
        ));
    }
    params.push(((page_size + 1) as i64).into());
    sql.push_str(&format!(
        " ORDER BY s.id ASC LIMIT {}",
        placeholder(backend, params.len())
    ));
    let rows = txn
        .query_all_raw(Statement::from_sql_and_values(backend, sql, params))
        .await
        .map_err(|_| StoreError::Failure)?;
    let has_more = rows.len() > page_size;
    let mut items = Vec::with_capacity(rows.len().min(page_size));
    let mut history_ids = Vec::new();
    for row in rows.into_iter().take(page_size) {
        let id: i64 = row.try_get("", "id").map_err(|_| StoreError::Failure)?;
        let introduction: Option<String> = row
            .try_get("", "introduction")
            .map_err(|_| StoreError::Failure)?;
        if introduction.is_some() {
            history_ids.push((id, items.len()));
        }
        items.push(DiscoveredSession {
            session_id: SessionId::new(
                row.try_get::<String>("", "session_key")
                    .map_err(|_| StoreError::Failure)?,
            ),
            machine_name: row.try_get("", "machine_name").map_err(|_| StoreError::Failure)?,
            cwd: row.try_get("", "cwd").map_err(|_| StoreError::Failure)?,
            introduction,
            introduction_updated_at_ms: row
                .try_get("", "introduction_updated_at")
                .map_err(|_| StoreError::Failure)?,
            introduction_history: Vec::new(),
        });
    }
    if !history_ids.is_empty() {
        // Each subquery uses the (ref_session_id, id) index and stops after three rows.
        let mut subqueries = Vec::with_capacity(history_ids.len());
        let mut params = Vec::with_capacity(history_ids.len() * 2);
        for (id, _) in &history_ids {
            params.push((*id).into());
            let id_param = placeholder(backend, params.len());
            params.push((INTRODUCTION_HISTORY_LIMIT as i64).into());
            let limit_param = placeholder(backend, params.len());
            subqueries.push(format!("SELECT * FROM (SELECT ref_session_id, id, previous_introduction, introduction, changed_at FROM session_introduction_history WHERE ref_session_id = {id_param} ORDER BY id DESC LIMIT {limit_param}) AS history"));
        }
        let mut sql = subqueries.join(" UNION ALL ");
        sql.push_str(" ORDER BY ref_session_id ASC, id DESC");
        let rows = txn
            .query_all_raw(Statement::from_sql_and_values(backend, sql, params))
            .await
            .map_err(|_| StoreError::Failure)?;
        let indices: std::collections::HashMap<_, _> = history_ids.into_iter().collect();
        for row in rows {
            let id: i64 = row
                .try_get("", "ref_session_id")
                .map_err(|_| StoreError::Failure)?;
            let index = *indices.get(&id).ok_or(StoreError::Failure)?;
            items[index].introduction_history.push(IntroductionChange {
                previous_introduction: row
                    .try_get("", "previous_introduction")
                    .map_err(|_| StoreError::Failure)?,
                introduction: row
                    .try_get("", "introduction")
                    .map_err(|_| StoreError::Failure)?,
                changed_at_ms: row
                    .try_get("", "changed_at")
                    .map_err(|_| StoreError::Failure)?,
            });
        }
    }
    Ok(Some(SessionQueryRows { items, has_more }))
}

pub fn session_page_json(page: SessionPage) -> JsonValue {
    json!({
        "items": page.items.into_iter().map(|session| json!({
            "session_id": session.session_id.as_str(),
            "machine_name": session.machine_name,
            "cwd": session.cwd,
            "introduction": session.introduction,
            "introduction_updated_at_ms": session.introduction_updated_at_ms,
            "introduction_history": session.introduction_history.into_iter().map(|change| json!({
                "previous_introduction": change.previous_introduction,
                "introduction": change.introduction,
                "changed_at_ms": change.changed_at_ms,
            })).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
        "next_cursor": page.next_cursor,
        "has_more": page.has_more,
    })
}
