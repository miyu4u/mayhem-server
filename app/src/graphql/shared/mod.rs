//! 인증된 호출자의 범위에서 공개 세션 소개만 읽고 변경한다.

use std::{
    sync::{Arc, OnceLock},
    time::{SystemTime, UNIX_EPOCH},
};

use async_graphql::{
    Context, EmptySubscription, InputObject, Object, Result, Schema, StringNumber,
};
use mayhem_broker::{
    Broker, BrokerError, Incarnation, SessionId, WorkspaceKey,
    caller::{CallerContext, Grant, Scope, SessionBinding, SessionMutation},
    session_query::{SESSION_PAGE_SIZE, SessionPage},
};

use crate::{auth::AuthenticatedCaller, storage::SeaOrmBrokerStore};

mod error;
mod projection;

use error::public_error;
use projection::{SharedSession, SharedSessionPage};

pub type SharedSchema = Schema<SharedQuery, SharedMutation, EmptySubscription>;

pub fn schema(broker: Arc<OnceLock<Broker<SeaOrmBrokerStore>>>) -> SharedSchema {
    Schema::build(SharedQuery, SharedMutation, EmptySubscription)
        .data(broker)
        .limit_depth(12)
        .limit_complexity(1024)
        .finish()
}

#[derive(InputObject)]
struct ScopeInput {
    /// 작업 공간의 공개 키.
    workspace: String,
    /// 이 작업 공간에서 사용할 프로필.
    profile: String,
}

impl ScopeInput {
    fn into_scope(self) -> Result<Scope> {
        nonblank(&self.workspace)?;
        nonblank(&self.profile)?;
        Ok(Scope {
            workspace: WorkspaceKey::new(self.workspace),
            profile: self.profile,
        })
    }
}

fn nonblank(value: &str) -> Result<()> {
    if value.trim().is_empty() {
        Err(public_error(BrokerError::InvalidInput))
    } else {
        Ok(())
    }
}

fn authenticated<'a>(ctx: &Context<'a>) -> Result<&'a AuthenticatedCaller> {
    ctx.data_opt::<Arc<AuthenticatedCaller>>()
        .map(Arc::as_ref)
        .ok_or_else(|| public_error(BrokerError::GrantDenied))
}

fn broker<'a>(ctx: &Context<'a>) -> Result<&'a Broker<SeaOrmBrokerStore>> {
    ctx.data_opt::<Arc<OnceLock<Broker<SeaOrmBrokerStore>>>>()
        .and_then(|slot| slot.get())
        .ok_or_else(error::unavailable)
}

fn now_ms() -> Result<i64> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| error::unavailable())?;
    i64::try_from(elapsed.as_millis()).map_err(|_| error::unavailable())
}

async fn read_sessions(
    ctx: &Context<'_>,
    scope: ScopeInput,
    target: Option<&str>,
    cursor: Option<&str>,
) -> Result<SessionPage> {
    let authenticated = authenticated(ctx)?;
    let scope = scope.into_scope()?;
    let grants = authenticated.shared_session_read_grants(&scope, target);
    if grants.is_empty() {
        return Err(public_error(BrokerError::GrantDenied));
    }
    let caller = CallerContext {
        principal: authenticated.principal().clone(),
        scope,
        grants,
        session: None,
    };
    broker(ctx)?
        .list_sessions(&caller, &caller.scope, cursor, now_ms()?)
        .await
        .map_err(public_error)
}

pub struct SharedQuery;

#[Object]
impl SharedQuery {
    /// 권한이 있는 세션의 공개 소개를 조회한다. 해당 범위에 세션이 없으면 null이다.
    #[graphql(complexity = "32 + child_complexity")]
    async fn session(
        &self,
        ctx: &Context<'_>,
        scope: ScopeInput,
        session_id: String,
    ) -> Result<Option<SharedSession>> {
        nonblank(&session_id)?;
        let page = read_sessions(ctx, scope, Some(&session_id), None).await?;
        Ok(page.items.into_iter().next().map(SharedSession::from))
    }

    /// 읽을 수 있는 세션만 공개 키 커서로 나누어 조회한다.
    #[graphql(complexity = "SESSION_PAGE_SIZE * (1 + child_complexity)")]
    async fn sessions(
        &self,
        ctx: &Context<'_>,
        scope: ScopeInput,
        cursor: Option<String>,
    ) -> Result<SharedSessionPage> {
        read_sessions(ctx, scope, None, cursor.as_deref())
            .await
            .map(SharedSessionPage::from)
    }
}

pub struct SharedMutation;

#[Object]
impl SharedMutation {
    /// 현재 주체가 소유한 활성 세션의 소개를 변경한다.
    #[graphql(complexity = "32 + child_complexity")]
    async fn update_session_introduction(
        &self,
        ctx: &Context<'_>,
        scope: ScopeInput,
        session_id: String,
        incarnation: StringNumber<i64>,
        introduction: String,
    ) -> Result<SharedSession> {
        let authenticated = authenticated(ctx)?;
        let scope = scope.into_scope()?;
        nonblank(&session_id)?;
        if !authenticated.can_update_shared_introduction(&scope, &session_id) {
            return Err(public_error(BrokerError::GrantDenied));
        }
        let incarnation = Incarnation::new(incarnation.0)
            .ok_or_else(|| public_error(BrokerError::InvalidInput))?;
        let caller = CallerContext {
            principal: authenticated.principal().clone(),
            scope,
            grants: vec![Grant::MutateSession(SessionMutation::UpdateIntroduction)],
            session: Some(SessionBinding {
                session_id: SessionId::new(session_id),
                incarnation,
            }),
        };
        broker(ctx)?
            .update_session_introduction(&caller, &caller.scope, &introduction, now_ms()?)
            .await
            .map(SharedSession::from)
            .map_err(public_error)
    }
}
