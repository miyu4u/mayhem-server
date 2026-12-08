use std::{
    future::Future,
    hash::{DefaultHasher, Hash, Hasher},
};

use crate::{
    Broker, BrokerError, SessionId, StoreError,
    caller::{CallerContext, Grant, Scope, SessionActor},
    sessions::{IntroductionChange, valid_session_cwd},
};

pub const SESSION_PAGE_SIZE: usize = 50;
pub const INTRODUCTION_HISTORY_LIMIT: u64 = 3;
const CURSOR_PREFIX: &str = "sessions:v1:";

#[derive(Debug, PartialEq, Eq)]
pub struct DiscoveredSession {
    pub session_id: SessionId,
    pub machine_name: Option<String>,
    pub cwd: Option<String>,
    pub introduction: Option<String>,
    pub introduction_updated_at_ms: Option<i64>,
    pub introduction_history: Vec<IntroductionChange>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SessionPage {
    pub items: Vec<DiscoveredSession>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

#[derive(Debug, Hash)]
pub enum SessionVisibility<'a> {
    All,
    Only(Vec<&'a SessionId>),
}

impl<'a> SessionVisibility<'a> {
    pub(crate) fn for_caller(caller: &'a CallerContext) -> Result<Self, BrokerError> {
        if caller.grants.contains(&Grant::ReadSessions) {
            return Ok(Self::All);
        }
        let mut targets: Vec<_> = caller
            .grants
            .iter()
            .filter_map(|grant| match grant {
                Grant::ReadSession(session_id) => Some(session_id),
                _ => None,
            })
            .collect();
        if targets.is_empty() {
            return Err(BrokerError::GrantDenied);
        }
        targets.sort_unstable_by(|a, b| a.as_str().cmp(b.as_str()));
        targets.dedup();
        Ok(Self::Only(targets))
    }
}

#[derive(Clone, Copy, Debug, Default, Hash)]
pub enum CwdFilter<'a> {
    #[default]
    Any,
    Exact(&'a str),
    Current,
}

#[derive(Clone, Copy, Debug, Default, Hash)]
pub struct SessionFilters<'a> {
    pub machine_name: Option<&'a str>,
    pub cwd: CwdFilter<'a>,
    pub active_only: bool,
}

#[derive(Debug)]
pub struct SessionQuery<'a> {
    pub scope: &'a Scope,
    pub visibility: SessionVisibility<'a>,
    pub actor: Option<SessionActor<'a>>,
    pub now_ms: i64,
    pub after: Option<&'a str>,
    pub page_size: usize,
    pub filters: SessionFilters<'a>,
}

pub struct SessionQueryRows {
    pub items: Vec<DiscoveredSession>,
    pub has_more: bool,
}

pub trait SessionQueryStore: Send + Sync {
    /// scope·권한·자기 제외·활성 상태·메타데이터 조건을 적용한 뒤 세션을 삽입 순서로 읽는다.
    /// `after`에 해당하는 공개 키가 이 조건에서 보이지 않으면 `None`이다.
    /// `has_more`는 같은 조건을 만족하는 후속 행이 있을 때만 참이다.
    /// 실제 페이지의 세션마다 최신 변경을 이력 id 내림차순으로 최대 3개 읽는다.
    fn read_session_page(
        &self,
        query: SessionQuery<'_>,
    ) -> impl Future<Output = Result<Option<SessionQueryRows>, StoreError>> + Send;
}

impl<S: SessionQueryStore> Broker<S> {
    pub async fn list_sessions(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        cursor: Option<&str>,
        now_ms: i64,
    ) -> Result<SessionPage, BrokerError> {
        self.list_sessions_filtered(caller, scope, SessionFilters::default(), cursor, now_ms)
            .await
    }

    pub async fn list_sessions_filtered(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        filters: SessionFilters<'_>,
        cursor: Option<&str>,
        now_ms: i64,
    ) -> Result<SessionPage, BrokerError> {
        if scope != &caller.scope {
            return Err(BrokerError::ScopeDenied);
        }

        let visibility = SessionVisibility::for_caller(caller)?;

        let actor = caller.session.as_ref().map(|binding| SessionActor {
            principal: &caller.principal,
            scope: &caller.scope,
            binding,
        });
        if (matches!(filters.cwd, CwdFilter::Current) && actor.is_none())
            || matches!(filters.cwd, CwdFilter::Exact(cwd) if !valid_session_cwd(cwd))
            || filters.machine_name.is_some_and(|name| name.chars().any(char::is_control))
        {
            return Err(BrokerError::InvalidInput);
        }
        let exclude = actor.map(|actor| &actor.binding.session_id);
        let mut fingerprint = DefaultHasher::new();
        (&caller.principal, scope, &visibility, exclude).hash(&mut fingerprint);
        if filters.active_only
            || filters.machine_name.is_some()
            || !matches!(filters.cwd, CwdFilter::Any)
        {
            filters.hash(&mut fingerprint);
        }
        if matches!(filters.cwd, CwdFilter::Current) {
            // The registered cwd can only change when this incarnation ends.
            actor.map(|actor| actor.binding.incarnation.get()).hash(&mut fingerprint);
        }
        let cursor_prefix = format!("{CURSOR_PREFIX}{:016x}:", fingerprint.finish());

        // 조회 조건 지문은 이전 페이지의 재사용 조건을 검사한다. 커서를 권한
        // 근거로 사용하지 않으며 저장소에서 현재 조회 집합으로 위치를 다시 제한한다.
        let after = cursor
            .map(|cursor| {
                cursor
                    .strip_prefix(cursor_prefix.as_str())
                    .filter(|key| !key.is_empty())
                    .ok_or(BrokerError::CursorExpired)
            })
            .transpose()?;
        let SessionQueryRows { items, has_more } = self
            .store
            .read_session_page(SessionQuery {
                scope: &caller.scope,
                visibility,
                actor,
                now_ms,
                after,
                page_size: SESSION_PAGE_SIZE,
                filters,
            })
            .await?
            .ok_or(BrokerError::CursorExpired)?;
        let next_cursor = if has_more {
            let last = items.last().ok_or(StoreError::Failure)?;
            Some(format!("{cursor_prefix}{}", last.session_id.as_str()))
        } else {
            None
        };
        Ok(SessionPage {
            items,
            next_cursor,
            has_more,
        })
    }
}

#[cfg(test)]
#[path = "session_query.spec.rs"]
mod spec;
