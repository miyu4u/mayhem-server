use crate::{BrokerError, Incarnation, PrincipalId, SessionId, WorkspaceKey};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Scope {
    pub workspace: WorkspaceKey,
    pub profile: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionBinding {
    pub session_id: SessionId,
    pub incarnation: Incarnation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionMutation {
    UpdateIntroduction,
    Heartbeat,
    Close,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Grant {
    /// 현재 workspace/profile의 모든 직접 메시지 수신 세션.
    SendDirect,
    /// 현재 workspace/profile의 지정 수신 세션.
    SendDirectTo(SessionId),
    /// 현재 workspace/profile의 모든 상대 세션 조회.
    ReadSessions,
    /// 현재 workspace/profile의 지정 상대 세션 조회.
    ReadSession(SessionId),
    ReadInbox,
    ReadMessageStatus,
    /// 현재 수신 세션에 귀속된 전달에 대해서만 관측한 단계를 보고한다.
    AcknowledgeReceipt,
    RegisterSession,
    MutateSession(SessionMutation),
    Rpc(crate::rpc::RpcGrant),
    /// Core가 요청 키에 대한 정책을 확인한 임대·보호 값 액션.
    Lease(crate::leases::LeaseAction),
    Topic(crate::topics::TopicGrant),
}

/// Core 인증 계층이 확인한 하나의 workspace/profile과 그 범위의 권한.
/// 세션 바인딩이 필요한 명령은 이 문맥의 확인된 세션을 사용한다.
#[derive(Debug)]
pub struct CallerContext {
    pub principal: PrincipalId,
    pub scope: Scope,
    pub grants: Vec<Grant>,
    pub session: Option<SessionBinding>,
}

/// 저장 시 현재 세대와 소유권을 확인하는 데 필요한 인증 정보.
#[derive(Clone, Copy, Debug)]
pub struct SessionActor<'a> {
    pub principal: &'a PrincipalId,
    pub scope: &'a Scope,
    pub binding: &'a SessionBinding,
}

impl CallerContext {
    pub(crate) fn authorize_query(
        &self,
        scope: &Scope,
        grant: Grant,
    ) -> Result<SessionActor<'_>, BrokerError> {
        self.require_scope(scope)?;
        if !self.grants.contains(&grant) {
            return Err(BrokerError::GrantDenied);
        }
        self.session_actor()
    }

    pub(crate) fn authorize_receipt(&self, scope: &Scope) -> Result<SessionActor<'_>, BrokerError> {
        self.require_scope(scope)?;
        if !self.grants.contains(&Grant::AcknowledgeReceipt) {
            return Err(BrokerError::GrantDenied);
        }
        self.session_actor()
    }

    pub(crate) fn authorize_session_registration(&self, scope: &Scope) -> Result<(), BrokerError> {
        self.require_scope(scope)?;
        if !self.grants.contains(&Grant::RegisterSession) {
            return Err(BrokerError::GrantDenied);
        }
        if self.session.is_some() {
            return Err(BrokerError::InvalidInput);
        }
        Ok(())
    }

    pub fn authorize_session_mutation(
        &self,
        scope: &Scope,
        mutation: SessionMutation,
    ) -> Result<SessionActor<'_>, BrokerError> {
        self.require_scope(scope)?;
        if !self.grants.contains(&Grant::MutateSession(mutation)) {
            return Err(BrokerError::GrantDenied);
        }
        self.session_actor()
    }

    pub(crate) fn authorize_direct(
        &self,
        scope: &Scope,
        recipient: &SessionId,
    ) -> Result<SessionActor<'_>, BrokerError> {
        self.require_scope(scope)?;
        if !self.grants.iter().any(|grant| match grant {
            Grant::SendDirect => true,
            Grant::SendDirectTo(session_id) => session_id == recipient,
            _ => false,
        }) {
            return Err(BrokerError::GrantDenied);
        }
        self.session_actor()
    }

    pub(crate) fn require_scope(&self, scope: &Scope) -> Result<(), BrokerError> {
        if scope == &self.scope {
            Ok(())
        } else {
            Err(BrokerError::ScopeDenied)
        }
    }

    pub(crate) fn session_actor(&self) -> Result<SessionActor<'_>, BrokerError> {
        let binding = self.session.as_ref().ok_or(BrokerError::SessionRequired)?;
        Ok(SessionActor {
            principal: &self.principal,
            scope: &self.scope,
            binding,
        })
    }
}
