use std::future::Future;

use crate::{
    PrincipalId, SessionId, StoreError, Version,
    caller::{Scope, SessionActor},
    store::BrokerStore,
};

use super::{
    Introduction, ResumeDigest, SessionIntroduction, SessionMetadata, SessionRegistrationRecord,
};

pub enum RegistrationIntake<'a> {
    New {
        introduction: Option<Introduction<'a>>,
        machine_name: Option<&'a str>,
    },
    Resume {
        session_id: &'a SessionId,
        digest: ResumeDigest,
    },
}

pub struct RegistrationWrite<'a> {
    pub principal: &'a PrincipalId,
    pub scope: &'a Scope,
    pub host_kind: &'a str,
    pub cwd: Option<&'a str>,
    pub metadata: SessionMetadata<'a>,
    pub intake: RegistrationIntake<'a>,
    pub replacement_digest: ResumeDigest,
    pub now_ms: i64,
    pub expires_at_ms: i64,
    pub reconnect_until_ms: i64,
}

pub struct IntroductionWrite<'a> {
    pub actor: SessionActor<'a>,
    pub introduction: Introduction<'a>,
    pub now_ms: i64,
}

pub trait SessionStore: BrokerStore {
    fn register_session(
        &self,
        write: RegistrationWrite<'_>,
    ) -> impl Future<Output = Result<SessionRegistrationRecord, StoreError>> + Send;

    fn update_session_introduction(
        &self,
        write: IntroductionWrite<'_>,
    ) -> impl Future<Output = Result<SessionIntroduction, StoreError>> + Send;

    fn close_session(
        &self,
        actor: SessionActor<'_>,
        now_ms: i64,
    ) -> impl Future<Output = Result<Version, StoreError>> + Send;
}
