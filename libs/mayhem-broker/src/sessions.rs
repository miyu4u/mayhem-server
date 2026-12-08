use crate::{
    Broker, BrokerError, SessionId, StoreError, Version,
    caller::{CallerContext, Scope, SessionActor, SessionBinding, SessionMutation},
};
use sha2::{Digest, Sha256};
use std::fmt;
use subtle::ConstantTimeEq;

pub mod store;

use self::store::{IntroductionWrite, RegistrationIntake, RegistrationWrite, SessionStore};
use crate::store::SessionHeartbeatWrite;

const DEFAULT_PRESENCE_TTL_MS: i64 = 60_000;
const MAX_PRESENCE_TTL_MS: i64 = 300_000;
const RECONNECT_WINDOW_MS: i64 = 86_400_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Introduction<'a>(&'a str);

impl<'a> Introduction<'a> {
    fn parse(text: &'a str) -> Result<Self, BrokerError> {
        let text = text.trim();
        if text.is_empty() {
            return Err(BrokerError::InvalidInput);
        }
        Ok(Self(text))
    }

    pub fn as_str(self) -> &'a str {
        self.0
    }
}

pub struct ResumeSecret([u8; 32]);

impl ResumeSecret {
    fn parse(secret: &str) -> Result<Self, BrokerError> {
        if secret.len() != 64
            || !secret
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(BrokerError::InvalidInput);
        }
        let mut bytes = [0; 32];
        hex::decode_to_slice(secret, &mut bytes).map_err(|_| BrokerError::InvalidInput)?;
        Ok(Self(bytes))
    }

    fn generate() -> Result<Self, StoreError> {
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes).map_err(|_| StoreError::Failure)?;
        Ok(Self(bytes))
    }

    fn digest(&self) -> ResumeDigest {
        ResumeDigest(Sha256::digest(self.0).into())
    }

    /// 등록 성공 응답의 전송 계층이 비밀을 전달할 때만 호출한다.
    pub fn expose(&self) -> String {
        hex::encode(self.0)
    }
}

impl fmt::Debug for ResumeSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ResumeSecret([REDACTED])")
    }
}

pub struct ResumeDigest([u8; 32]);

impl ResumeDigest {
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn matches(&self, stored: &[u8]) -> bool {
        bool::from(self.0.as_slice().ct_eq(stored))
    }
}

pub enum SessionRegistration<'a> {
    New {
        introduction: Option<Introduction<'a>>,
    },
    Resume {
        session_id: &'a SessionId,
        resume_secret: ResumeSecret,
    },
}

impl<'a> SessionRegistration<'a> {
    pub fn authorize(
        caller: &CallerContext,
        scope: &Scope,
        introduction: Option<&'a str>,
        resume_session_id: Option<&'a SessionId>,
        resume_secret: Option<&'a str>,
    ) -> Result<Self, BrokerError> {
        caller.authorize_session_registration(scope)?;
        match (resume_session_id, resume_secret) {
            (None, None) => Ok(Self::New {
                introduction: introduction.map(Introduction::parse).transpose()?,
            }),
            (Some(session_id), Some(resume_secret)) if introduction.is_none() => Ok(Self::Resume {
                session_id,
                resume_secret: ResumeSecret::parse(resume_secret)?,
            }),
            _ => Err(BrokerError::InvalidInput),
        }
    }
}

pub fn authorize_introduction_change<'a>(
    caller: &'a CallerContext,
    scope: &Scope,
    introduction: &'a str,
) -> Result<(SessionActor<'a>, Introduction<'a>), BrokerError> {
    let actor = caller.authorize_session_mutation(scope, SessionMutation::UpdateIntroduction)?;
    Ok((actor, Introduction::parse(introduction)?))
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SessionMetadata<'a> {
    pub display_name: Option<&'a str>,
    pub host_status: Option<&'a str>,
    pub capabilities: Option<&'a [String]>,
}

pub struct RegisterSession<'a> {
    pub host_kind: &'a str,
    pub machine_name: Option<&'a str>,
    pub cwd: Option<&'a str>,
    pub metadata: SessionMetadata<'a>,
    pub presence_ttl_ms: Option<i64>,
    pub introduction: Option<&'a str>,
    pub resume_session_id: Option<&'a SessionId>,
    pub resume_secret: Option<&'a str>,
}

pub(crate) fn valid_session_cwd(cwd: &str) -> bool {
    !cwd.trim().is_empty() && !cwd.chars().any(char::is_control)
}

#[derive(Debug)]
pub struct RegisteredSession {
    pub session: SessionRegistrationRecord,
    pub resume_secret: ResumeSecret,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SessionRegistrationRecord {
    pub binding: SessionBinding,
    pub introduction: Option<String>,
    pub introduction_updated_at_ms: Option<i64>,
    pub expires_at_ms: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SessionIntroduction {
    pub session_id: SessionId,
    pub introduction: String,
    pub introduction_updated_at_ms: i64,
    pub introduction_history: Vec<IntroductionChange>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct IntroductionChange {
    pub previous_introduction: String,
    pub introduction: String,
    pub changed_at_ms: i64,
}

impl<S: SessionStore> Broker<S> {
    pub async fn register_session(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        input: RegisterSession<'_>,
        now_ms: i64,
    ) -> Result<RegisteredSession, BrokerError> {
        let registration = SessionRegistration::authorize(
            caller,
            scope,
            input.introduction,
            input.resume_session_id,
            input.resume_secret,
        )?;
        if !matches!(input.host_kind, "omp" | "hermes" | "pi" | "operator") {
            return Err(BrokerError::InvalidInput);
        }
        if input.cwd.is_some_and(|cwd| !valid_session_cwd(cwd)) {
            return Err(BrokerError::InvalidInput);
        }
        validate_metadata(input.metadata)?;
        if let Some(capabilities) = input.metadata.capabilities {
            validate_capabilities(input.host_kind, capabilities)?;
        }
        let (expires_at_ms, reconnect_until_ms) =
            presence_deadlines(now_ms, input.presence_ttl_ms)?;
        let intake = match registration {
            SessionRegistration::New { introduction } => {
                let machine_name = input.machine_name.map(str::trim);
                if machine_name.is_some_and(|name| {
                    name.is_empty() || name.len() > 256 || name.chars().any(char::is_control)
                }) {
                    return Err(BrokerError::InvalidInput);
                }
                RegistrationIntake::New { introduction, machine_name }
            }
            SessionRegistration::Resume {
                session_id,
                resume_secret,
            } if input.machine_name.is_none() => RegistrationIntake::Resume {
                session_id,
                digest: resume_secret.digest(),
            },
            SessionRegistration::Resume { .. } => return Err(BrokerError::InvalidInput),
        };
        let resume_secret = ResumeSecret::generate()?;
        let session = self
            .store
            .register_session(RegistrationWrite {
                principal: &caller.principal,
                scope,
                host_kind: input.host_kind,
                cwd: input.cwd,
                metadata: input.metadata,
                intake,
                replacement_digest: resume_secret.digest(),
                now_ms,
                expires_at_ms,
                reconnect_until_ms,
            })
            .await?;
        Ok(RegisteredSession {
            session,
            resume_secret,
        })
    }

    pub async fn update_session_introduction(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        introduction: &str,
        now_ms: i64,
    ) -> Result<SessionIntroduction, BrokerError> {
        let (actor, introduction) = authorize_introduction_change(caller, scope, introduction)?;
        if now_ms < 0 {
            return Err(BrokerError::InvalidInput);
        }
        Ok(self
            .store
            .update_session_introduction(IntroductionWrite {
                actor,
                introduction,
                now_ms,
            })
            .await?)
    }

    pub async fn heartbeat_session(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        metadata: SessionMetadata<'_>,
        presence_ttl_ms: Option<i64>,
        now_ms: i64,
    ) -> Result<Version, BrokerError> {
        let actor = caller.authorize_session_mutation(scope, SessionMutation::Heartbeat)?;
        validate_metadata(metadata)?;
        let (expires_at_ms, reconnect_until_ms) = presence_deadlines(now_ms, presence_ttl_ms)?;
        Ok(self
            .store
            .compare_and_set_session_heartbeat(SessionHeartbeatWrite {
                actor,
                expected_version: None,
                heartbeat_at_ms: now_ms,
                expires_at_ms,
                reconnect_until_ms,
                metadata,
            })
            .await?)
    }

    pub async fn close_session(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        now_ms: i64,
    ) -> Result<Version, BrokerError> {
        let actor = caller.authorize_session_mutation(scope, SessionMutation::Close)?;
        if now_ms < 0 {
            return Err(BrokerError::InvalidInput);
        }
        Ok(self.store.close_session(actor, now_ms).await?)
    }
}

fn validate_metadata(metadata: SessionMetadata<'_>) -> Result<(), BrokerError> {
    if metadata
        .display_name
        .is_some_and(|name| name.len() > 256 || name.trim().is_empty())
        || metadata
            .host_status
            .is_some_and(|status| !matches!(status, "idle" | "busy" | "unknown"))
    {
        return Err(BrokerError::InvalidInput);
    }
    Ok(())
}

pub fn validate_capabilities(host_kind: &str, values: &[String]) -> Result<(), BrokerError> {
    if values.len() > 64 {
        return Err(BrokerError::InvalidInput);
    }
    for (index, value) in values.iter().enumerate() {
        let valid = match value.as_str() {
            "explicit_inbox" | "message_send" | "rpc" => true,
            "messages.receipt.context_enqueued" => matches!(host_kind, "omp" | "pi" | "hermes"),
            "idle_wake" | "busy_aside" => host_kind == "omp",
            operation => qualified_capability(operation),
        };
        if !valid || values[..index].contains(value) {
            return Err(BrokerError::InvalidInput);
        }
    }
    Ok(())
}

fn qualified_capability(operation: &str) -> bool {
    operation.len() <= 64
        && operation.contains('.')
        && !operation.starts_with("messages.receipt.")
        && operation.split('.').all(|component| {
            !component.is_empty()
                && !matches!(component, "wake" | "interrupt" | "processed" | "replied")
                && component.bytes().all(|byte| {
                    byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'_' | b'-')
                })
        })
}

fn presence_deadlines(now_ms: i64, ttl_ms: Option<i64>) -> Result<(i64, i64), BrokerError> {
    let ttl = ttl_ms.unwrap_or(DEFAULT_PRESENCE_TTL_MS);
    if now_ms < 0 || !(1..=MAX_PRESENCE_TTL_MS).contains(&ttl) {
        return Err(BrokerError::InvalidInput);
    }
    let expires = now_ms.checked_add(ttl).ok_or(BrokerError::InvalidInput)?;
    let reconnect = expires
        .checked_add(RECONNECT_WINDOW_MS)
        .ok_or(BrokerError::InvalidInput)?;
    Ok((expires, reconnect))
}

#[cfg(test)]
#[path = "sessions.spec.rs"]
mod spec;
