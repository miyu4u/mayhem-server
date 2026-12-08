use std::{error::Error, fmt};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BrokerError {
    InvalidInput,
    InboxPayloadTooLarge,
    ScopeDenied,
    GrantDenied,
    SessionRequired,
    CursorExpired,
    UnsupportedCapability,
    ReplyConflict,
    Store(StoreError),
}

impl fmt::Display for BrokerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput => formatter.write_str("invalid command input"),
            Self::InboxPayloadTooLarge => {
                formatter.write_str("payload exceeds inbox response budget")
            }
            Self::ScopeDenied => formatter.write_str("call is outside the authenticated scope"),
            Self::GrantDenied => formatter.write_str("grant does not cover the requested action"),
            Self::SessionRequired => formatter.write_str("authenticated session binding required"),
            Self::CursorExpired => formatter.write_str("cursor is unavailable for this query"),
            Self::UnsupportedCapability => formatter.write_str("target capability required"),
            Self::ReplyConflict => {
                formatter.write_str("request already has a different terminal result")
            }
            Self::Store(error) => error.fmt(formatter),
        }
    }
}

impl Error for BrokerError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Store(error) => Some(error),
            _ => None,
        }
    }
}

impl From<StoreError> for BrokerError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreError {
    /// 일치하는 scope 및 소유권 조건에서 업무 키를 찾을 수 없다.
    NotFound,
    StaleIncarnation,
    InactiveSession,
    ResumeUnavailable,
    ResumeSecretMismatch,
    InvalidInput,
    VersionConflict,
    InvalidEvidence,
    CapabilityDenied,
    IdempotencyConflict,
    LeaseConflict,
    LeaseExpired,
    LeaseOwnerDenied,
    CounterOverflow,
    DeadlineOverflow,
    ClockRollback,
    LimitExceeded,
    Failure,
}

impl fmt::Display for StoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::NotFound => "resource not found",
            Self::StaleIncarnation => "session incarnation has changed",
            Self::InactiveSession => "session is inactive",
            Self::ResumeUnavailable => "session cannot be resumed",
            Self::ResumeSecretMismatch => "resume credential does not match",
            Self::InvalidInput => "invalid command input",
            Self::VersionConflict => "record version has changed",
            Self::InvalidEvidence => "invalid receipt evidence",
            Self::CapabilityDenied => "session lacks receipt capability",
            Self::IdempotencyConflict => "idempotency_conflict",
            Self::LeaseConflict => "lease_conflict",
            Self::LeaseExpired => "lease_expired",
            Self::LeaseOwnerDenied => "lease owner does not match",
            Self::CounterOverflow => "counter_overflow",
            Self::DeadlineOverflow => "deadline_overflow",
            Self::ClockRollback => "clock_rollback",
            Self::LimitExceeded => "limit_exceeded",
            Self::Failure => "store operation failed",
        })
    }
}

impl Error for StoreError {}
