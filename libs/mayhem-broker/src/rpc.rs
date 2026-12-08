use std::future::Future;

use serde_json::Value;

use crate::{BrokerError, Incarnation, RequestId, SessionId, StoreError, caller::SessionActor};

pub mod claim;
mod service;
pub mod transition;

pub const CONVERSATION_ASK: &str = "conversation.ask";
pub const ASK_TIMEOUT_MS: i64 = 300_000;
pub const TURN_INVOKE: &str = "turn.invoke";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcSource {
    Ask,
    Request,
}

impl RpcSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ask => "mayhem.ask",
            Self::Request => "rpc.request",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "mayhem.ask" => Some(Self::Ask),
            "rpc.request" => Some(Self::Request),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcStatus {
    Accepted,
    Running,
    CancelRequested,
    Uncertain,
    Succeeded,
    Failed,
    Cancelled,
}

impl RpcStatus {
    pub fn as_db_str(self) -> &'static str {
        match self {
            Self::Accepted => "ACCEPTED",
            Self::Running => "RUNNING",
            Self::CancelRequested => "CANCEL_REQUESTED",
            Self::Uncertain => "UNCERTAIN",
            Self::Succeeded => "SUCCEEDED",
            Self::Failed => "FAILED",
            Self::Cancelled => "CANCELLED",
        }
    }

    pub fn from_db_str(value: &str) -> Option<Self> {
        match value {
            "ACCEPTED" => Some(Self::Accepted),
            "RUNNING" => Some(Self::Running),
            "CANCEL_REQUESTED" => Some(Self::CancelRequested),
            "UNCERTAIN" => Some(Self::Uncertain),
            "SUCCEEDED" => Some(Self::Succeeded),
            "FAILED" => Some(Self::Failed),
            "CANCELLED" => Some(Self::Cancelled),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseProof<'a> {
    pub resource_key: &'a str,
    pub fencing_token: i64,
}

#[derive(Clone, Copy, Debug)]
pub struct RpcIntent<'a> {
    pub source: RpcSource,
    pub target: &'a SessionId,
    pub operation: &'a str,
    pub payload: &'a Value,
    pub deadline_ms: Option<i64>,
    pub correlation_id: Option<&'a RequestId>,
    pub parent_id: Option<&'a RequestId>,
    pub lease: Option<LeaseProof<'a>>,
}

impl RpcIntent<'_> {
    fn validate(self) -> Result<(), BrokerError> {
        if self.target.as_str().trim().is_empty() || self.operation.trim().is_empty() {
            return Err(BrokerError::InvalidInput);
        }
        let malformed = match self.source {
            RpcSource::Ask => {
                self.operation != CONVERSATION_ASK
                    || self
                        .payload
                        .as_str()
                        .is_none_or(|text| text.trim().is_empty())
                    || self.deadline_ms.is_some()
                    || self.correlation_id.is_some()
                    || self.parent_id.is_some()
                    || self.lease.is_some()
            }
            RpcSource::Request => {
                (self.operation == TURN_INVOKE
                    && self.payload.as_object().is_none_or(|object| {
                        object.len() != 1
                            || object
                                .get("text")
                                .and_then(Value::as_str)
                                .is_none_or(|text| text.trim().is_empty() || text.len() > 4096)
                    }))
                    || self.deadline_ms.is_none_or(|deadline| deadline <= 0)
                    || [self.correlation_id, self.parent_id]
                        .into_iter()
                        .flatten()
                        .any(|id| id.as_str().trim().is_empty())
                    || self.lease.is_some_and(|lease| {
                        lease.resource_key.trim().is_empty() || lease.fencing_token <= 0
                    })
            }
        };
        if malformed {
            return Err(BrokerError::InvalidInput);
        }
        Ok(())
    }

    /// Call only for new admission, after looking for an existing idempotent result.
    pub fn accept_deadline(self, now_ms: i64) -> Result<i64, BrokerError> {
        self.validate()?;
        match self.source {
            RpcSource::Ask => now_ms
                .checked_add(ASK_TIMEOUT_MS)
                .ok_or(StoreError::Failure.into()),
            RpcSource::Request => self
                .deadline_ms
                .filter(|deadline| *deadline > now_ms)
                .ok_or(BrokerError::InvalidInput),
        }
    }

    /// The stored intent includes the original absolute deadline for both sources.
    pub fn matches(self, stored: RpcIntent<'_>) -> bool {
        stored.deadline_ms.is_some()
            && self.source == stored.source
            && self.target == stored.target
            && self.operation == stored.operation
            && self.payload == stored.payload
            && (self.deadline_ms == stored.deadline_ms
                || (self.source == RpcSource::Ask && self.deadline_ms.is_none()))
            && self.correlation_id == stored.correlation_id
            && self.parent_id == stored.parent_id
            && self.lease == stored.lease
    }

    pub fn require_capability(self, capabilities: &[String]) -> Result<(), BrokerError> {
        if capabilities
            .iter()
            .any(|operation| operation == self.operation)
        {
            Ok(())
        } else {
            Err(BrokerError::UnsupportedCapability)
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RpcRecord {
    pub request_id: RequestId,
    pub deadline_ms: i64,
    pub status: RpcStatus,
    pub result: Option<Value>,
    pub error_code: Option<String>,
}

pub enum ClaimOutcome {
    NotApplicable,
    Won(claim::ClaimProof),
    Lost,
}

pub struct RpcObservation {
    pub record: RpcRecord,
    pub claim: ClaimOutcome,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RpcLookup {
    Found(RpcRecord),
    Ambiguous,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcRecovery {
    Deadline,
    Restart,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplyDisposition {
    Persist,
    Keep,
}

pub fn reply_disposition(
    record: &RpcRecord,
    operation: &str,
    source: Option<RpcSource>,
    intake_incarnation: Incarnation,
    actor: Incarnation,
    text: &str,
) -> Result<ReplyDisposition, BrokerError> {
    if source != Some(RpcSource::Ask) && actor != intake_incarnation {
        return Err(StoreError::StaleIncarnation.into());
    }
    if operation != CONVERSATION_ASK || text.trim().is_empty() {
        return Err(BrokerError::InvalidInput);
    }
    match record.status {
        RpcStatus::Accepted
        | RpcStatus::Running
        | RpcStatus::CancelRequested
        | RpcStatus::Uncertain => Ok(ReplyDisposition::Persist),
        RpcStatus::Succeeded if record.result.as_ref().and_then(Value::as_str) == Some(text) => {
            Ok(ReplyDisposition::Keep)
        }
        RpcStatus::Succeeded | RpcStatus::Failed | RpcStatus::Cancelled => {
            Err(BrokerError::ReplyConflict)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcAction {
    Ask,
    Request,
    Lookup,
    Reply,
    Status,
    Cancel,
    Report,
    TurnInvoke,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RpcGrant {
    pub action: RpcAction,
    pub resource: Option<RpcResource>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RpcResource {
    Target(SessionId),
    Request(RequestId),
}

pub trait RpcStore: Send + Sync {
    /// A new request and its delivery become visible together; reuse the original result on a match.
    fn accept_rpc(
        &self,
        actor: SessionActor<'_>,
        key: &str,
        intent: RpcIntent<'_>,
    ) -> impl Future<Output = Result<RpcRecord, BrokerError>> + Send;

    /// Read-only after checking the current actor and submitted target in the same snapshot.
    fn lookup_rpc(
        &self,
        actor: SessionActor<'_>,
        key: &str,
        intent: RpcIntent<'_>,
    ) -> impl Future<Output = Result<RpcLookup, BrokerError>> + Send;

    /// Read-only; require a current binding belonging to the requester or recipient.
    fn rpc_status(
        &self,
        actor: SessionActor<'_>,
        request_id: &RequestId,
    ) -> impl Future<Output = Result<RpcRecord, BrokerError>> + Send;

    /// Check the current recipient binding and latest status in the write transaction.
    /// Only mayhem.ask follows the recipient across an authenticated session resume.
    fn reply_rpc(
        &self,
        actor: SessionActor<'_>,
        request_id: &RequestId,
        text: &str,
    ) -> impl Future<Output = Result<RpcRecord, BrokerError>> + Send;

    /// Internal Core lifecycle operation; never performs a lookup or an implicit client action.
    fn reconcile_rpcs(
        &self,
        mode: RpcRecovery,
        now_ms: i64,
    ) -> impl Future<Output = Result<u64, BrokerError>> + Send;
}

pub trait RpcOperationsStore: RpcStore {
    /// Requester-only durable cancellation intent.
    fn cancel_rpc(
        &self,
        actor: SessionActor<'_>,
        request_id: &RequestId,
    ) -> impl Future<Output = Result<RpcRecord, BrokerError>> + Send;

    /// Receive a worker observation from the current target at intake generation.
    fn report_rpc(
        &self,
        actor: SessionActor<'_>,
        request_id: &RequestId,
        report: transition::RpcReport<'_>,
        proof: Option<&claim::ClaimProof>,
    ) -> impl Future<Output = Result<RpcObservation, BrokerError>> + Send;
}

#[cfg(test)]
#[path = "rpc.spec.rs"]
mod spec;
