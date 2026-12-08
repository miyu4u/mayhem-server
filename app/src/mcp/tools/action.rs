use mayhem_broker::{
    RequestId, SessionId,
    caller::{Grant, SessionMutation},
    leases::LeaseAction,
    rpc::{RpcAction, RpcGrant, RpcResource},
};
use rmcp::{ErrorData, model::JsonObject};

use super::CallResource;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    List,
    ListCwd,
    ListMachine,
    Send,
    Ask,
    Inbox,
    Reply,
    Status,
    Register,
    UpdateIntroduction,
    Heartbeat,
    Close,
    MessagesRead,
    MessagesAck,
    MessagesStatus,
    RpcLookup,
    RpcRequest,
    RpcStatus,
    RpcCancel,
    RpcReport,
    Lease(LeaseAction),
}

impl Action {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::List => "list",
            Self::ListCwd => "list-cwd",
            Self::ListMachine => "list-machine",
            Self::Send => "send",
            Self::Ask => "ask",
            Self::Inbox => "inbox",
            Self::Reply => "reply",
            Self::Status => "status",
            Self::Register => "sessions.register",
            Self::UpdateIntroduction => "sessions.update_introduction",
            Self::Heartbeat => "sessions.heartbeat",
            Self::Close => "sessions.close",
            Self::MessagesRead => "messages.read",
            Self::MessagesAck => "messages.ack",
            Self::MessagesStatus => "messages.status",
            Self::RpcLookup => "rpc.lookup",
            Self::RpcRequest => "rpc.request",
            Self::RpcStatus => "rpc.status",
            Self::RpcCancel => "rpc.cancel",
            Self::RpcReport => "rpc.report",
            Self::Lease(action) => match action {
                LeaseAction::Claim => "leases.claim",
                LeaseAction::Renew => "leases.renew",
                LeaseAction::Release => "leases.release",
                LeaseAction::Read => "resources.read",
                LeaseAction::Write => "resources.write",
            },
        }
    }

    pub(super) fn policy_name(self) -> &'static str {
        match self {
            Self::ListCwd | Self::ListMachine => Self::List.name(),
            _ => self.name(),
        }
    }

    pub(crate) fn is_ops(self) -> bool {
        matches!(
            self,
            Self::Register
                | Self::UpdateIntroduction
                | Self::Heartbeat
                | Self::Close
                | Self::MessagesRead
                | Self::MessagesAck
                | Self::MessagesStatus
                | Self::RpcLookup
                | Self::RpcRequest
                | Self::RpcStatus
                | Self::RpcCancel
                | Self::RpcReport
                | Self::Lease(_)
        )
    }

    pub(crate) fn requires_key(self) -> bool {
        matches!(
            self,
            Self::Send | Self::Ask | Self::RpcLookup | Self::RpcRequest
        )
    }

    pub(super) fn from_arguments(arguments: &JsonObject, enabled: &[Self]) -> Option<Self> {
        let name = arguments.get("action")?.as_str()?;
        enabled
            .iter()
            .copied()
            .find(|action| action.name() == name)
    }

    pub(super) fn grant(self, resource: Option<&CallResource>) -> Result<Grant, ErrorData> {
        let id = || {
            resource
                .map(|resource| resource.id.as_str())
                .ok_or_else(|| ErrorData::internal_error("authorized resource is missing", None))
        };
        let rpc = |action, resource| {
            Grant::Rpc(RpcGrant {
                action,
                resource: Some(resource),
            })
        };
        Ok(match self {
            Self::List | Self::ListCwd | Self::ListMachine => Grant::ReadSessions,
            Self::Register => Grant::RegisterSession,
            Self::UpdateIntroduction => Grant::MutateSession(SessionMutation::UpdateIntroduction),
            Self::Heartbeat => Grant::MutateSession(SessionMutation::Heartbeat),
            Self::Close => Grant::MutateSession(SessionMutation::Close),
            Self::Send => Grant::SendDirectTo(SessionId::new(id()?)),
            Self::Ask => rpc(RpcAction::Ask, RpcResource::Target(SessionId::new(id()?))),
            Self::RpcLookup => rpc(
                RpcAction::Lookup,
                RpcResource::Target(SessionId::new(id()?)),
            ),
            Self::RpcRequest => rpc(
                RpcAction::Request,
                RpcResource::Target(SessionId::new(id()?)),
            ),
            Self::Reply => rpc(
                RpcAction::Reply,
                RpcResource::Request(RequestId::new(id()?)),
            ),
            Self::Status | Self::RpcStatus => rpc(
                RpcAction::Status,
                RpcResource::Request(RequestId::new(id()?)),
            ),
            Self::RpcCancel => rpc(
                RpcAction::Cancel,
                RpcResource::Request(RequestId::new(id()?)),
            ),
            Self::RpcReport => rpc(
                RpcAction::Report,
                RpcResource::Request(RequestId::new(id()?)),
            ),
            Self::Inbox | Self::MessagesRead => Grant::ReadInbox,
            Self::MessagesAck => Grant::AcknowledgeReceipt,
            Self::MessagesStatus => Grant::ReadMessageStatus,
            Self::Lease(action) => Grant::Lease(action),
        })
    }
}
