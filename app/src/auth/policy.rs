use std::collections::HashSet;

use mayhem_broker::{
    PrincipalId, SessionId,
    caller::{Grant, Scope},
};
use serde::Deserialize;

const SHARED_GRAPHQL: &str = "shared_graphql";
const UPDATE_INTRODUCTION: &str = "sessions.update_introduction";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Resource<'a> {
    pub kind: &'a str,
    pub id: &'a str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceRelation {
    OwnSession,
    OwnDelivery,
    RpcParty,
    ScopeRecipient,
    SentMessage,
    RpcRequester,
    RpcSender,
    RpcTarget,
    OwnSubscription,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ScopeGrant {
    scope: GrantScope,
    #[serde(default)]
    discover: Vec<String>,
    #[serde(default)]
    invoke: Vec<InvokeGrant>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GrantScope {
    workspace: String,
    profile: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InvokeGrant {
    tool: String,
    action: String,
    resource: Option<GrantResource>,
}

#[derive(Deserialize, PartialEq, Eq, Hash)]
#[serde(untagged, deny_unknown_fields)]
enum GrantResource {
    Exact {
        kind: String,
        id: String,
    },
    Related {
        kind: String,
        relation: ResourceRelation,
    },
}

pub struct AuthenticatedCaller {
    principal: PrincipalId,
    grants: Vec<ScopeGrant>,
}

impl AuthenticatedCaller {
    pub(super) fn from_grants(principal: String, grants: Vec<ScopeGrant>) -> Option<Self> {
        if !valid_name(&principal) {
            return None;
        }

        let mut scopes = HashSet::new();
        for grant in &grants {
            if !valid_name(&grant.scope.workspace)
                || !valid_name(&grant.scope.profile)
                || !scopes.insert((&grant.scope.workspace, &grant.scope.profile))
                || (grant.discover.is_empty() && grant.invoke.is_empty())
            {
                return None;
            }

            let mut discoveries = HashSet::new();
            for tool in &grant.discover {
                if !valid_name(tool) || !discoveries.insert(tool) {
                    return None;
                }
            }

            let mut invocations = HashSet::new();
            for invocation in &grant.invoke {
                if !valid_name(&invocation.tool)
                    || !valid_name(&invocation.action)
                    || invocation
                        .resource
                        .as_ref()
                        .is_some_and(|resource| match resource {
                            GrantResource::Exact { kind, id } => {
                                !valid_name(kind) || !valid_name(id)
                            }
                            GrantResource::Related { kind, relation } => !valid_relation(
                                kind,
                                *relation,
                                &invocation.tool,
                                &invocation.action,
                            ),
                        })
                    || !invocations.insert((
                        invocation.tool.as_str(),
                        invocation.action.as_str(),
                        invocation.resource.as_ref(),
                    ))
                {
                    return None;
                }
            }
        }

        Some(Self {
            principal: PrincipalId::new(principal),
            grants,
        })
    }

    pub fn principal(&self) -> &PrincipalId {
        &self.principal
    }

    /// 단건 조회에는 전체 읽기 권한도 요청된 공개 키 하나로 좁혀 Broker에 전달한다.
    pub(crate) fn shared_session_read_grants(
        &self,
        scope: &Scope,
        target: Option<&str>,
    ) -> Vec<Grant> {
        let Some(grant) = self.grants.iter().find(|g| matches_scope(&g.scope, scope)) else {
            return Vec::new();
        };
        let reads = grant
            .invoke
            .iter()
            .filter(|i| i.tool == SHARED_GRAPHQL && i.action == "sessions.read");
        if reads.clone().any(|i| i.resource.is_none()) {
            return vec![match target {
                Some(id) => Grant::ReadSession(SessionId::new(id)),
                None => Grant::ReadSessions,
            }];
        }
        reads
            .filter_map(|i| match &i.resource {
                Some(GrantResource::Exact { kind, id })
                    if kind == "session" && target.is_none_or(|key| key == id) =>
                {
                    Some(Grant::ReadSession(SessionId::new(id.as_str())))
                }
                _ => None,
            })
            .collect()
    }

    pub(crate) fn can_update_shared_introduction(&self, scope: &Scope, id: &str) -> bool {
        self.can_invoke(
            scope,
            SHARED_GRAPHQL,
            UPDATE_INTRODUCTION,
            Some(Resource {
                kind: "session",
                id,
            }),
        ) || self.can_invoke_related(
            scope,
            SHARED_GRAPHQL,
            UPDATE_INTRODUCTION,
            "session",
            ResourceRelation::OwnSession,
        )
    }

    pub fn can_discover(&self, scope: &Scope, tool: &str) -> bool {
        self.grants.iter().any(|grant| {
            matches_scope(&grant.scope, scope) && grant.discover.iter().any(|name| name == tool)
        })
    }

    pub fn can_discover_in_any_scope(&self, tool: &str) -> bool {
        self.grants
            .iter()
            .any(|grant| grant.discover.iter().any(|name| name == tool))
    }

    pub fn can_invoke(
        &self,
        scope: &Scope,
        tool: &str,
        action: &str,
        resource: Option<Resource<'_>>,
    ) -> bool {
        self.grants.iter().any(|grant| {
            matches_scope(&grant.scope, scope)
                && grant.invoke.iter().any(|invocation| {
                    invocation.tool == tool
                        && invocation.action == action
                        && match (&invocation.resource, resource) {
                            (None, None) => true,
                            (Some(GrantResource::Exact { kind, id }), Some(resource)) => {
                                kind == resource.kind && id == resource.id
                            }
                            _ => false,
                        }
                })
        })
    }

    pub fn can_invoke_related(
        &self,
        scope: &Scope,
        tool: &str,
        action: &str,
        kind: &str,
        relation: ResourceRelation,
    ) -> bool {
        self.grants.iter().any(|grant| {
            matches_scope(&grant.scope, scope)
                && grant.invoke.iter().any(|invocation| {
                    invocation.tool == tool
                        && invocation.action == action
                        && matches!(
                            &invocation.resource,
                            Some(GrantResource::Related { kind: stored_kind, relation: stored_relation })
                                if stored_kind == kind && *stored_relation == relation
                        )
                })
        })
    }
}

fn valid_relation(kind: &str, relation: ResourceRelation, tool: &str, action: &str) -> bool {
    matches!(
        (relation, kind, tool, action),
        (ResourceRelation::OwnSession, "session", "mayhem", "inbox")
            | (
                ResourceRelation::OwnSession,
                "session",
                SHARED_GRAPHQL,
                UPDATE_INTRODUCTION
            )
            | (
                ResourceRelation::OwnSession,
                "session",
                "mayhem_ops",
                "sessions.update_introduction" | "sessions.heartbeat" | "sessions.close"
            )
            | (
                ResourceRelation::OwnSession,
                "session",
                "mayhem_ops",
                "messages.read"
            )
            | (
                ResourceRelation::OwnDelivery,
                "delivery",
                "mayhem_ops",
                "messages.ack"
            )
            | (
                ResourceRelation::SentMessage,
                "message",
                "mayhem_ops",
                "messages.status"
            )
            | (
                ResourceRelation::OwnSubscription,
                "subscription",
                "mayhem_ops",
                "topics.read" | "topics.ack" | "topics.unsubscribe"
            )
            | (
                ResourceRelation::RpcParty,
                "request",
                "mayhem",
                "reply" | "status"
            )
            | (
                ResourceRelation::RpcParty,
                "request",
                "mayhem_ops",
                "rpc.status"
            )
            | (
                ResourceRelation::ScopeRecipient,
                "session",
                "mayhem",
                "send" | "ask"
            )
            | (
                ResourceRelation::RpcRequester,
                "session",
                "mayhem_ops",
                "rpc.lookup" | "rpc.request"
            )
            | (
                ResourceRelation::RpcSender,
                "request",
                "mayhem_ops",
                "rpc.cancel"
            )
            | (
                ResourceRelation::RpcTarget,
                "request",
                "mayhem_ops",
                "rpc.report"
            )
    )
}

fn matches_scope(grant: &GrantScope, scope: &Scope) -> bool {
    grant.workspace == scope.workspace.as_str() && grant.profile == scope.profile
}

fn valid_name(value: &str) -> bool {
    !value.is_empty()
        && !value
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control() || ch == '*')
}

#[cfg(test)]
#[path = "policy.spec.rs"]
mod spec;
