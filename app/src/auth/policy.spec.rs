use super::{AuthenticatedCaller, Resource, ResourceRelation, ScopeGrant};
use mayhem_broker::{WorkspaceKey, caller::Scope};
use serde_json::{Value, json};

fn scope(workspace: &str, profile: &str) -> Scope {
    Scope {
        workspace: WorkspaceKey::new(workspace),
        profile: profile.to_owned(),
    }
}

fn caller(invoke: Value) -> Option<AuthenticatedCaller> {
    let grants: Vec<ScopeGrant> = serde_json::from_value(json!([{
        "scope": {"workspace": "work", "profile": "default"},
        "invoke": invoke
    }]))
    .ok()?;
    AuthenticatedCaller::from_grants("alice".into(), grants)
}

#[test]
fn exact_absent_and_related_are_distinct() {
    let exact =
        json!({"tool":"mayhem", "action":"send", "resource":{"kind":"session", "id":"target"}});
    let related = json!({"tool":"mayhem", "action":"send", "resource":{"kind":"session", "relation":"scope_recipient"}});
    let caller =
        caller(json!([exact, related, {"tool":"mayhem", "action":"list", "resource":null}]))
            .unwrap();
    let s = scope("work", "default");
    let target = Resource {
        kind: "session",
        id: "target",
    };
    assert!(caller.can_invoke(&s, "mayhem", "send", Some(target)));
    assert!(!caller.can_invoke(&s, "mayhem", "send", None));
    assert!(!caller.can_invoke(
        &s,
        "mayhem",
        "send",
        Some(Resource {
            kind: "session",
            id: "other"
        })
    ));
    assert!(caller.can_invoke(&s, "mayhem", "list", None));
    assert!(!caller.can_invoke(&s, "mayhem", "list", Some(target)));
    assert!(caller.can_invoke_related(
        &s,
        "mayhem",
        "send",
        "session",
        ResourceRelation::ScopeRecipient
    ));
    assert!(!caller.can_invoke_related(
        &scope("other", "default"),
        "mayhem",
        "send",
        "session",
        ResourceRelation::ScopeRecipient
    ));
    assert!(!caller.can_invoke_related(
        &scope("work", "other"),
        "mayhem",
        "send",
        "session",
        ResourceRelation::ScopeRecipient
    ));
    assert!(!caller.can_invoke_related(
        &s,
        "other",
        "send",
        "session",
        ResourceRelation::ScopeRecipient
    ));
    assert!(!caller.can_invoke_related(
        &s,
        "mayhem",
        "ask",
        "session",
        ResourceRelation::ScopeRecipient
    ));
    assert!(!caller.can_invoke_related(
        &s,
        "mayhem",
        "send",
        "request",
        ResourceRelation::ScopeRecipient
    ));
    assert!(!caller.can_invoke_related(
        &s,
        "mayhem",
        "send",
        "session",
        ResourceRelation::OwnSession
    ));
    let related_only = caller_for_relation();
    assert!(!related_only.can_invoke(&s, "mayhem", "send", Some(target)));
    assert!(!related_only.can_invoke(&s, "mayhem", "send", None));
    let exact_only = super::AuthenticatedCaller::from_grants("alice".into(), serde_json::from_value(json!([{
        "scope":{"workspace":"work", "profile":"default"},
        "invoke":[{"tool":"mayhem", "action":"send", "resource":{"kind":"session", "id":"target"}}]
    }])).unwrap()).unwrap();
    assert!(!exact_only.can_invoke_related(
        &s,
        "mayhem",
        "send",
        "session",
        ResourceRelation::ScopeRecipient
    ));
}

fn caller_for_relation() -> AuthenticatedCaller {
    caller(json!([{"tool":"mayhem", "action":"send", "resource":{"kind":"session", "relation":"scope_recipient"}}])).unwrap()
}

#[test]
fn relation_matrix_is_closed() {
    let allowed = [
        (
            "own_session",
            "session",
            "mayhem",
            "inbox",
            ResourceRelation::OwnSession,
        ),
        (
            "own_session",
            "session",
            "mayhem_ops",
            "sessions.update_introduction",
            ResourceRelation::OwnSession,
        ),
        (
            "own_session",
            "session",
            "mayhem_ops",
            "sessions.heartbeat",
            ResourceRelation::OwnSession,
        ),
        (
            "own_session",
            "session",
            "mayhem_ops",
            "sessions.close",
            ResourceRelation::OwnSession,
        ),
        (
            "own_session",
            "session",
            "mayhem_ops",
            "messages.read",
            ResourceRelation::OwnSession,
        ),
        (
            "own_delivery",
            "delivery",
            "mayhem_ops",
            "messages.ack",
            ResourceRelation::OwnDelivery,
        ),
        (
            "sent_message",
            "message",
            "mayhem_ops",
            "messages.status",
            ResourceRelation::SentMessage,
        ),
        (
            "rpc_party",
            "request",
            "mayhem",
            "reply",
            ResourceRelation::RpcParty,
        ),
        (
            "rpc_party",
            "request",
            "mayhem",
            "status",
            ResourceRelation::RpcParty,
        ),
        (
            "rpc_party",
            "request",
            "mayhem_ops",
            "rpc.status",
            ResourceRelation::RpcParty,
        ),
        (
            "scope_recipient",
            "session",
            "mayhem",
            "send",
            ResourceRelation::ScopeRecipient,
        ),
        (
            "scope_recipient",
            "session",
            "mayhem",
            "ask",
            ResourceRelation::ScopeRecipient,
        ),
        (
            "rpc_requester",
            "session",
            "mayhem_ops",
            "rpc.lookup",
            ResourceRelation::RpcRequester,
        ),
    ];
    for (name, kind, tool, action, relation) in allowed {
        let grant =
            |k, t, a| json!([{ "tool":t, "action":a, "resource":{"kind":k, "relation":name} }]);
        let c = caller(grant(kind, tool, action)).expect("allowed tuple");
        assert!(c.can_invoke_related(&scope("work", "default"), tool, action, kind, relation));
        assert!(caller(grant("wrong", tool, action)).is_none());
        assert!(caller(grant(kind, "wrong", action)).is_none());
        assert!(caller(grant(kind, tool, "wrong")).is_none());
    }
}

#[test]
fn selectors_are_strict_and_duplicates_rejected() {
    let invoke = |resource: Value| json!([{"tool":"mayhem", "action":"send", "resource":resource}]);
    for resource in [
        json!({"kind":"session", "id":"target", "relation":"scope_recipient"}),
        json!({"kind":"session", "id":null, "relation":"scope_recipient"}),
        json!({"kind":"session", "id":"target", "relation":null}),
        json!({"kind":"session", "id":null}),
        json!({"kind":"session", "relation":null}),
        json!({"kind":"session", "relation":"unknown"}),
        json!({"kind":"session", "id":"target", "extra":true}),
        json!({"kind":"session", "relation":"scope_recipient", "extra":true}),
        json!({"kind":"session"}),
        json!({"kind":"session", "id":"*"}),
    ] {
        assert!(caller(invoke(resource)).is_none());
    }
    for resource in [
        json!({"kind":"session", "id":"target"}),
        json!({"kind":"session", "relation":"scope_recipient"}),
        Value::Null,
    ] {
        let grant = json!({"tool":"mayhem", "action":"send", "resource":resource});
        assert!(caller(json!([grant.clone(), grant])).is_none());
    }
    assert!(caller(json!([{"tool":"mayhem", "action":"send"}, {"tool":"mayhem", "action":"send", "resource":null}])).is_none());
}
