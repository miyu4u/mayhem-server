use serde_json::{Map, Value, json};

use super::{Action, parse};

fn call(action: Action, args: Value, context: Value) -> Map<String, Value> {
    json!({"action": action.name(), "args": args, "context": context})
        .as_object()
        .unwrap()
        .clone()
}

fn bound() -> Value {
    json!({"scope": {"workspace": "work", "profile": "default"}, "session_id": "session", "incarnation": 1})
}

fn error(action: Action, input: &Map<String, Value>) -> String {
    match parse(action, input) {
        Ok(_) => panic!("expected invalid input"),
        Err(error) => error.field,
    }
}

#[test]
fn lease_operations_bind_the_session_and_accept_only_business_arguments() {
    use mayhem_broker::leases::LeaseAction::*;
    for (operation, args, field) in [
        (
            Claim,
            json!({"resource_key":"k","ttl_ms":300001}),
            "args.ttl_ms",
        ),
        (
            Renew,
            json!({"resource_key":"k","fencing_token":1,"ttl_ms":0}),
            "args.ttl_ms",
        ),
        (
            Release,
            json!({"resource_key":"k","fencing_token":"1"}),
            "args.fencing_token",
        ),
        (
            Write,
            json!({"resource_key":"k","fencing_token":0,"value":null}),
            "args.fencing_token",
        ),
        (
            Write,
            json!({"resource_key":"k","fencing_token":1}),
            "args.value",
        ),
        (
            Read,
            json!({"resource_key":"k","owner_principal":"other"}),
            "args",
        ),
        (Claim, json!({"resource_key":"k","now_ms":1}), "args"),
    ] {
        let action = Action::Lease(operation);
        assert_eq!(error(action, &call(action, args, bound())), field);
    }
    let action = Action::Lease(Read);
    assert_eq!(
        error(
            action,
            &call(
                action,
                json!({"resource_key":"k"}),
                json!({"scope":bound()["scope"]})
            )
        ),
        "context.session_id"
    );
}

#[test]
fn rejects_unknown_wrong_and_missing_fields_without_echoing_unknown_keys() {
    let mut input = call(
        Action::Send,
        json!({"recipient_session_id": "target", "text": "hello"}),
        bound(),
    );
    input.get_mut("context").unwrap()["idempotency_key"] = json!("key");
    assert!(parse(Action::Send, &input).is_ok());
    input.get_mut("args").unwrap()["secret-field-value"] = json!(true);
    assert_eq!(error(Action::Send, &input), "args");
    input
        .get_mut("args")
        .unwrap()
        .as_object_mut()
        .unwrap()
        .remove("secret-field-value");
    input.get_mut("args").unwrap()["text"] = json!(3);
    assert_eq!(error(Action::Send, &input), "args.text");
    input
        .get_mut("args")
        .unwrap()
        .as_object_mut()
        .unwrap()
        .remove("text");
    assert_eq!(error(Action::Send, &input), "args.text");
    input.insert("action".into(), json!("ask"));
    assert_eq!(error(Action::Send, &input), "action");
}

#[test]
fn binding_pair_is_positive_and_list_can_be_scope_only() {
    let mut context = bound();
    context["incarnation"] = json!(0);
    assert_eq!(
        error(
            Action::Inbox,
            &call(Action::Inbox, json!({}), context.clone())
        ),
        "context.incarnation"
    );
    context["incarnation"] = json!(1.5);
    assert_eq!(
        error(Action::Inbox, &call(Action::Inbox, json!({}), context)),
        "context.incarnation"
    );
    let mut scope_only = bound();
    scope_only.as_object_mut().unwrap().remove("session_id");
    scope_only.as_object_mut().unwrap().remove("incarnation");
    assert!(
        parse(
            Action::List,
            &call(Action::List, json!({}), scope_only.clone())
        )
        .is_ok()
    );
    assert_eq!(
        error(
            Action::Inbox,
            &call(Action::Inbox, json!({}), scope_only.clone())
        ),
        "context.session_id"
    );
    scope_only["incarnation"] = json!(2);
    assert_eq!(
        error(Action::List, &call(Action::List, json!({}), scope_only)),
        "context.session_id"
    );
}

#[test]
fn registration_pairs_resume_and_disallows_resume_introduction() {
    let context = json!({"scope": {"workspace": "work", "profile": "default"}});
    let mut args = json!({"host_kind": "omp", "capabilities": [], "introduction": "role"});
    assert!(
        parse(
            Action::Register,
            &call(Action::Register, args.clone(), context.clone())
        )
        .is_ok()
    );
    args["resume_session_id"] = json!("session");
    assert_eq!(
        error(
            Action::Register,
            &call(Action::Register, args.clone(), context.clone())
        ),
        "args.resume_secret"
    );
    args["resume_secret"] = json!("secret");
    assert_eq!(
        error(
            Action::Register,
            &call(Action::Register, args.clone(), context.clone())
        ),
        "args.introduction"
    );
    args.as_object_mut().unwrap().remove("introduction");
    assert!(
        parse(
            Action::Register,
            &call(Action::Register, args, context.clone())
        )
        .is_ok()
    );
    let missing = json!({"host_kind": "omp", "capabilities": []});
    assert!(
        parse(
            Action::Register,
            &call(Action::Register, missing.clone(), context.clone())
        )
        .is_ok()
    );
    for value in [json!(""), json!(" \t"), json!(null)] {
        let mut invalid = missing.clone();
        invalid["introduction"] = value;
        assert_eq!(
            error(
                Action::Register,
                &call(Action::Register, invalid, context.clone())
            ),
            "args.introduction"
        );
    }
}

#[test]
fn lookup_omitted_deadline_is_only_ask_shape() {
    let mut context = bound();
    context["idempotency_key"] = json!("key");
    let mut args = json!({"target_session_id": "target", "operation": "conversation.ask", "payload": "question"});
    assert!(
        parse(
            Action::RpcLookup,
            &call(Action::RpcLookup, args.clone(), context.clone())
        )
        .is_ok()
    );
    args["parent_id"] = json!("parent");
    assert_eq!(
        error(
            Action::RpcLookup,
            &call(Action::RpcLookup, args.clone(), context.clone())
        ),
        "args.parent_id"
    );
    args["deadline_ms"] = json!(10);
    args["payload"] = json!({"arbitrary": true});
    args["lease"] = json!({"resource_key": "resource", "fencing_token": 0});
    assert_eq!(
        error(
            Action::RpcLookup,
            &call(Action::RpcLookup, args.clone(), context.clone())
        ),
        "args.lease.fencing_token"
    );
    args["lease"]["fencing_token"] = json!(1);
    assert!(parse(Action::RpcLookup, &call(Action::RpcLookup, args, context)).is_ok());
}

#[test]
fn idempotency_limit_counts_utf8_bytes() {
    let mut context = bound();
    context["idempotency_key"] = json!("é".repeat(128));
    let args = json!({"recipient_session_id": "target", "text": "hello"});
    assert!(
        parse(
            Action::Send,
            &call(Action::Send, args.clone(), context.clone())
        )
        .is_ok()
    );
    context["idempotency_key"] = json!("é".repeat(129));
    assert_eq!(
        error(Action::Send, &call(Action::Send, args, context)),
        "context.idempotency_key"
    );
}
