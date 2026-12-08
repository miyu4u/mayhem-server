use rmcp::model::{MetaObject, Tool};
use serde_json::{Map, Value, json};

use super::Action;

fn context_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "scope": {
                "type": "object",
                "properties": {
                    "workspace": {"type": "string", "minLength": 1},
                    "profile": {"type": "string", "minLength": 1}
                },
                "required": ["workspace", "profile"],
                "additionalProperties": false
            },
            "session_id": {"type": "string", "minLength": 1},
            "incarnation": {"type": "integer", "minimum": 1},
            "idempotency_key": {"type": "string", "minLength": 1}
        },
        "required": ["scope"],
        "additionalProperties": false
    })
}

fn conversation_args(action: Action, inbox_wait: bool) -> Value {
    let string = json!({"type": "string", "minLength": 1});
    let (fields, required): (&[&str], &[&str]) = match action {
        Action::List => (&["cursor", "machine_name", "cwd"], &[]),
        Action::ListCwd => (&["cursor", "cwd"], &[]),
        Action::ListMachine => (&["cursor", "machine_name"], &[]),
        Action::Inbox => (&["cursor"], &[]),
        Action::Send | Action::Ask => (
            &["recipient_session_id", "text"],
            &["recipient_session_id", "text"],
        ),
        Action::Reply => (&["request_id", "text"], &["request_id", "text"]),
        Action::Status => (&["request_id"], &["request_id"]),
        _ => unreachable!("not a conversation action"),
    };
    let mut properties: Map<String, Value> = fields
        .iter()
        .map(|field| ((*field).to_owned(), string.clone()))
        .collect();
    if action == Action::Inbox && inbox_wait {
        properties.insert(
            "wait_ms".into(),
            json!({"type":"integer","minimum":0,"maximum":30000}),
        );
    }
    json!({"type": "object", "properties": properties, "required": required, "additionalProperties": false})
}

fn tool(name: &'static str, description: String, schema: Value) -> Tool {
    Tool::new(
        name,
        description,
        schema.as_object().expect("schema object").clone(),
    )
}

pub(super) fn conversation(enabled: &[Action], inbox_wait: bool) -> Tool {
    let actions: Vec<_> = enabled.iter().filter(|action| !action.is_ops()).collect();
    let names: Vec<_> = actions.iter().map(|action| action.name()).collect();
    let mut description = vec!["Communicate with peer sessions."];
    for (action, guidance) in [
        (
            Action::Send,
            "Use send with a recipient_session_id for a one-way message.",
        ),
        (
            Action::Ask,
            "Use ask with a recipient_session_id for a tracked request.",
        ),
        (Action::List, "Use list to find peers in scope."),
        (
            Action::ListCwd,
            "Use list-cwd to find a peer in this directory.",
        ),
        (
            Action::ListMachine,
            "Use list-machine to find peers by machine.",
        ),
        (
            Action::Inbox,
            "Use inbox to read incoming messages and requests.",
        ),
        (
            Action::Reply,
            "Use reply to answer a request on its original request_id.",
        ),
        (
            Action::Status,
            "Use status with the request_id to read the request state and any result or error.",
        ),
    ] {
        if actions.contains(&&action) {
            description.push(guidance);
        }
    }
    let variants: Vec<Value> = actions
        .into_iter()
        .map(|action| {
            json!({
                "properties": {
                    "action": {"const": action.name()},
                    "args": conversation_args(*action, inbox_wait)
                },
                "required": ["action", "args"]
            })
        })
        .collect();
    let schema = json!({
        "type": "object",
        "properties": {
            "action": {"type": "string", "enum": names},
            "args": {"type": "object"},
            "context": context_schema()
        },
        "required": ["action", "args"],
        "additionalProperties": false,
        "oneOf": variants
    });
    tool("mayhem", description.join(" "), schema)
}

pub(super) fn ops(enabled: impl Iterator<Item = &'static str>) -> Tool {
    let schema = json!({
        "type": "object",
        "properties": {
            "action": {"type": "string", "enum": enabled.collect::<Vec<_>>()},
            "args": {"type": "object"},
            "context": context_schema()
        },
        "required": ["action", "args"],
        "additionalProperties": false
    });
    let mut tool = tool(
        "mayhem_ops",
        "Call an enabled Mayhem operation with its action name and arguments.".into(),
        schema,
    );
    tool.meta = Some(MetaObject(
        json!({"mayhem": {"skill_id": "mayhem"}})
            .as_object()
            .expect("metadata object")
            .clone(),
    ));
    tool
}

#[cfg(test)]
#[path = "catalog.spec.rs"]
mod spec;
