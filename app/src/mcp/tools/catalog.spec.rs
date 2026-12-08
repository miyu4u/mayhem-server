use super::*;
use serde_json::json;

#[test]
fn conversation_exposes_strict_action_arguments() {
    let actions = [
        Action::List,
        Action::ListCwd,
        Action::ListMachine,
        Action::Send,
        Action::Ask,
        Action::Inbox,
        Action::Reply,
        Action::Status,
    ];
    let tool = conversation(&actions, false);
    let schema = &*tool.input_schema;
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["required"], json!(["action", "args"]));
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(
        schema["properties"]["action"]["enum"],
        json!([
            "list",
            "list-cwd",
            "list-machine",
            "send",
            "ask",
            "inbox",
            "reply",
            "status"
        ])
    );
    let variants = schema["oneOf"].as_array().unwrap();
    assert_eq!(variants.len(), 8);
    for (name, fields, required) in [
        ("list", vec!["cursor", "machine_name", "cwd"], vec![]),
        ("list-cwd", vec!["cursor", "cwd"], vec![]),
        ("list-machine", vec!["cursor", "machine_name"], vec![]),
        (
            "send",
            vec!["recipient_session_id", "text"],
            vec!["recipient_session_id", "text"],
        ),
        (
            "ask",
            vec!["recipient_session_id", "text"],
            vec!["recipient_session_id", "text"],
        ),
        ("inbox", vec!["cursor"], vec![]),
        (
            "reply",
            vec!["request_id", "text"],
            vec!["request_id", "text"],
        ),
        ("status", vec!["request_id"], vec!["request_id"]),
    ] {
        let branch = variants
            .iter()
            .find(|v| v["properties"]["action"]["const"] == name)
            .unwrap();
        let args = &branch["properties"]["args"];
        assert_eq!(args["type"], "object");
        assert_eq!(args["additionalProperties"], false);
        assert_eq!(args["required"], json!(required));
        let properties = args["properties"].as_object().unwrap();
        assert_eq!(properties.len(), fields.len());
        for field in fields {
            assert_eq!(properties[field], json!({"type": "string", "minLength": 1}));
        }
    }
    assert!(tool.meta.is_none());
}

#[test]
fn subsets_and_metadata_do_not_advertise_other_actions() {
    let enabled = [Action::Ask, Action::Register];
    let conversation = conversation(&enabled, false);
    assert_eq!(
        conversation.input_schema["properties"]["action"]["enum"],
        json!(["ask"])
    );
    assert_eq!(
        conversation.input_schema["oneOf"].as_array().unwrap().len(),
        1
    );
    let ops = ops(enabled
        .into_iter()
        .filter(|action| action.is_ops())
        .map(Action::name));
    assert_eq!(
        ops.input_schema["properties"]["action"]["enum"],
        json!(["sessions.register"])
    );
    assert_eq!(
        ops.input_schema["properties"]["args"],
        json!({"type": "object"})
    );
    assert_eq!(ops.input_schema["required"], json!(["action", "args"]));
    assert_eq!(ops.input_schema["additionalProperties"], false);
    assert_eq!(ops.meta.unwrap().0["mayhem"], json!({"skill_id": "mayhem"}));
}

#[test]
fn guidance_tracks_enabled_conversation_actions() {
    for (enabled, present, absent) in [
        (
            vec![Action::List],
            vec!["Use list"],
            vec![
                "Use ask",
                "Use status",
                "Use reply",
                "Use send",
                "Use inbox",
                "Use list-cwd",
                "Use list-machine",
            ],
        ),
        (
            vec![Action::ListCwd, Action::Reply, Action::Status, Action::Send],
            vec!["Use list-cwd", "Use reply", "Use status", "Use send"],
            vec!["Use ask", "Use inbox", "Use list-machine"],
        ),
        (
            vec![Action::Ask, Action::Reply],
            vec!["Use ask", "Use reply"],
            vec![
                "Use status",
                "Use send",
                "Use inbox",
                "Use list-cwd",
                "Use list-machine",
            ],
        ),
    ] {
        let tool = conversation(&enabled, false);
        let description = tool.description.unwrap();
        for action in present {
            assert!(
                description.contains(action),
                "missing {action}: {description}"
            );
        }
        for action in absent {
            assert!(
                !description.contains(action),
                "unexpected {action}: {description}"
            );
        }
    }
}
