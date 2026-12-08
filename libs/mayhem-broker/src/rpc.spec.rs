use serde_json::json;

use super::*;

fn ask<'a>(target: &'a SessionId, payload: &'a Value) -> RpcIntent<'a> {
    RpcIntent {
        source: RpcSource::Ask,
        target,
        operation: CONVERSATION_ASK,
        payload,
        deadline_ms: None,
        correlation_id: None,
        parent_id: None,
        lease: None,
    }
}

#[test]
fn ask_derives_a_five_minute_deadline_once_and_matches_the_original_semantics() {
    let target = SessionId::new("recipient");
    let payload = json!("review this");
    let recovery = ask(&target, &payload);
    let deadline = recovery.accept_deadline(1_000).unwrap();
    assert_eq!(deadline, 301_000);
    let stored = RpcIntent {
        deadline_ms: Some(deadline),
        ..recovery
    };
    assert!(recovery.matches(stored));
    assert!(!ask(&target, &json!("something else")).matches(stored));
    assert_eq!(
        recovery.accept_deadline(i64::MAX),
        Err(StoreError::Failure.into())
    );
}

#[test]
fn source_mismatch_never_matches_even_with_the_same_body_and_deadline() {
    let target = SessionId::new("recipient");
    let payload = json!("review this");
    let ask = ask(&target, &payload);
    let stored_ask = RpcIntent {
        deadline_ms: Some(400_000),
        ..ask
    };
    let general = RpcIntent {
        source: RpcSource::Request,
        ..stored_ask
    };
    assert!(!ask.matches(general));
    assert!(!general.matches(stored_ask));
}

#[test]
fn general_recovery_compares_old_deadline_and_presence_of_every_option() {
    let target = SessionId::new("recipient");
    let payload = json!({"question": "review this", "with": [1, null]});
    let parent = RequestId::new("parent");
    let correlation = RequestId::new("correlation");
    let stored = RpcIntent {
        source: RpcSource::Request,
        deadline_ms: Some(10),
        correlation_id: Some(&correlation),
        parent_id: Some(&parent),
        lease: Some(LeaseProof {
            resource_key: "review",
            fencing_token: 3,
        }),
        ..ask(&target, &payload)
    };
    assert!(stored.matches(stored));
    assert_eq!(stored.accept_deadline(100), Err(BrokerError::InvalidInput));
    for changed in [
        RpcIntent {
            deadline_ms: Some(11),
            ..stored
        },
        RpcIntent {
            correlation_id: None,
            ..stored
        },
        RpcIntent {
            parent_id: None,
            ..stored
        },
        RpcIntent {
            lease: None,
            ..stored
        },
        RpcIntent {
            lease: Some(LeaseProof {
                resource_key: "review",
                fencing_token: 4,
            }),
            ..stored
        },
    ] {
        assert!(!changed.matches(stored));
    }
}

#[test]
fn omitted_deadline_only_accepts_the_exact_ask_form() {
    let target = SessionId::new("recipient");
    let payload = json!("review this");
    let intent = ask(&target, &payload);
    for malformed in [
        RpcIntent {
            source: RpcSource::Request,
            ..intent
        },
        RpcIntent {
            operation: "another.operation",
            ..intent
        },
        RpcIntent {
            deadline_ms: Some(1_000),
            ..intent
        },
        ask(&target, &Value::Null),
        ask(&target, &Value::String(String::new())),
    ] {
        assert_eq!(malformed.validate(), Err(BrokerError::InvalidInput));
    }
}

#[test]
fn conversation_requires_the_exact_capability() {
    let target = SessionId::new("recipient");
    let payload = json!("review this");
    let intent = ask(&target, &payload);
    assert_eq!(
        intent.require_capability(&[CONVERSATION_ASK.into()]),
        Ok(())
    );
    assert_eq!(
        intent.require_capability(&["conversation.*".into(), "rpc.request".into()]),
        Err(BrokerError::UnsupportedCapability)
    );
}

#[test]
fn turn_invocation_requires_a_text_object() {
    let target = SessionId::new("recipient");
    let payload = json!("do work");
    let intent = RpcIntent {
        source: RpcSource::Request,
        operation: "turn.invoke",
        deadline_ms: Some(10),
        ..ask(&target, &payload)
    };
    assert_eq!(intent.accept_deadline(0), Err(BrokerError::InvalidInput));
    assert_eq!(
        RpcIntent {
            payload: &json!({"text": "do work"}),
            ..intent
        }
        .accept_deadline(0),
        Ok(10)
    );
}

#[test]
fn reply_keeps_first_matching_result_and_does_not_override_other_terminal_results() {
    let intake = Incarnation::new(3).unwrap();
    let other = Incarnation::new(4).unwrap();
    let record = RpcRecord {
        request_id: RequestId::new("request"),
        deadline_ms: 301_000,
        status: RpcStatus::Uncertain,
        result: None,
        error_code: None,
    };
    let decide = |record: &RpcRecord, actor, text| {
        reply_disposition(
            record,
            CONVERSATION_ASK,
            Some(RpcSource::Ask),
            intake,
            actor,
            text,
        )
    };
    assert_eq!(
        decide(&record, intake, "result"),
        Ok(ReplyDisposition::Persist)
    );
    assert_eq!(
        decide(&record, other, "result"),
        Ok(ReplyDisposition::Persist)
    );
    for source in [Some(RpcSource::Request), None] {
        assert_eq!(
            reply_disposition(&record, CONVERSATION_ASK, source, intake, other, "result"),
            Err(StoreError::StaleIncarnation.into())
        );
    }
    let completed = RpcRecord {
        status: RpcStatus::Succeeded,
        result: Some(json!("result")),
        ..record
    };
    assert_eq!(
        decide(&completed, intake, "result"),
        Ok(ReplyDisposition::Keep)
    );
    assert_eq!(
        decide(&completed, intake, "different"),
        Err(BrokerError::ReplyConflict)
    );
    assert_eq!(
        decide(&completed, other, "result"),
        Ok(ReplyDisposition::Keep)
    );
    for status in [RpcStatus::Failed, RpcStatus::Cancelled] {
        let record = RpcRecord {
            status,
            ..completed.clone()
        };
        assert_eq!(
            decide(&record, intake, "result"),
            Err(BrokerError::ReplyConflict)
        );
    }
}
