use super::*;
use crate::RequestId;
use serde_json::json;

const TERMINAL: [RpcStatus; 3] = [
    RpcStatus::Succeeded,
    RpcStatus::Failed,
    RpcStatus::Cancelled,
];

fn record(status: RpcStatus) -> RpcRecord {
    RpcRecord {
        request_id: RequestId::new("request"),
        deadline_ms: 100,
        status,
        result: (status == RpcStatus::Succeeded).then(|| json!({"ok": true})),
        error_code: (status == RpcStatus::Failed).then(|| "failed_1".to_string()),
    }
}

#[test]
fn all_terminal_states_keep_cancel_and_running_and_reject_conflicting_replies() {
    let other = json!("other");
    for status in TERMINAL {
        let r = record(status);
        assert_eq!(cancel_change(&r, false), RpcChange::Keep);
        assert_eq!(
            report_change(&r, false, false, 0, RpcReport::Running),
            Ok(RpcChange::Keep)
        );
        assert_eq!(
            report_change(&r, false, true, 0, RpcReport::Result(&other)),
            Err(BrokerError::ReplyConflict)
        );
        assert_eq!(
            report_change(&r, false, true, 0, RpcReport::Error("other")),
            Err(BrokerError::ReplyConflict)
        );
        let ack = RpcReport::CancelAck { not_started: true };
        assert_eq!(
            report_change(&r, false, true, 0, ack),
            if status == RpcStatus::Cancelled {
                Ok(RpcChange::Keep)
            } else {
                Err(BrokerError::ReplyConflict)
            }
        );
    }
}

#[test]
fn terminal_replays_match_payload_and_cancellation_shape() {
    let success = record(RpcStatus::Succeeded);
    assert_eq!(
        report_change(
            &success,
            true,
            false,
            0,
            RpcReport::Result(success.result.as_ref().unwrap())
        ),
        Ok(RpcChange::Keep)
    );
    let failed = record(RpcStatus::Failed);
    assert_eq!(
        report_change(&failed, true, false, 0, RpcReport::Error("failed_1")),
        Ok(RpcChange::Keep)
    );
    let cancelled = record(RpcStatus::Cancelled);
    for started in [false, true] {
        assert_eq!(
            report_change(
                &cancelled,
                started,
                true,
                0,
                RpcReport::CancelAck {
                    not_started: !started
                }
            ),
            Ok(RpcChange::Keep)
        );
        assert_eq!(
            report_change(
                &cancelled,
                started,
                true,
                0,
                RpcReport::CancelAck {
                    not_started: started
                }
            ),
            Err(BrokerError::ReplyConflict)
        );
    }
}

#[test]
fn null_is_a_result_not_an_absent_result() {
    let null = Value::Null;
    let r = record(RpcStatus::Uncertain);
    assert_eq!(
        report_change(&r, false, true, 200, RpcReport::Result(&null)),
        Ok(apply(RpcStatus::Succeeded, Some(&null), None))
    );
    let mut success = record(RpcStatus::Succeeded);
    success.result = Some(null.clone());
    assert_eq!(
        report_change(&success, false, false, 0, RpcReport::Result(&null)),
        Ok(RpcChange::Keep)
    );
    success.result = None;
    assert_eq!(
        report_change(&success, false, false, 0, RpcReport::Result(&null)),
        Err(BrokerError::ReplyConflict)
    );
}

#[test]
fn cancellation_requires_intent_and_matching_observation() {
    for status in [
        RpcStatus::Accepted,
        RpcStatus::Running,
        RpcStatus::CancelRequested,
        RpcStatus::Uncertain,
    ] {
        let r = record(status);
        for started in [false, true] {
            let matching = RpcReport::CancelAck {
                not_started: !started,
            };
            let mismatch = RpcReport::CancelAck {
                not_started: started,
            };
            assert_eq!(
                report_change(&r, started, false, 0, matching),
                Err(BrokerError::InvalidInput)
            );
            assert_eq!(
                report_change(&r, started, true, 0, mismatch),
                Err(BrokerError::InvalidInput)
            );
            assert_eq!(
                report_change(&r, started, true, 0, matching),
                Ok(apply(RpcStatus::Cancelled, None, None))
            );
        }
    }
}

#[test]
fn uncertain_preserves_existing_cancel_intent_and_can_resolve() {
    let r = record(RpcStatus::Uncertain);
    assert_eq!(cancel_change(&r, true), RpcChange::Keep);
    assert_eq!(
        cancel_change(&r, false),
        apply(RpcStatus::CancelRequested, None, None)
    );
    assert_eq!(
        cancel_change(&record(RpcStatus::CancelRequested), false),
        RpcChange::Keep
    );
    assert_eq!(
        report_change(&r, true, true, 200, RpcReport::Error("worker_failed")),
        Ok(apply(RpcStatus::Failed, None, Some("worker_failed")))
    );
}

#[test]
fn running_only_claims_unexpired_accepted_without_cancel_intent() {
    let accepted = record(RpcStatus::Accepted);
    assert_eq!(
        report_change(&accepted, false, false, 99, RpcReport::Running),
        Ok(apply(RpcStatus::Running, None, None))
    );
    for (now, pending) in [(100, false), (101, false), (0, true)] {
        assert_eq!(
            report_change(&accepted, false, pending, now, RpcReport::Running),
            Ok(RpcChange::Keep)
        );
    }
    for status in [
        RpcStatus::Running,
        RpcStatus::CancelRequested,
        RpcStatus::Uncertain,
    ] {
        assert_eq!(
            report_change(&record(status), false, false, 0, RpcReport::Running),
            Ok(RpcChange::Keep)
        );
    }
}

#[test]
fn payload_limits_and_machine_error_codes_are_enforced() {
    let r = record(RpcStatus::Accepted);
    let max = json!("a".repeat(64 * 1024 - 2));
    let oversized = json!("a".repeat(64 * 1024 - 1));
    assert_eq!(
        report_change(&r, false, false, 0, RpcReport::Result(&max)),
        Ok(apply(RpcStatus::Succeeded, Some(&max), None))
    );
    assert_eq!(
        report_change(&r, false, false, 0, RpcReport::Result(&oversized)),
        Err(BrokerError::InvalidInput)
    );
    for code in ["", "1bad", "_bad", "Bad", "bad-message", "bad message", "é"] {
        assert_eq!(
            report_change(&r, false, false, 0, RpcReport::Error(code)),
            Err(BrokerError::InvalidInput)
        );
    }
    let max_code = "a".repeat(64);
    let long_code = "a".repeat(65);
    assert_eq!(
        report_change(&r, false, false, 0, RpcReport::Error(&max_code)),
        Ok(apply(RpcStatus::Failed, None, Some(&max_code)))
    );
    assert_eq!(
        report_change(&r, false, false, 0, RpcReport::Error(&long_code)),
        Err(BrokerError::InvalidInput)
    );
}
