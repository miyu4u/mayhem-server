use super::*;
use crate::{Incarnation, SessionId};
use serde_json::json;

fn binding(id: &str) -> SessionBinding {
    SessionBinding {
        session_id: SessionId::new(id),
        incarnation: Incarnation::new(7).unwrap(),
    }
}

#[test]
fn hermes_context_receipt_is_a_host_specific_opt_in() {
    use crate::sessions::validate_capabilities;
    let cap = vec!["messages.receipt.context_enqueued".into()];
    for host in ["pi", "omp", "hermes"] {
        assert_eq!(validate_capabilities(host, &cap), Ok(()));
    }
    assert!(validate_capabilities("operator", &cap).is_err());
    assert!(validate_capabilities("hermes", &["idle_wake".into()]).is_err());
    assert_eq!(validate_capabilities("hermes", &[]), Ok(()));
}

#[test]
fn hermes_context_evidence_identifies_the_native_row_delivery_and_binding() {
    let session = binding("s");
    let d = DeliveryId::new("d");
    let proof = json!({"source":HERMES_CONTEXT,"native_session_id":"native","native_row_id":"42",
        "logical_session_id":"s","delivery_id":"d","incarnation":7});
    let report = ReceiptReport {
        stage: ReceiptStage::ContextEnqueued,
        delivery_id: &d,
        evidence: &proof,
    };
    assert_eq!(report.validate(&session), Ok(()));
    assert_eq!(report.validate_host("HERMES"), Ok(()));
    for host in ["OMP", "PI", "OTHER"] {
        assert_eq!(report.validate_host(host), Err(StoreError::InvalidEvidence));
    }
    for stage in [
        ReceiptStage::Delivered,
        ReceiptStage::Processed,
        ReceiptStage::Replied,
    ] {
        assert_eq!(
            ReceiptReport { stage, ..report }.validate(&session),
            Err(StoreError::InvalidEvidence)
        );
    }
    for (field, value) in [
        ("native_session_id", json!("   ")),
        ("native_row_id", json!("queued")),
        ("native_row_id", json!(0)),
        ("native_row_id", json!("0")),
        ("native_row_id", Value::Null),
        ("logical_session_id", json!("other")),
        ("delivery_id", json!("other")),
        ("incarnation", json!(6)),
        ("incarnation", json!("7")),
    ] {
        let mut bad = proof.clone();
        bad[field] = value;
        assert_eq!(
            ReceiptReport {
                evidence: &bad,
                ..report
            }
            .validate(&session),
            Err(StoreError::InvalidEvidence),
            "{field}"
        );
    }
}

#[test]
fn hermes_delivery_needs_the_native_conversation_and_saved_tool_row() {
    let delivery = DeliveryId::new("delivery");
    let session = binding("broker-session");
    let evidence = json!({"source": HERMES_TOOL_RESULT, "native_session_id":"native",
        "tool_call_id":"tool", "native_row_id":14});
    let report = ReceiptReport {
        stage: ReceiptStage::Delivered,
        delivery_id: &delivery,
        evidence: &evidence,
    };
    assert_eq!(report.validate(&session), Ok(()));
    assert_eq!(report.validate_host("HERMES"), Ok(()));
    assert_eq!(
        report.validate_host("OMP"),
        Err(StoreError::InvalidEvidence)
    );
    for (key, value) in [
        ("tool_call_id", json!(" ")),
        ("native_session_id", Value::Null),
        ("native_row_id", json!(0)),
    ] {
        let mut invalid = evidence.clone();
        invalid[key] = value;
        assert_eq!(
            ReceiptReport {
                evidence: &invalid,
                ..report
            }
            .validate(&session),
            Err(StoreError::InvalidEvidence)
        );
    }
    assert_eq!(
        ReceiptReport {
            evidence: &Value::Null,
            ..report
        }
        .validate_host("HERMES"),
        Err(StoreError::InvalidEvidence)
    );
}

#[test]
fn branch_observation_cannot_certify_processing_or_a_reply() {
    let delivery = DeliveryId::new("d");
    let session = binding("s");
    let proof = json!({"source":OMP_BRANCH,"session_id":"s","delivery_id":"d","host_session_id":"native",
        "branch_id":"branch","entry_id":"entry"});
    let observed = ReceiptReport {
        stage: ReceiptStage::ContextEnqueued,
        delivery_id: &delivery,
        evidence: &proof,
    };
    assert_eq!(observed.validate(&session), Ok(()));
    for stage in [ReceiptStage::Processed, ReceiptStage::Replied] {
        assert_eq!(
            ReceiptReport { stage, ..observed }.validate(&session),
            Err(StoreError::InvalidEvidence)
        );
    }
}
