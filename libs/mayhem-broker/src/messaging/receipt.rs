use crate::{
    Broker, BrokerError, DeliveryId, StoreError,
    caller::{CallerContext, Scope, SessionBinding},
    store::{ReceiptStore, ReceiptWrite},
};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ReceiptStage {
    Delivered,
    ContextEnqueued,
    Processed,
    Replied,
}

impl ReceiptStage {
    pub fn db_name(self) -> &'static str {
        match self {
            Self::Delivered => "DELIVERED",
            Self::ContextEnqueued => "CONTEXT_ENQUEUED",
            Self::Processed => "PROCESSED",
            Self::Replied => "REPLIED",
        }
    }

    pub fn from_db(stage: &str) -> Option<Self> {
        match stage {
            "DELIVERED" => Some(Self::Delivered),
            "CONTEXT_ENQUEUED" => Some(Self::ContextEnqueued),
            "PROCESSED" => Some(Self::Processed),
            "REPLIED" => Some(Self::Replied),
            _ => None,
        }
    }

    pub fn capability(self) -> Option<&'static str> {
        match self {
            Self::Delivered => None,
            Self::ContextEnqueued => Some("messages.receipt.context_enqueued"),
            Self::Processed => Some("messages.receipt.processed"),
            Self::Replied => Some("messages.receipt.replied"),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ReceiptReport<'a> {
    pub delivery_id: &'a DeliveryId,
    pub stage: ReceiptStage,
    pub evidence: &'a Value,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ReceiptAccepted {
    pub delivery_id: DeliveryId,
    pub stage: ReceiptStage,
    pub last_receipt_at: i64,
}

const HERMES_TOOL_RESULT: &str = "hermes:state.db:tool-result:v1";
const HERMES_CONTEXT: &str = "hermes:state.db:context:v1";
const OMP_BRANCH: &str = "omp_session_branch";
const PI_BRANCH: &str = "pi_session_branch";

impl ReceiptReport<'_> {
    fn text(&self, key: &str) -> Option<&str> {
        self.evidence
            .get(key)?
            .as_str()
            .filter(|s| !s.trim().is_empty())
    }

    /// 세션에 등록한 실제 host 종류와 해당 host 전용 증거를 대조한다.
    /// 외부 DB나 브랜치를 여기서 조회하지 않는다. 영속 기록 확인은 어댑터의 책임이다.
    pub fn validate_host(&self, host_kind: &str) -> Result<(), StoreError> {
        let source = self.text("source");
        let valid = match (host_kind, self.stage, source) {
            ("HERMES", ReceiptStage::Delivered, Some(HERMES_TOOL_RESULT))
            | ("HERMES", ReceiptStage::ContextEnqueued, Some(HERMES_CONTEXT))
            | ("OMP", ReceiptStage::ContextEnqueued, Some(OMP_BRANCH))
            | ("PI", ReceiptStage::ContextEnqueued, Some(PI_BRANCH)) => true,
            ("HERMES", ReceiptStage::Delivered | ReceiptStage::ContextEnqueued, _)
            | ("OMP" | "PI", ReceiptStage::ContextEnqueued, _)
            | (_, _, Some(HERMES_TOOL_RESULT | HERMES_CONTEXT | OMP_BRANCH | PI_BRANCH)) => false,
            _ => true,
        };
        valid.then_some(()).ok_or(StoreError::InvalidEvidence)
    }

    pub fn validate(&self, binding: &SessionBinding) -> Result<(), StoreError> {
        let valid = match self.text("source") {
            Some(HERMES_TOOL_RESULT) => {
                self.stage == ReceiptStage::Delivered
                    && self.text("native_session_id").is_some()
                    && self.text("tool_call_id").is_some()
                    && (self.text("native_row_id").is_some()
                        || self.evidence["native_row_id"]
                            .as_u64()
                            .is_some_and(|n| n > 0))
            }
            Some(HERMES_CONTEXT) => {
                let row = &self.evidence["native_row_id"];
                self.stage == ReceiptStage::ContextEnqueued
                    && self.text("native_session_id").is_some()
                    && row
                        .as_i64()
                        .or_else(|| {
                            row.as_str()
                                .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
                                .and_then(|s| s.parse::<i64>().ok())
                        })
                        .is_some_and(|id| id > 0)
                    && self.text("logical_session_id") == Some(binding.session_id.as_str())
                    && self.text("delivery_id") == Some(self.delivery_id.as_str())
                    && self.evidence["incarnation"].as_i64() == Some(binding.incarnation.get())
            }
            Some(OMP_BRANCH | PI_BRANCH) => {
                self.stage == ReceiptStage::ContextEnqueued
                    && self.text("host_session_id").is_some()
                    && self.text("session_id") == Some(binding.session_id.as_str())
                    && self.text("delivery_id") == Some(self.delivery_id.as_str())
                    && self.text("branch_id").is_some()
                    && self.text("entry_id").is_some()
            }
            _ if self.stage == ReceiptStage::Delivered => {
                self.evidence.is_null() || self.evidence.is_object()
            }
            _ => self
                .evidence
                .as_object()
                .is_some_and(|obj| obj.iter().any(|(k, v)| k != "source" && substantive(v))),
        };
        valid.then_some(()).ok_or(StoreError::InvalidEvidence)
    }
}

fn substantive(value: &Value) -> bool {
    match value {
        Value::String(s) => !s.trim().is_empty(),
        Value::Number(_) | Value::Bool(true) => true,
        Value::Array(a) => a.iter().any(substantive),
        Value::Object(o) => o.values().any(substantive),
        _ => false,
    }
}

impl<S: ReceiptStore> Broker<S> {
    pub async fn ack_receipt(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        report: ReceiptReport<'_>,
    ) -> Result<ReceiptAccepted, BrokerError> {
        let actor = caller.authorize_receipt(scope)?;
        if report.delivery_id.as_str().trim().is_empty() {
            return Err(BrokerError::InvalidInput);
        }
        report.validate(actor.binding)?;
        Ok(self
            .store
            .commit_receipt(ReceiptWrite { actor, report })
            .await?)
    }
}

#[cfg(test)]
#[path = "receipt.spec.rs"]
mod spec;
