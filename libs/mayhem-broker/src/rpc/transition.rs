use serde_json::Value;

use super::{RpcRecord, RpcStatus};
use crate::BrokerError;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum RpcReport<'a> {
    Running,
    Result(&'a Value),
    Error(&'a str),
    CancelAck { not_started: bool },
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum RpcChange<'a> {
    Keep,
    Apply {
        status: RpcStatus,
        result: Option<&'a Value>,
        error_code: Option<&'a str>,
    },
}

fn terminal(status: RpcStatus) -> bool {
    matches!(
        status,
        RpcStatus::Succeeded | RpcStatus::Failed | RpcStatus::Cancelled
    )
}

fn apply<'a>(
    status: RpcStatus,
    result: Option<&'a Value>,
    error_code: Option<&'a str>,
) -> RpcChange<'a> {
    RpcChange::Apply {
        status,
        result,
        error_code,
    }
}

/// `cancel_pending` is the persisted intent, independent of the visible status.
pub fn cancel_change(record: &RpcRecord, cancel_pending: bool) -> RpcChange<'static> {
    if terminal(record.status)
        || record.status == RpcStatus::CancelRequested
        || (record.status == RpcStatus::Uncertain && cancel_pending)
    {
        RpcChange::Keep
    } else {
        apply(RpcStatus::CancelRequested, None, None)
    }
}

/// Computes a verdict from the stored snapshot and caller-supplied observation.
/// The caller must atomically persist the verdict and preserve whether a start was observed.
pub fn report_change<'a>(
    record: &RpcRecord,
    was_started: bool,
    cancel_pending: bool,
    now_ms: i64,
    report: RpcReport<'a>,
) -> Result<RpcChange<'a>, BrokerError> {
    match report {
        RpcReport::Running => {
            if record.status == RpcStatus::Accepted
                && !cancel_pending
                && now_ms < record.deadline_ms
            {
                Ok(apply(RpcStatus::Running, None, None))
            } else {
                Ok(RpcChange::Keep)
            }
        }
        RpcReport::Result(value) => {
            if serde_json::to_vec(value)
                .map_err(|_| BrokerError::InvalidInput)?
                .len()
                > 64 * 1024
            {
                return Err(BrokerError::InvalidInput);
            }
            if terminal(record.status) {
                if record.status == RpcStatus::Succeeded && record.result.as_ref() == Some(value) {
                    Ok(RpcChange::Keep)
                } else {
                    Err(BrokerError::ReplyConflict)
                }
            } else {
                Ok(apply(RpcStatus::Succeeded, Some(value), None))
            }
        }
        RpcReport::Error(code) => {
            let mut bytes = code.bytes();
            if code.len() > 64
                || !bytes.next().is_some_and(|b| b.is_ascii_lowercase())
                || !bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            {
                return Err(BrokerError::InvalidInput);
            }
            if terminal(record.status) {
                if record.status == RpcStatus::Failed && record.error_code.as_deref() == Some(code)
                {
                    Ok(RpcChange::Keep)
                } else {
                    Err(BrokerError::ReplyConflict)
                }
            } else {
                Ok(apply(RpcStatus::Failed, None, Some(code)))
            }
        }
        RpcReport::CancelAck { not_started } => {
            if terminal(record.status)
                && (record.status != RpcStatus::Cancelled || not_started == was_started)
            {
                return Err(BrokerError::ReplyConflict);
            }
            if !cancel_pending || not_started == was_started {
                return Err(BrokerError::InvalidInput);
            }
            if record.status == RpcStatus::Cancelled {
                Ok(RpcChange::Keep)
            } else {
                Ok(apply(RpcStatus::Cancelled, None, None))
            }
        }
    }
}

#[cfg(test)]
#[path = "transition.spec.rs"]
mod spec;
