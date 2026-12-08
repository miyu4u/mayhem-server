//! 임대 소유권과 보호 JSON 값의 쓰기 경계. `file:` 키는 파일을 잠그지 않는다.

use std::future::Future;
use std::io::{self, Write};

use serde_json::Value;

use crate::{
    Broker, BrokerError, Incarnation, PrincipalId, SessionId, StoreError,
    caller::{CallerContext, Grant, Scope, SessionActor},
};

mod transition;
pub use transition::check_fence;

pub const MAX_LEASE_KEYS: u64 = 10_000;
const MAX_PAYLOAD_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseAction {
    Claim,
    Renew,
    Release,
    Read,
    Write,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResourceSnapshot {
    pub resource_key: String,
    pub owner: Option<SessionId>,
    pub owner_principal: Option<PrincipalId>,
    pub owner_incarnation: Option<Incarnation>,
    pub expires_at: Option<i64>,
    pub fencing_token: i64,
    pub last_applied_fencing_token: i64,
    /// 보호 값을 읽거나 쓴 호출에만 반환한다. JSON null은 `Some(Value::Null)`이다.
    pub value: Option<Value>,
    pub version: i64,
}

enum Operation {
    Claim {
        expires_at: i64,
    },
    Renew {
        token: i64,
        expires_at: i64,
    },
    Release {
        token: i64,
    },
    Read,
    Write {
        token: i64,
        value: Value,
        json: String,
    },
}

pub struct LeaseRequest<'a> {
    pub actor: SessionActor<'a>,
    pub resource_key: &'a str,
    pub now_ms: i64,
    operation: Operation,
}

/// 저장소가 현재 행에 적용할 변경. `Unchanged`는 행 버전도 바꾸지 않는다.
pub enum LeaseChange {
    Unchanged,
    Claim,
    Renew,
    Release,
    Write { json: String },
}

pub trait LeaseStore: Send + Sync {
    /// 한 트랜잭션에서 시계 전진·현재 세션 검증·scope/key 조회·상태 전이·저장을
    /// 직렬화한다. 거부하면 시계도 롤백하고, 성공은 커밋 후에만 반환한다.
    fn transact_lease(
        &self,
        request: LeaseRequest<'_>,
    ) -> impl Future<Output = Result<ResourceSnapshot, StoreError>> + Send;
}

impl<S: LeaseStore> Broker<S> {
    pub async fn claim_lease(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        key: &str,
        ttl_ms: Option<i64>,
        now_ms: i64,
    ) -> Result<ResourceSnapshot, BrokerError> {
        self.lease(caller, scope, key, now_ms, LeaseAction::Claim, || {
            Ok(Operation::Claim {
                expires_at: deadline(now_ms, ttl_ms)?,
            })
        })
        .await
    }

    pub async fn renew_lease(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        key: &str,
        token: i64,
        ttl_ms: Option<i64>,
        now_ms: i64,
    ) -> Result<ResourceSnapshot, BrokerError> {
        self.lease(caller, scope, key, now_ms, LeaseAction::Renew, || {
            Ok(Operation::Renew {
                token: positive_token(token)?,
                expires_at: deadline(now_ms, ttl_ms)?,
            })
        })
        .await
    }

    pub async fn release_lease(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        key: &str,
        token: i64,
        now_ms: i64,
    ) -> Result<ResourceSnapshot, BrokerError> {
        self.lease(caller, scope, key, now_ms, LeaseAction::Release, || {
            Ok(Operation::Release {
                token: positive_token(token)?,
            })
        })
        .await
    }

    pub async fn read_resource(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        key: &str,
        now_ms: i64,
    ) -> Result<ResourceSnapshot, BrokerError> {
        self.lease(caller, scope, key, now_ms, LeaseAction::Read, || {
            Ok(Operation::Read)
        })
        .await
    }

    pub async fn write_resource(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        key: &str,
        token: i64,
        value: Value,
        now_ms: i64,
    ) -> Result<ResourceSnapshot, BrokerError> {
        self.lease(caller, scope, key, now_ms, LeaseAction::Write, || {
            let token = positive_token(token)?;
            let json = encode_value(&value)?;
            Ok(Operation::Write { token, value, json })
        })
        .await
    }

    async fn lease(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        key: &str,
        now_ms: i64,
        action: LeaseAction,
        prepare: impl FnOnce() -> Result<Operation, BrokerError>,
    ) -> Result<ResourceSnapshot, BrokerError> {
        let actor = caller.authorize_query(scope, Grant::Lease(action))?;
        if now_ms < 0 {
            return Err(BrokerError::InvalidInput);
        }
        validate_key(key, action)?;
        let request = LeaseRequest {
            actor,
            resource_key: key,
            now_ms,
            operation: prepare()?,
        };
        Ok(self.store.transact_lease(request).await?)
    }
}

fn positive_token(token: i64) -> Result<i64, BrokerError> {
    (token > 0)
        .then_some(token)
        .ok_or(BrokerError::InvalidInput)
}

fn deadline(now_ms: i64, ttl_ms: Option<i64>) -> Result<i64, BrokerError> {
    let ttl = ttl_ms.unwrap_or(30_000);
    if !(1..=300_000).contains(&ttl) {
        return Err(BrokerError::InvalidInput);
    }
    Ok(now_ms
        .checked_add(ttl)
        .ok_or(StoreError::DeadlineOverflow)?)
}

fn validate_key(key: &str, action: LeaseAction) -> Result<(), BrokerError> {
    let prefix = match action {
        LeaseAction::Read | LeaseAction::Write => "protected/",
        _ => "leases/",
    };
    let path = key.strip_prefix("file:").unwrap_or(key);
    let bytes = path.as_bytes();
    if key.len() > 1_024 - prefix.len()
        || (key.starts_with("file:") && path.starts_with('~'))
        || (bytes.len() >= 3 && bytes[0].is_ascii_alphabetic() && &bytes[1..3] == b":/")
        || path.split('/').any(|part| matches!(part, "" | "." | ".."))
        || path
            .bytes()
            .any(|b| b.is_ascii_control() || b"\\*?[]{}!()".contains(&b))
    {
        return Err(BrokerError::InvalidInput);
    }
    Ok(())
}

fn encode_value(value: &Value) -> Result<String, StoreError> {
    struct BoundedJson(Vec<u8>);
    impl Write for BoundedJson {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if bytes.len() > MAX_PAYLOAD_BYTES - self.0.len() {
                return Err(io::ErrorKind::FileTooLarge.into());
            }
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut buffer = BoundedJson(Vec::new());
    serde_json::to_writer(&mut buffer, value).map_err(|error| {
        if error.io_error_kind() == Some(io::ErrorKind::FileTooLarge) {
            StoreError::LimitExceeded
        } else {
            StoreError::Failure
        }
    })?;
    String::from_utf8(buffer.0).map_err(|_| StoreError::Failure)
}

#[cfg(test)]
#[path = "leases.spec.rs"]
mod spec;
