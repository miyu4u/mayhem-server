use std::future::Future;

use crate::{
    DirectMessage, MessageAccepted, ReceiptAccepted, ReceiptReport, StoreError, Version,
    caller::SessionActor, sessions::SessionMetadata,
};

#[derive(Clone, Copy, Debug)]
pub struct ReceiptWrite<'a> {
    pub actor: SessionActor<'a>,
    pub report: ReceiptReport<'a>,
}

pub trait ReceiptStore: Send + Sync {
    /// 권한이 있는 현재 세션·전달 세대와 capability·관측 근거를 같은 트랜잭션에서
    /// 확인한다. 새 단계일 때만 이력과 시각을 함께 커밋한다.
    fn commit_receipt(
        &self,
        write: ReceiptWrite<'_>,
    ) -> impl Future<Output = Result<ReceiptAccepted, StoreError>> + Send;
}

#[derive(Clone, Copy, Debug)]
pub struct DirectMessageWrite<'a> {
    pub sender: SessionActor<'a>,
    pub message: DirectMessage<'a>,
}

#[derive(Clone, Copy, Debug)]
pub struct SessionHeartbeatWrite<'a> {
    pub actor: SessionActor<'a>,
    pub expected_version: Option<Version>,
    pub heartbeat_at_ms: i64,
    pub expires_at_ms: i64,
    pub reconnect_until_ms: i64,
    pub metadata: SessionMetadata<'a>,
}

pub trait BrokerStore: Send + Sync {
    /// 한 트랜잭션에서 발신 세션의 principal·scope·현재 세대와 연결 상태를 먼저 확인한다.
    /// 같은 직접 발행 키를 찾으면 정확히 같은 대상 ID와 본문에 기존 접수 ID를
    /// 반환하고, 의미가 다르면 `StoreError::IdempotencyConflict`를 반환한다.
    /// 재호출에는 현재 발신 세대가 필요하며 최초 접수의 세대와 만료는 유지한다.
    /// 동시 호출도 같은 기존 접수를 재사용한다.
    ///
    /// 새 키는 scope 내 수신 세션·세대를 확인한 후 메시지, 멱등 기록,
    /// 초기 `inbox` 전달을 함께 커밋한다. 수락 시각은 서버 시계에서
    /// 얻고 `expires_at_ms`를 메시지와 전달의 만료로 저장한다. ID는 커밋 후에
    /// 반환하고, 실패에는 부분 기록을 남기지 않는다.
    fn commit_direct_message(
        &self,
        write: DirectMessageWrite<'_>,
    ) -> impl Future<Output = Result<MessageAccepted, StoreError>> + Send;

    /// principal·scope·세대와 presence를 확인한다. `expected_version`이
    /// 없으면 같은 트랜잭션에서 읽은 버전을 사용한다. 제공된 메타데이터,
    /// heartbeat·만료 시각과 변경 버전을 함께 커밋하고 버전을 반환한다.
    /// 세션 또는 principal·scope가 일치하지 않으면 `NotFound`, 세대가 다르면
    /// `StaleIncarnation`, 버전이 다르면 `VersionConflict`다. 충돌 시 덮어쓰지 않는다.
    fn compare_and_set_session_heartbeat(
        &self,
        write: SessionHeartbeatWrite<'_>,
    ) -> impl Future<Output = Result<Version, StoreError>> + Send;
}
