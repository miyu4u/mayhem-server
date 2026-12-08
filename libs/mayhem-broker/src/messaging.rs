use crate::{
    Broker, BrokerError, DeliveryId, MessageId, SessionId,
    caller::{CallerContext, Scope},
    store::{BrokerStore, DirectMessageWrite},
};

pub(crate) mod receipt;

#[derive(Clone, Copy, Debug)]
pub struct DirectMessage<'a> {
    /// 발신 세션에서 논리 요청을 식별하는 키. 재호출은 원래 값을 사용한다.
    pub idempotency_key: &'a str,
    pub recipient_session_id: &'a SessionId,
    pub text: &'a str,
    /// 업무 호출자가 정한 새 접수의 만료 시각(UTC Unix 밀리초).
    pub expires_at_ms: i64,
}

/// 커밋된 저장 접수의 식별자. 수신 영수증은 별도 보고로 기록한다.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageAccepted {
    pub message_id: MessageId,
    pub delivery_id: DeliveryId,
}

impl<S: BrokerStore> Broker<S> {
    /// 직접 메시지를 처음 접수하거나 같은 논리 요청의 기존 접수를 반환한다.
    pub async fn commit_direct_message(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        message: DirectMessage<'_>,
    ) -> Result<MessageAccepted, BrokerError> {
        let sender = caller.authorize_direct(scope, message.recipient_session_id)?;
        if message.idempotency_key.trim().is_empty()
            || message.recipient_session_id.as_str().trim().is_empty()
            || message.text.trim().is_empty()
        {
            return Err(BrokerError::InvalidInput);
        }
        Ok(self
            .store
            .commit_direct_message(DirectMessageWrite { sender, message })
            .await?)
    }
}

#[cfg(test)]
#[path = "messaging.spec.rs"]
mod spec;
