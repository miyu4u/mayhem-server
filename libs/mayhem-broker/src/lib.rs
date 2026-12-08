//! Core에서 인증한 호출을 받아 주입된 저장 포트로 업무를 수행한다.

pub mod announce;
pub mod caller;
pub mod inbox_query;
pub mod leases;
pub mod rpc;
pub mod session_query;
pub mod sessions;
pub mod store;
pub mod topics;

mod error;
mod ids;
mod messaging;

pub use error::{BrokerError, StoreError};
pub use ids::{
    DeliveryId, Incarnation, MessageId, PrincipalId, RequestId, SessionId, Version, WorkspaceKey,
};
pub use inbox_query::{InboxItem, InboxPage, InboxQueryStore, InboxRows, MessageStatus};
pub use messaging::receipt::{ReceiptAccepted, ReceiptReport, ReceiptStage};
pub use messaging::{DirectMessage, MessageAccepted};

/// Core가 구현한 저장소와 조립하는 업무 서비스.
pub struct Broker<S> {
    store: S,
}

impl<S> Broker<S> {
    pub fn new(store: S) -> Self {
        Self { store }
    }
}
