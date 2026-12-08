use super::*;
use crate::{Incarnation, PrincipalId, SessionId, WorkspaceKey, caller::SessionBinding};
use std::{
    future::Future,
    pin::pin,
    sync::atomic::{AtomicUsize, Ordering},
    task::{Context, Poll, Waker},
};

struct Mock {
    calls: AtomicUsize,
    ids: Vec<&'static str>,
}
impl InboxQueryStore for Mock {
    async fn read_inbox_rows(
        &self,
        _: SessionActor<'_>,
        _: bool,
        after: Option<&DeliveryId>,
        limit: usize,
    ) -> Result<Option<InboxRows>, StoreError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let start = match after {
            Some(id) => match self.ids.iter().position(|value| *value == id.as_str()) {
                Some(i) => i + 1,
                None => return Ok(None),
            },
            None => 0,
        };
        let items = self
            .ids
            .iter()
            .skip(start)
            .take(limit)
            .map(|id| InboxItem {
                delivery_id: DeliveryId::new(*id),
                message_id: MessageId::new(format!("m-{id}")),
                payload: serde_json::json!({"text":"hello"}),
            })
            .collect();
        Ok(Some(InboxRows {
            items,
            has_more: start + limit < self.ids.len(),
        }))
    }
    async fn read_message_status(
        &self,
        _: SessionActor<'_>,
        id: &MessageId,
    ) -> Result<MessageStatus, StoreError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(MessageStatus {
            message_id: id.clone(),
            delivery_id: DeliveryId::new("d1"),
            status: "sent".into(),
            stage: "accepted".into(),
            receipt_history: serde_json::json!([]),
            last_receipt_at: None,
        })
    }
}
fn resolve<T>(future: impl Future<Output = T>) -> T {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("unexpected pending"),
    }
}
fn caller() -> CallerContext {
    CallerContext {
        principal: PrincipalId::new("p"),
        scope: Scope {
            workspace: WorkspaceKey::new("w"),
            profile: "profile".into(),
        },
        grants: vec![Grant::ReadInbox, Grant::ReadMessageStatus],
        session: Some(SessionBinding {
            session_id: SessionId::new("s"),
            incarnation: Incarnation::new(1).unwrap(),
        }),
    }
}
fn broker() -> Broker<Mock> {
    Broker::new(Mock {
        calls: AtomicUsize::new(0),
        ids: vec!["d1", "d2", "d3"],
    })
}

#[test]
fn pages_resume_from_last_returned_delivery_with_changeable_size() {
    let b = broker();
    let c = caller();
    let first = resolve(b.read_inbox(&c, &c.scope, false, None, 1)).unwrap();
    assert_eq!(first.items[0].delivery_id, DeliveryId::new("d1"));
    assert!(first.has_more);
    let last = resolve(b.read_inbox(&c, &c.scope, false, first.next_cursor.as_deref(), 2)).unwrap();
    assert_eq!(
        last.items
            .iter()
            .map(|i| i.delivery_id.as_str())
            .collect::<Vec<_>>(),
        vec!["d2", "d3"]
    );
    assert!(!last.has_more);
    assert_eq!(last.next_cursor, None);
}

#[test]
fn rejects_cross_query_malformed_and_missing_anchors() {
    let b = broker();
    let c = caller();
    let first = resolve(b.read_inbox(&c, &c.scope, false, None, 1)).unwrap();
    let cursor = first.next_cursor.unwrap();
    assert_eq!(
        resolve(b.read_inbox(&c, &c.scope, true, Some(&cursor), 1)),
        Err(BrokerError::CursorExpired)
    );
    let mut other = caller();
    other.principal = PrincipalId::new("other");
    assert_eq!(
        resolve(b.read_inbox(&other, &other.scope, false, Some(&cursor), 1)),
        Err(BrokerError::CursorExpired)
    );
    other = caller();
    other.session.as_mut().unwrap().session_id = SessionId::new("other");
    assert_eq!(
        resolve(b.read_inbox(&other, &other.scope, false, Some(&cursor), 1)),
        Err(BrokerError::CursorExpired)
    );
    other = caller();
    other.scope.profile = "other".into();
    assert_eq!(
        resolve(b.read_inbox(&other, &other.scope, false, Some(&cursor), 1)),
        Err(BrokerError::CursorExpired)
    );
    assert_eq!(
        resolve(b.read_inbox(&c, &c.scope, false, Some("sessions:v1:bad"), 1)),
        Err(BrokerError::CursorExpired)
    );
    let empty = Broker::new(Mock {
        calls: AtomicUsize::new(0),
        ids: vec![],
    });
    assert_eq!(
        resolve(empty.read_inbox(&c, &c.scope, false, Some(&cursor), 1)),
        Err(BrokerError::CursorExpired)
    );
}

#[test]
fn each_operation_requires_scope_grant_and_session_before_store_access() {
    let b = broker();
    let mut c = caller();
    let scope = c.scope.clone();
    let wrong = Scope {
        workspace: WorkspaceKey::new("other"),
        profile: scope.profile.clone(),
    };
    assert_eq!(
        resolve(b.read_inbox(&c, &wrong, false, None, 1)),
        Err(BrokerError::ScopeDenied)
    );
    c.grants.clear();
    assert_eq!(
        resolve(b.read_inbox(&c, &scope, false, None, 1)),
        Err(BrokerError::GrantDenied)
    );
    assert_eq!(
        resolve(b.message_status(&c, &scope, &MessageId::new("m"))),
        Err(BrokerError::GrantDenied)
    );
    c = caller();
    c.session = None;
    assert_eq!(
        resolve(b.read_inbox(&c, &scope, false, None, 1)),
        Err(BrokerError::SessionRequired)
    );
    assert_eq!(
        resolve(b.message_status(&c, &scope, &MessageId::new("m"))),
        Err(BrokerError::SessionRequired)
    );
    assert_eq!(b.store.calls.load(Ordering::SeqCst), 0);
}

#[test]
fn validates_limits_and_dispatches_status_queries() {
    let b = broker();
    let c = caller();
    for limit in [0, 101] {
        assert_eq!(
            resolve(b.read_inbox(&c, &c.scope, false, None, limit)),
            Err(BrokerError::InvalidInput)
        );
    }
    assert!(resolve(b.read_inbox(&c, &c.scope, false, None, 100)).is_ok());
    assert_eq!(
        resolve(b.message_status(&c, &c.scope, &MessageId::new("m")))
            .unwrap()
            .message_id,
        MessageId::new("m")
    );
}
