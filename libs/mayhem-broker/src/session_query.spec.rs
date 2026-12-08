use std::{
    future::Future,
    pin::pin,
    task::{Context, Poll, Waker},
};

use super::*;
use crate::{Incarnation, PrincipalId, WorkspaceKey, caller::SessionBinding};

struct MemoryStore(Vec<(Scope, SessionId)>);

impl SessionQueryStore for MemoryStore {
    async fn read_session_page(
        &self,
        query: SessionQuery<'_>,
    ) -> Result<Option<SessionQueryRows>, StoreError> {
        let mut visible = self.0.iter().filter_map(|(scope, session_id)| {
            let granted = match &query.visibility {
                SessionVisibility::All => true,
                SessionVisibility::Only(ids) => ids.contains(&session_id),
            };
            (scope == query.scope
                && granted
                && query.actor.map(|actor| &actor.binding.session_id) != Some(session_id))
            .then_some(session_id)
        });
        if let Some(after) = query.after {
            if !visible.any(|key| key.as_str() == after) {
                return Ok(None);
            }
        }
        let items = visible
            .by_ref()
            .take(query.page_size)
            .map(|session_id| DiscoveredSession {
                session_id: session_id.clone(),
                machine_name: None,
                cwd: None,
                introduction: None,
                introduction_updated_at_ms: None,
                introduction_history: vec![],
            })
            .collect();
        Ok(Some(SessionQueryRows {
            items,
            has_more: visible.next().is_some(),
        }))
    }
}

fn resolve<T>(future: impl Future<Output = T>) -> T {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(result) => result,
        Poll::Pending => panic!("memory store unexpectedly suspended"),
    }
}

fn scope(workspace: &str, profile: &str) -> Scope {
    Scope {
        workspace: WorkspaceKey::new(workspace),
        profile: profile.into(),
    }
}

fn caller(scope: Scope, grants: Vec<Grant>) -> CallerContext {
    CallerContext {
        principal: PrincipalId::new("reader"),
        scope,
        grants,
        session: None,
    }
}

#[test]
fn pages_only_authorized_peers_and_does_not_count_hidden_trailing_rows() {
    let current = scope("team-a", "default");
    let other_profile = scope("team-a", "other");
    let other_workspace = scope("team-b", "default");
    let mut caller = caller(current.clone(), vec![]);
    let own = SessionId::new("self");
    caller.session = Some(SessionBinding {
        session_id: own.clone(),
        incarnation: Incarnation::new(1).unwrap(),
    });
    caller.grants.push(Grant::ReadSession(own.clone()));
    let mut rows = vec![(current.clone(), own)];
    let expected: Vec<_> = (0..=SESSION_PAGE_SIZE)
        .map(|n| {
            let allowed = SessionId::new(format!("allowed-{n}"));
            let unrelated = SessionId::new(format!("unrelated-{n}"));
            let other = SessionId::new(format!("other-{n}"));
            caller.grants.push(Grant::ReadSession(allowed.clone()));
            caller.grants.push(Grant::ReadSession(other.clone()));
            rows.extend([
                (other_workspace.clone(), other),
                (current.clone(), allowed.clone()),
                (
                    other_profile.clone(),
                    SessionId::new(format!("profile-{n}")),
                ),
                (current.clone(), unrelated),
            ]);
            allowed
        })
        .collect();
    let broker = Broker::new(MemoryStore(rows));

    let first = resolve(broker.list_sessions(&caller, &current, None, 1)).unwrap();
    assert!(first.has_more);
    assert_eq!(first.items.len(), SESSION_PAGE_SIZE);
    let last =
        resolve(broker.list_sessions(&caller, &current, first.next_cursor.as_deref(), 1)).unwrap();
    assert!(!last.has_more);
    assert_eq!(last.next_cursor, None);
    assert_eq!(
        first
            .items
            .into_iter()
            .chain(last.items)
            .map(|row| row.session_id)
            .collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn cursor_cannot_resume_another_scope_or_a_now_hidden_anchor() {
    let first_scope = scope("team-a", "default");
    let second_scope = scope("team-a", "other");
    let rows = (0..=SESSION_PAGE_SIZE)
        .flat_map(|n| {
            [
                (first_scope.clone(), SessionId::new(format!("a-{n}"))),
                (second_scope.clone(), SessionId::new(format!("b-{n}"))),
            ]
        })
        .collect();
    let broker = Broker::new(MemoryStore(rows));
    let mut reader = caller(first_scope.clone(), vec![Grant::ReadSessions]);
    let first = resolve(broker.list_sessions(&reader, &first_scope, None, 1)).unwrap();
    let cursor = first.next_cursor.as_deref();

    assert_eq!(
        resolve(broker.list_sessions(&reader, &second_scope, cursor, 1)),
        Err(BrokerError::ScopeDenied)
    );
    assert_eq!(
        resolve(broker.list_sessions(
            &caller(second_scope.clone(), vec![Grant::ReadSessions]),
            &second_scope,
            cursor,
            1
        )),
        Err(BrokerError::CursorExpired)
    );
    reader.grants = vec![
        Grant::ReadSession(SessionId::new("a-49")),
        Grant::ReadSession(SessionId::new("a-50")),
    ];
    assert_eq!(
        resolve(broker.list_sessions(&reader, &first_scope, cursor, 1)),
        Err(BrokerError::CursorExpired),
        "a changed filter invalidates a cursor even if its anchor is still visible"
    );
    reader.grants = vec![Grant::ReadSession(SessionId::new("a-0"))];
    assert_eq!(
        resolve(broker.list_sessions(&reader, &first_scope, cursor, 1)),
        Err(BrokerError::CursorExpired)
    );
    assert_eq!(
        resolve(broker.list_sessions(&reader, &first_scope, Some("inbox:v1:a-0"), 1)),
        Err(BrokerError::CursorExpired)
    );
}

#[test]
fn grant_without_a_visible_match_yields_an_empty_page_but_send_grant_cannot_list() {
    let current = scope("team-a", "default");
    let hidden = SessionId::new("other-profile");
    let broker = Broker::new(MemoryStore(vec![(
        scope("team-a", "other"),
        hidden.clone(),
    )]));
    let mut reader = caller(current.clone(), vec![Grant::ReadSession(hidden)]);
    assert_eq!(
        resolve(broker.list_sessions(&reader, &current, None, 1)).unwrap(),
        SessionPage {
            items: vec![],
            next_cursor: None,
            has_more: false,
        }
    );
    reader.grants = vec![Grant::SendDirect];
    assert_eq!(
        resolve(broker.list_sessions(&reader, &current, None, 1)),
        Err(BrokerError::GrantDenied)
    );
}
