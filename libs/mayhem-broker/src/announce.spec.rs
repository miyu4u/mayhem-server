use super::*;
use crate::{
    Incarnation, PrincipalId, WorkspaceKey,
    caller::{Grant, SessionBinding},
};

#[test]
fn a_cursor_cannot_skip_events_or_change_reader_view() {
    let key = [7; 32];
    let mut reader = CallerContext {
        principal: PrincipalId::new("reader"),
        scope: Scope {
            workspace: WorkspaceKey::new("team"),
            profile: "one".into(),
        },
        session: None,
        grants: vec![Grant::ReadSession(SessionId::new("a"))],
    };
    let cursors = |reader: &CallerContext| {
        Cursors::new(
            &key,
            reader,
            &SessionVisibility::for_caller(reader).unwrap(),
        )
    };
    let original = cursors(&reader);
    let cursor = original.encode(b"changes", "10".into());
    let forged = cursor.replacen("10.", "99.", 1);
    assert_eq!(
        original.decode(b"changes", &forged),
        Err(BrokerError::CursorExpired)
    );
    assert_eq!(
        original.decode(b"snapshot", &cursor),
        Err(BrokerError::CursorExpired)
    );

    // 같은 DB 키에서 같은 실효 권한 집합은 순서나 중복에 영향을 받지 않는다.
    reader.grants.push(Grant::ReadSession(SessionId::new("a")));
    assert_eq!(cursors(&reader).decode(b"changes", &cursor), Ok("10"));
    reader.grants.push(Grant::ReadSessions);
    assert_eq!(
        cursors(&reader).decode(b"changes", &cursor),
        Err(BrokerError::CursorExpired)
    );
    reader.grants.pop();
    reader.session = Some(SessionBinding {
        session_id: SessionId::new("self"),
        incarnation: Incarnation::new(1).unwrap(),
    });
    assert_eq!(
        cursors(&reader).decode(b"changes", &cursor),
        Err(BrokerError::CursorExpired)
    );
    let bound = cursors(&reader).encode(b"changes", "10".into());
    reader.session.as_mut().unwrap().incarnation = Incarnation::new(2).unwrap();
    assert_eq!(
        cursors(&reader).decode(b"changes", &bound),
        Err(BrokerError::CursorExpired)
    );
    reader.session = None;
    reader.scope.profile = "two".into();
    assert_eq!(
        cursors(&reader).decode(b"changes", &cursor),
        Err(BrokerError::CursorExpired)
    );
    reader.scope.profile = "one".into();
    reader.principal = PrincipalId::new("other");
    assert_eq!(
        cursors(&reader).decode(b"changes", &cursor),
        Err(BrokerError::CursorExpired)
    );
}
