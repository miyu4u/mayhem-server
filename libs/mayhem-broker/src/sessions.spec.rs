use crate::{
    Incarnation, PrincipalId, WorkspaceKey,
    caller::{Grant, SessionBinding},
};

use super::*;

fn caller(grant: Grant) -> CallerContext {
    CallerContext {
        principal: PrincipalId::new("reviewer"),
        scope: Scope {
            workspace: WorkspaceKey::new("team-a"),
            profile: "default".into(),
        },
        grants: vec![grant],
        session: None,
    }
}

fn binding() -> SessionBinding {
    SessionBinding {
        session_id: SessionId::new("ses_00000000-0000-4000-8000-000000000001"),
        incarnation: Incarnation::new(3).unwrap(),
    }
}

#[test]
fn new_registration_accepts_absence_and_normalizes_a_supplied_introduction() {
    let caller = caller(Grant::RegisterSession);
    let registration =
        SessionRegistration::authorize(&caller, &caller.scope, Some("  리뷰 담당\n"), None, None)
            .ok()
            .unwrap();
    let SessionRegistration::New { introduction } = registration else {
        panic!("expected new registration");
    };
    assert_eq!(introduction.unwrap().as_str(), "리뷰 담당");
    assert!(matches!(
        SessionRegistration::authorize(&caller, &caller.scope, None, None, None),
        Ok(SessionRegistration::New { introduction: None })
    ));

    for invalid in [Some(""), Some("\t \u{3000}\n")] {
        assert_eq!(
            SessionRegistration::authorize(&caller, &caller.scope, invalid, None, None).err(),
            Some(BrokerError::InvalidInput)
        );
    }
}

#[test]
fn resume_requires_original_address_and_issued_secret_without_new_introduction() {
    let caller = caller(Grant::RegisterSession);
    let binding = binding();
    let session = &binding.session_id;
    let secret = "ab".repeat(32);
    let registration =
        SessionRegistration::authorize(&caller, &caller.scope, None, Some(session), Some(&secret))
            .ok()
            .unwrap();
    let SessionRegistration::Resume {
        session_id,
        resume_secret,
    } = registration
    else {
        panic!("expected resume");
    };
    assert_eq!(session_id, session);
    assert!(resume_secret.expose() == secret);

    let malformed = "zz".repeat(32);
    for (introduction, session_id, resume_secret) in [
        (None, Some(session), None),
        (None, None, Some(secret.as_str())),
        (None, Some(session), Some(malformed.as_str())),
        (Some("다른 소개"), Some(session), Some(secret.as_str())),
    ] {
        assert_eq!(
            SessionRegistration::authorize(
                &caller,
                &caller.scope,
                introduction,
                session_id,
                resume_secret,
            )
            .err(),
            Some(BrokerError::InvalidInput)
        );
    }
}

#[test]
fn registration_requires_its_own_grant_and_exact_scope() {
    let mut caller = caller(Grant::MutateSession(SessionMutation::UpdateIntroduction));
    assert_eq!(
        SessionRegistration::authorize(&caller, &caller.scope, Some("리뷰 담당"), None, None).err(),
        Some(BrokerError::GrantDenied)
    );

    caller.grants = vec![Grant::RegisterSession];
    let foreign = Scope {
        profile: "private".into(),
        ..caller.scope.clone()
    };
    assert_eq!(
        SessionRegistration::authorize(&caller, &foreign, Some("리뷰 담당"), None, None).err(),
        Some(BrokerError::ScopeDenied)
    );

    caller.session = Some(binding());
    assert_eq!(
        SessionRegistration::authorize(&caller, &caller.scope, Some("리뷰 담당"), None, None).err(),
        Some(BrokerError::InvalidInput)
    );
}

#[test]
fn introduction_change_requires_the_current_callers_own_action_and_binding() {
    let mut caller = caller(Grant::MutateSession(SessionMutation::UpdateIntroduction));
    assert_eq!(
        authorize_introduction_change(&caller, &caller.scope, "리뷰 담당").err(),
        Some(BrokerError::SessionRequired)
    );

    caller.session = Some(binding());
    let (actor, introduction) =
        authorize_introduction_change(&caller, &caller.scope, "  리뷰 담당  ").unwrap();
    assert_eq!(actor.principal, &caller.principal);
    assert_eq!(Some(actor.binding), caller.session.as_ref());
    assert_eq!(introduction.as_str(), "리뷰 담당");
    assert_eq!(
        authorize_introduction_change(&caller, &caller.scope, " \n ").err(),
        Some(BrokerError::InvalidInput)
    );
    for action in [SessionMutation::Heartbeat, SessionMutation::Close] {
        assert_eq!(
            caller
                .authorize_session_mutation(&caller.scope, action)
                .err(),
            Some(BrokerError::GrantDenied)
        );
    }

    let foreign = Scope {
        workspace: WorkspaceKey::new("team-b"),
        ..caller.scope.clone()
    };
    assert_eq!(
        authorize_introduction_change(&caller, &foreign, "리뷰 담당").err(),
        Some(BrokerError::ScopeDenied)
    );
}

#[test]
fn heartbeat_and_close_each_authorize_only_their_own_bound_action() {
    for (allow, deny) in [
        (SessionMutation::Heartbeat, SessionMutation::Close),
        (SessionMutation::Close, SessionMutation::Heartbeat),
    ] {
        let mut caller = caller(Grant::MutateSession(allow));
        caller.session = Some(binding());
        let actor = caller
            .authorize_session_mutation(&caller.scope, allow)
            .unwrap();
        assert_eq!(Some(actor.binding), caller.session.as_ref());
        assert_eq!(
            caller.authorize_session_mutation(&caller.scope, deny).err(),
            Some(BrokerError::GrantDenied)
        );
    }
}

#[test]
fn resume_credential_uses_sha256_over_decoded_bytes_and_redacts_debug() {
    let secret = ResumeSecret::parse(&"00".repeat(32)).unwrap();
    let expected =
        hex::decode("66687aadf862bd776c8fc18b8e9f8e20089714856ee233b3902a591d0d5f2925").unwrap();
    assert!(secret.digest().matches(&expected));
    assert!(!secret.digest().matches(&expected[..31]));
    assert!(!secret.digest().matches(&[0; 32]));
    assert_eq!(format!("{secret:?}"), "ResumeSecret([REDACTED])");
}
