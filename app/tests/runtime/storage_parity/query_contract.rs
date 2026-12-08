use mayhem_broker::{
    DirectMessage, Incarnation, PrincipalId, ReceiptReport, ReceiptStage, SessionId, WorkspaceKey,
    caller::{CallerContext, Grant, Scope, SessionActor, SessionBinding, SessionMutation},
    session_query::{CwdFilter, SessionFilters, SessionQuery, SessionQueryStore, SessionVisibility},
    sessions::{
        authorize_introduction_change,
        store::{IntroductionWrite, SessionStore},
    },
    store::{BrokerStore, DirectMessageWrite, ReceiptStore, ReceiptWrite},
};
use mayhem_common::{
    delivery::entity as delivery, session::entity as session, workspace::entity as workspace,
};
use mayhem_core::storage::SeaOrmBrokerStore;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseBackend, EntityTrait, QueryFilter, Set, Statement,
};
use serde_json::json;
use uuid::Uuid;

fn query<'a>(
    scope: &'a Scope,
    visibility: SessionVisibility<'a>,
    after: Option<&'a str>,
) -> SessionQuery<'a> {
    SessionQuery {
        scope,
        visibility,
        actor: None,
        now_ms: 100,
        after,
        page_size: 1,
        filters: SessionFilters::default(),
    }
}

// The caller supplies an already migrated store; independent keys allow sharing a database.
pub async fn run(store: &SeaOrmBrokerStore) {
    let db = store.database();
    let suffix = Uuid::new_v4().to_string();
    let workspace_key = format!("query-contract-{suffix}");
    let workspace_id = workspace::Entity::insert(workspace::ActiveModel {
        _created_at: Set(1),
        _updated_at: Set(1),
        workspace_key: Set(workspace_key.clone()),
        ..Default::default()
    })
    .exec(db)
    .await
    .unwrap()
    .last_insert_id;
    let scope = Scope {
        workspace: WorkspaceKey::new(workspace_key),
        profile: "query-contract".into(),
    };
    let sender_id = SessionId::new(format!("query-sender-{suffix}"));
    let recipient_id = SessionId::new(format!("query-recipient-{suffix}"));
    for (id, principal, cwd) in [
        (&sender_id, "query-alice", "/work tree"),
        (&recipient_id, "query-bob", "/work tree/other"),
    ] {
        session::Entity::insert(session::ActiveModel {
            _created_at: Set(1),
            _updated_at: Set(1),
            session_key: Set(id.as_str().to_owned()),
            principal: Set(principal.into()),
            ref_workspace_id: Set(workspace_id),
            profile: Set(scope.profile.clone()),
            host_kind: Set("OMP".into()),
            machine_name: Set(Some("desk".into())),
            cwd: Set(Some(cwd.into())),
            capabilities: Set(json!(["messages.receipt.processed"])),
            incarnation: Set(1),
            status: Set("ONLINE".into()),
            last_heartbeat_at: Set(1),
            expires_at: Set(i64::MAX),
            introduction: Set(Some("initial".into())),
            introduction_updated_at: Set(Some(1)),
            ..Default::default()
        })
        .exec(db)
        .await
        .unwrap();
    }
    let sender = CallerContext {
        principal: PrincipalId::new("query-alice"),
        scope: scope.clone(),
        grants: vec![Grant::MutateSession(SessionMutation::UpdateIntroduction)],
        session: Some(SessionBinding {
            session_id: sender_id.clone(),
            incarnation: Incarnation::new(1).unwrap(),
        }),
    };
    for n in 1..=11 {
        let text = format!("change-{n}");
        let (actor, introduction) = authorize_introduction_change(&sender, &scope, &text).unwrap();
        let result = store
            .update_session_introduction(IntroductionWrite {
                actor,
                introduction,
                now_ms: 100,
            })
            .await
            .unwrap();
        assert_eq!(result.introduction_history.len(), n.min(3));
    }
    let backend = db.get_database_backend();
    let sql = match backend {
        DatabaseBackend::Postgres => {
            "SELECT COUNT(*) AS count FROM session_introduction_history h JOIN sessions s ON s.id = h.ref_session_id WHERE s.session_key = $1"
        }
        _ => {
            "SELECT COUNT(*) AS count FROM session_introduction_history h JOIN sessions s ON s.id = h.ref_session_id WHERE s.session_key = ?"
        }
    };
    let count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            backend,
            sql,
            [sender_id.as_str().to_owned().into()],
        ))
        .await
        .unwrap()
        .unwrap()
        .try_get("", "count")
        .unwrap();
    assert_eq!(count, 10);

    let empty = store
        .read_session_page(query(&scope, SessionVisibility::Only(vec![]), None))
        .await
        .unwrap()
        .unwrap();
    assert!(empty.items.is_empty());
    let allowed = store
        .read_session_page(query(
            &scope,
            SessionVisibility::Only(vec![&sender_id]),
            None,
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(allowed.items.len(), 1);
    assert_eq!(allowed.items[0].session_id, sender_id);
    assert!(!allowed.has_more);
    let changes: Vec<_> = allowed.items[0]
        .introduction_history
        .iter()
        .map(|item| item.introduction.as_str())
        .collect();
    assert_eq!(changes, ["change-11", "change-10", "change-9"]);
    let page = store
        .read_session_page(query(&scope, SessionVisibility::All, None))
        .await
        .unwrap()
        .unwrap();
    assert!(page.has_more);
    let next = store
        .read_session_page(query(
            &scope,
            SessionVisibility::All,
            Some(sender_id.as_str()),
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.items[0].session_id, recipient_id);
    let on_desk = SessionFilters {
        machine_name: Some("desk"),
        active_only: true,
        ..SessionFilters::default()
    };
    let first_on_desk = store
        .read_session_page(SessionQuery {
            filters: on_desk,
            ..query(&scope, SessionVisibility::All, None)
        })
        .await.unwrap().unwrap();
    assert!(first_on_desk.has_more);
    assert_eq!(first_on_desk.items[0].session_id, sender_id);
    let last_on_desk = store
        .read_session_page(SessionQuery {
            filters: on_desk,
            ..query(&scope, SessionVisibility::All, Some(sender_id.as_str()))
        })
        .await.unwrap().unwrap();
    assert!(!last_on_desk.has_more);
    assert_eq!(last_on_desk.items[0].session_id, recipient_id);
    let filters = SessionFilters {
        machine_name: Some("desk"),
        cwd: CwdFilter::Exact("/work tree"),
        ..SessionFilters::default()
    };
    let filtered = store
        .read_session_page(SessionQuery {
            filters,
            ..query(&scope, SessionVisibility::All, None)
        })
        .await.unwrap().unwrap();
    assert!(!filtered.has_more);
    assert_eq!(filtered.items[0].session_id, sender_id);
    assert_eq!(filtered.items[0].cwd.as_deref(), Some("/work tree"));
    let invisible = store
        .read_session_page(SessionQuery {
            filters,
            ..query(&scope, SessionVisibility::Only(vec![&recipient_id]), None)
        })
        .await.unwrap().unwrap();
    assert!(!invisible.has_more);
    assert!(invisible.items.is_empty());
    assert!(
        store
            .read_session_page(query(
                &scope,
                SessionVisibility::Only(vec![&sender_id]),
                Some(recipient_id.as_str())
            ))
            .await
            .unwrap()
            .is_none()
    );

    let sender_actor = SessionActor {
        principal: &sender.principal,
        scope: &scope,
        binding: sender.session.as_ref().unwrap(),
    };
    let accepted = store
        .commit_direct_message(DirectMessageWrite {
            sender: sender_actor,
            message: DirectMessage {
                idempotency_key: "query-contract",
                recipient_session_id: &recipient_id,
                text: "hello",
                expires_at_ms: i64::MAX,
            },
        })
        .await
        .unwrap();
    let recipient_principal = PrincipalId::new("query-bob");
    let recipient_binding = SessionBinding {
        session_id: recipient_id,
        incarnation: Incarnation::new(1).unwrap(),
    };
    let recipient_actor = SessionActor {
        principal: &recipient_principal,
        scope: &scope,
        binding: &recipient_binding,
    };
    let null = serde_json::Value::Null;
    let delivered = ReceiptReport {
        delivery_id: &accepted.delivery_id,
        stage: ReceiptStage::Delivered,
        evidence: &null,
    };
    let first = store
        .commit_receipt(ReceiptWrite {
            actor: recipient_actor,
            report: delivered,
        })
        .await
        .unwrap();
    let retry = store
        .commit_receipt(ReceiptWrite {
            actor: recipient_actor,
            report: delivered,
        })
        .await
        .unwrap();
    assert_eq!(retry.last_receipt_at, first.last_receipt_at);
    let proof = json!({"event_id": "query-event", "nested": {"null": null, "count": 2}});
    store
        .commit_receipt(ReceiptWrite {
            actor: recipient_actor,
            report: ReceiptReport {
                delivery_id: &accepted.delivery_id,
                stage: ReceiptStage::Processed,
                evidence: &proof,
            },
        })
        .await
        .unwrap();
    let row = delivery::Entity::find()
        .filter(delivery::Column::DeliveryKey.eq(accepted.delivery_id.as_str()))
        .one(db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.stage, "PROCESSED");
    assert_eq!(row._version, 3);
    assert_eq!(row.receipt_history.as_array().unwrap().len(), 2);
    assert_eq!(row.receipt_history[0]["evidence"], null);
    assert_eq!(row.receipt_history[1]["evidence"], proof);
    assert_eq!(row.receipt_history[1]["incarnation"], 1);
}
