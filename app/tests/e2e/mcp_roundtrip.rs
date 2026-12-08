use hyper::Method;
use sea_orm::sqlx::{self, Row};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    client::{BASE, DirectMcp, OPS},
    process::{Fixture, Process},
    wire,
};

mod inbox_budget;
mod introduction;
mod recovery;

const WORKSPACE: &str = "direct-e2e";
const PROFILE: &str = "default";
const ALICE: &str = "client-alice";
const BOB: &str = "client-bob";

struct Credentials {
    alice: String,
    bob: String,
}

struct Session {
    id: String,
    incarnation: i64,
    resume_secret: String,
}

impl Session {
    fn context(&self, idempotency_key: Option<&str>) -> Value {
        let mut context = json!({
            "scope": scope(), "session_id": self.id, "incarnation": self.incarnation
        });
        if let Some(key) = idempotency_key {
            context["idempotency_key"] = json!(key);
        }
        context
    }
}

fn scope() -> Value {
    json!({"workspace": WORKSPACE, "profile": PROFILE})
}

fn invoke(tool: &str, action: &str, resource: Option<(&str, &str)>) -> Value {
    let mut value = json!({"tool": tool, "action": action});
    if let Some((kind, relation)) = resource {
        value["resource"] = json!({"kind": kind, "relation": relation});
    }
    value
}

async fn setup() -> (Fixture, Process, Credentials) {
    setup_with_direct_only(false).await
}

async fn setup_with_direct_only(direct_only: bool) -> (Fixture, Process, Credentials) {
    let credentials = Credentials {
        alice: format!("direct-{}", Uuid::new_v4().simple()),
        bob: format!("direct-{}", Uuid::new_v4().simple()),
    };
    assert!(credentials.alice != credentials.bob);
    let mut base = vec![
        invoke(BASE, "inbox", Some(("session", "own_session"))),
        invoke(BASE, "reply", Some(("request", "rpc_party"))),
        invoke(BASE, "status", Some(("request", "rpc_party"))),
        invoke(OPS, "sessions.register", None),
    ];
    if !direct_only {
        base.extend([
            invoke(BASE, "list", None),
            invoke(
                OPS,
                "sessions.update_introduction",
                Some(("session", "own_session")),
            ),
            invoke(OPS, "messages.ack", Some(("delivery", "own_delivery"))),
            invoke(OPS, "messages.read", Some(("session", "own_session"))),
        ]);
    }
    let bob = base;
    let mut alice = bob.clone();
    alice.push(invoke(BASE, "ask", Some(("session", "scope_recipient"))));
    if !direct_only {
        alice.extend([
            invoke(BASE, "send", Some(("session", "scope_recipient"))),
            invoke(OPS, "rpc.lookup", Some(("session", "rpc_requester"))),
        ]);
    }
    let discover: &[&str] = if direct_only { &[] } else { &[BASE, OPS] };
    let entry = |token: &str, principal: &str, invoke: &[Value]| {
        json!({"token": token, "principal": principal, "grants": [{
            "scope": scope(), "discover": discover, "invoke": invoke,
        }]})
    };
    let fixture = Fixture::new(json!({"credentials": [
        entry(&credentials.alice, ALICE, &alice),
        entry(&credentials.bob, BOB, &bob),
    ]}))
    .await;
    sqlx::query("INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (1, 1, ?)")
        .bind(WORKSPACE)
        .execute(fixture.database().get_sqlite_connection_pool())
        .await
        .expect("bootstrap isolated workspace");
    let process = fixture.start().await;
    (fixture, process, credentials)
}

async fn register(
    client: &mut DirectMcp,
    introduction: Option<&str>,
    resume: Option<&Session>,
) -> Session {
    let mut args = json!({
        "host_kind": "omp", "capabilities": ["explicit_inbox", "conversation.ask"],
        "presence_ttl_ms": 300_000,
    });
    if let Some(introduction) = introduction {
        args["introduction"] = json!(introduction);
    }
    if let Some(old) = resume {
        args["resume_session_id"] = json!(old.id);
        args["resume_secret"] = json!(old.resume_secret);
    }
    let mut body = client
        .call(OPS, "sessions.register", args, json!({"scope": scope()}))
        .await
        .ok();
    let resume_secret = body["resume_secret"].take();
    let secret = resume_secret
        .as_str()
        .expect("registered private resume credential");
    assert_eq!(secret.len(), 64, "resume credential length");
    let session = Session {
        id: text(&body, "session_id").to_owned(),
        incarnation: body["incarnation"]
            .as_i64()
            .expect("registered incarnation"),
        resume_secret: secret.to_owned(),
    };
    assert!(session.incarnation > 0);
    if body["introduction"].is_null() {
        assert_eq!(body.get("introduction_updated_at_ms"), Some(&Value::Null));
    } else {
        assert!(body["introduction_updated_at_ms"].as_i64().is_some());
    }
    if let Some(earlier) = resume {
        assert_eq!(session.id, earlier.id);
        assert_eq!(session.incarnation, earlier.incarnation + 1);
        assert!(
            session.resume_secret != earlier.resume_secret,
            "resume credential must rotate"
        );
    } else {
        assert_eq!(session.incarnation, 1);
        assert_eq!(body.get("introduction"), Some(&json!(introduction)));
    }
    session
}

fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key]
        .as_str()
        .filter(|field| !field.is_empty())
        .unwrap_or_else(|| panic!("missing {key}"))
}

fn item<'a>(body: &'a Value, key: &str, value: &str) -> &'a Value {
    let mut found = body["items"]
        .as_array()
        .expect("reply items")
        .iter()
        .filter(|entry| entry[key].as_str() == Some(value));
    let entry = found
        .next()
        .unwrap_or_else(|| panic!("missing item for {key}"));
    assert!(found.next().is_none(), "duplicated item for {key}");
    entry
}

fn tool<'a>(listed: &'a Value, name: &str) -> &'a Value {
    let entries = listed.as_array().expect("catalog entries");
    let mut found = entries
        .iter()
        .filter(|tool| tool["name"].as_str() == Some(name));
    let tool = found
        .next()
        .unwrap_or_else(|| panic!("missing tool {name}"));
    assert!(found.next().is_none(), "duplicate tool {name}");
    tool
}

async fn discover_ops(client: &mut DirectMcp) {
    let list = client.list_tools().await;
    let ops = tool(&list, OPS);
    assert_eq!(ops["_meta"], json!({"mayhem": {"skill_id": "mayhem"}}));
    let actions = ops["inputSchema"]["properties"]["action"]["enum"]
        .as_array()
        .expect("ops action catalog");
    for action in [
        "sessions.register",
        "sessions.update_introduction",
        "messages.ack",
        "rpc.lookup",
    ] {
        assert!(
            actions.contains(&json!(action)),
            "ops action {action} missing"
        );
    }
}

#[tokio::test]
async fn exact_id_conversation_needs_no_discovery_or_introduction() {
    let (_fixture, mut process, credentials) = setup_with_direct_only(true).await;
    let mut alice = DirectMcp::open(process.address, &credentials.alice, ALICE).await;
    let mut bob = DirectMcp::open(process.address, &credentials.bob, BOB).await;
    let alice_session = register(&mut alice, None, None).await;
    let bob_session = register(&mut bob, None, None).await;
    assert_ne!(alice_session.id, bob_session.id);

    let asked = alice
        .call(
            BASE,
            "ask",
            json!({"recipient_session_id": bob_session.id, "text": "direct question"}),
            alice_session.context(Some("no-discovery-ask")),
        )
        .await
        .ok();
    assert_eq!(asked["status"], "accepted");
    let request_id = text(&asked, "request_id");
    let inbox = bob
        .call(BASE, "inbox", json!({}), bob_session.context(None))
        .await
        .ok();
    let question = inbox["items"]
        .as_array()
        .expect("inbox items")
        .iter()
        .find(|entry| entry["payload"]["request_id"] == request_id)
        .expect("exact request in recipient inbox");
    assert_eq!(question["payload"]["kind"], "rpc.request");
    assert_eq!(question["payload"]["operation"], "conversation.ask");
    assert_eq!(question["payload"]["payload"], "direct question");
    let reply = bob
        .call(
            BASE,
            "reply",
            json!({"request_id": request_id, "text": "direct answer"}),
            bob_session.context(None),
        )
        .await
        .ok();
    assert_eq!(reply["request_id"], request_id);
    assert_eq!(reply["status"], "succeeded");
    let status = alice
        .call(
            BASE,
            "status",
            json!({"request_id": request_id}),
            alice_session.context(None),
        )
        .await
        .ok();
    assert_eq!(status["request_id"], request_id);
    assert_eq!(status["status"], "succeeded");
    assert_eq!(status["result"], "direct answer");
    for (client, session) in [(&mut alice, &alice_session), (&mut bob, &bob_session)] {
        assert_eq!(client.list_tools().await, json!([]));
        client
            .call(BASE, "list", json!({}), session.context(None))
            .await
            .error("forbidden");
    }
    process.stop().await;
}

#[tokio::test]
async fn two_independently_authenticated_clients_complete_the_base_conversation() {
    let (fixture, mut process, credentials) = setup().await;
    let mut alice = DirectMcp::open(process.address, &credentials.alice, ALICE).await;
    let mut bob = DirectMcp::open(process.address, &credentials.bob, BOB).await;
    let alice_session = register(&mut alice, None, None).await;
    let bob_session = register(&mut bob, Some("Bob reviews questions"), None).await;
    assert_ne!(alice_session.id, bob_session.id);
    let pool = fixture.database().get_sqlite_connection_pool();
    let stored: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT principal, session_key, incarnation FROM sessions ORDER BY principal",
    )
    .fetch_all(pool)
    .await
    .expect("independent session rows");
    assert_eq!(
        stored,
        [
            (
                ALICE.to_owned(),
                alice_session.id.clone(),
                alice_session.incarnation
            ),
            (
                BOB.to_owned(),
                bob_session.id.clone(),
                bob_session.incarnation
            ),
        ]
    );

    // Registration used a bootstrap client. Fresh direct clients use only mayhem
    // until after the entire six-action conversation, regardless of catalog visibility.
    let mut alice = DirectMcp::open(process.address, &credentials.alice, ALICE).await;
    let mut bob = DirectMcp::open(process.address, &credentials.bob, BOB).await;
    let catalog = alice.list_tools().await;
    let base = tool(&catalog, BASE);
    assert!(base.get("_meta").is_none());
    let mut actions = base["inputSchema"]["properties"]["action"]["enum"]
        .as_array()
        .expect("base action catalog")
        .iter()
        .map(|action| action.as_str().expect("action name"))
        .collect::<Vec<_>>();
    actions.sort_unstable();
    assert_eq!(
        actions,
        [
            "ask",
            "inbox",
            "list",
            "list-cwd",
            "list-machine",
            "reply",
            "send",
            "status"
        ]
    );

    let listed = alice
        .call(BASE, "list", json!({}), alice_session.context(None))
        .await
        .ok();
    assert_eq!(
        item(&listed, "session_id", &bob_session.id)["introduction"],
        "Bob reviews questions"
    );
    let sent = alice
        .call(
            BASE,
            "send",
            json!({
                "recipient_session_id": bob_session.id, "text": "plain direct message"
            }),
            alice_session.context(Some("direct-send")),
        )
        .await
        .ok();
    let sent_id = text(&sent, "message_id");
    let sent_delivery = text(&sent, "delivery_id");
    let asked = alice
        .call(
            BASE,
            "ask",
            json!({
                "recipient_session_id": bob_session.id, "text": "can you review this?"
            }),
            alice_session.context(Some("direct-ask")),
        )
        .await
        .ok();
    let request_id = text(&asked, "request_id");
    assert_eq!(asked["status"], "accepted");
    let inbox = bob
        .call(BASE, "inbox", json!({}), bob_session.context(None))
        .await
        .ok();
    let plain = item(&inbox, "delivery_id", sent_delivery);
    assert_eq!(plain["message_id"], sent_id);
    assert_eq!(plain["payload"], "plain direct message");
    let question = inbox["items"]
        .as_array()
        .expect("inbox items")
        .iter()
        .find(|entry| entry["payload"]["request_id"] == request_id)
        .expect("accepted question visible");
    let question_delivery = text(question, "delivery_id");
    assert_eq!(question["payload"]["kind"], "rpc.request");
    assert_eq!(question["payload"]["operation"], "conversation.ask");
    assert_eq!(question["payload"]["payload"], "can you review this?");

    let reply = bob
        .call(
            BASE,
            "reply",
            json!({
                "request_id": request_id, "text": "reviewed"
            }),
            bob_session.context(None),
        )
        .await
        .ok();
    assert_eq!(reply["request_id"], request_id);
    assert_eq!(reply["status"], "succeeded");
    for (client, session) in [(&mut alice, &alice_session), (&mut bob, &bob_session)] {
        let status = client
            .call(
                BASE,
                "status",
                json!({"request_id": request_id}),
                session.context(None),
            )
            .await
            .ok();
        assert_eq!(status["request_id"], request_id);
        assert_eq!(status["status"], "succeeded");
        assert_eq!(status["result"], "reviewed");
    }

    discover_ops(&mut bob).await;
    let ack = bob
        .call(
            OPS,
            "messages.ack",
            json!({
                "delivery_id": sent_delivery, "stage": "delivered"
            }),
            bob_session.context(None),
        )
        .await
        .ok();
    assert_eq!(ack["delivery_id"], sent_delivery);
    assert_eq!(ack["stage"], "delivered");
    let ack_at = ack["last_receipt_at"]
        .as_i64()
        .expect("receipt stored timestamp");
    let stored_ack: (String, Option<i64>) =
        sqlx::query_as("SELECT stage, last_receipt_at FROM deliveries WHERE delivery_key = ?")
            .bind(sent_delivery)
            .fetch_one(pool)
            .await
            .expect("saved receipt");
    assert_eq!(stored_ack, ("DELIVERED".into(), Some(ack_at)));
    let persisted = sqlx::query("SELECT m.request_key, d.delivery_key, m.rpc_status FROM messages m JOIN deliveries d ON d.ref_message_id = m.id WHERE m.message_key = ? OR m.request_key = ? ORDER BY m.id")
        .bind(sent_id).bind(request_id).fetch_all(pool).await.expect("saved direct message and RPC");
    assert_eq!(persisted.len(), 2);
    assert_eq!(persisted[0].get::<String, _>("delivery_key"), sent_delivery);
    assert_eq!(persisted[1].get::<String, _>("request_key"), request_id);
    assert_eq!(
        persisted[1].get::<String, _>("delivery_key"),
        question_delivery
    );
    assert_eq!(persisted[1].get::<String, _>("rpc_status"), "SUCCEEDED");
    introduction::verify(
        &fixture,
        &mut bob,
        &bob_session,
        &mut alice,
        &alice_session,
        "Bob reviews questions",
    )
    .await;

    let address = process.address;
    process.stop().await;
    assert!(
        wire::exchange(
            address,
            None,
            None,
            None,
            Method::GET,
            "/ready",
            None,
            false
        )
        .await
        .is_err()
    );
    println!(
        "direct: six actions used before ops; own principals and distinct bindings, status tail={request_id}, stored rows=2, delivered ACK"
    );
}
