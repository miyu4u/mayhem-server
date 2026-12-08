use super::*;

const RECOVERY_KEY: &str = "discarded-ask-reply";
const RECOVERY_TEXT: &str = "recover the original request";

struct AskIntent<'a> {
    key: &'a str,
    target: &'a str,
    text: &'a str,
}

impl AskIntent<'_> {
    fn original(&self) -> Value {
        json!({"recipient_session_id": self.target, "text": self.text})
    }

    fn lookup(&self) -> Value {
        json!({"target_session_id": self.target, "operation": "conversation.ask", "payload": self.text})
    }
}

#[derive(Debug, PartialEq, Eq)]
struct StoredAsk {
    request: String,
    accepted_at: i64,
    deadline: i64,
    source: String,
    sender: String,
    target: String,
    delivery: String,
    intake_generation: i64,
    delivery_generation: i64,
    version: i64,
}

async fn stored_ask(fixture: &Fixture, key: &str) -> StoredAsk {
    let rows = sqlx::query(
        "SELECT m.request_key, m.accepted_at, m.rpc_deadline_at, m.rpc_intake_source,
                sender.session_key AS sender_key, target.session_key AS target_key,
                d.delivery_key, m.intake_incarnation, d.recipient_incarnation, m._version
         FROM messages m JOIN deliveries d ON d.ref_message_id = m.id
         JOIN sessions sender ON sender.id = m.ref_sender_session_id
         JOIN sessions target ON target.id = d.ref_recipient_session_id
         WHERE m.idempotency_key = ?",
    )
    .bind(key)
    .fetch_all(fixture.database().get_sqlite_connection_pool())
    .await
    .expect("observe committed ask from an independent SQLite connection");
    assert_eq!(rows.len(), 1, "one matching message/delivery join");
    let row = &rows[0];
    StoredAsk {
        request: row.get("request_key"),
        accepted_at: row.get("accepted_at"),
        deadline: row.get("rpc_deadline_at"),
        source: row.get("rpc_intake_source"),
        sender: row.get("sender_key"),
        target: row.get("target_key"),
        delivery: row.get("delivery_key"),
        intake_generation: row.get("intake_incarnation"),
        delivery_generation: row.get("recipient_incarnation"),
        version: row.get("_version"),
    }
}

async fn counts(fixture: &Fixture) -> (i64, i64) {
    sqlx::query_as("SELECT (SELECT count(*) FROM messages), (SELECT count(*) FROM deliveries)")
        .fetch_one(fixture.database().get_sqlite_connection_pool())
        .await
        .expect("count isolated message and delivery rows")
}

#[tokio::test]
async fn a_lost_postcommit_ask_reply_is_recovered_without_a_duplicate_write() {
    let (fixture, mut process, credentials) = setup().await;
    let mut alice = DirectMcp::open(process.address, &credentials.alice, ALICE).await;
    let mut bob = DirectMcp::open(process.address, &credentials.bob, BOB).await;
    let original = register(&mut alice, Some("Recovery sender"), None).await;
    let target = register(&mut bob, Some("Recovery target"), None).await;
    assert_eq!(counts(&fixture).await, (0, 0));

    let intent = AskIntent {
        key: RECOVERY_KEY,
        target: &target.id,
        text: RECOVERY_TEXT,
    };
    alice
        .discard_ask_response(intent.original(), original.context(Some(intent.key)))
        .await;
    drop(alice);
    let committed = stored_ask(&fixture, intent.key).await;
    assert_eq!(
        (committed.sender.as_str(), committed.target.as_str()),
        (original.id.as_str(), target.id.as_str())
    );
    assert_eq!(
        (committed.intake_generation, committed.delivery_generation),
        (target.incarnation, target.incarnation)
    );
    assert_eq!(committed.source, "mayhem.ask");
    assert_eq!(committed.deadline - committed.accepted_at, 300_000);
    assert_eq!(committed.version, 1);
    assert_eq!(counts(&fixture).await, (1, 1));

    // Reconnect with only the persisted local intent and resume credential.
    // The independent database observer is used for assertions, never to build lookup input.
    let mut alice = DirectMcp::open(process.address, &credentials.alice, ALICE).await;
    let resumed = register(&mut alice, None, Some(&original)).await;
    discover_ops(&mut alice).await;
    let lookup = intent.lookup();
    assert!(lookup.get("deadline_ms").is_none());
    let recovered = alice
        .call(
            OPS,
            "rpc.lookup",
            lookup.clone(),
            resumed.context(Some(intent.key)),
        )
        .await
        .ok();
    assert_eq!(recovered["outcome"], "found");
    let record = &recovered["record"];
    let id = text(record, "request_id");
    assert_eq!(id, committed.request);
    assert_eq!(record["deadline_ms"].as_i64(), Some(committed.deadline));
    assert_eq!(record["status"], "accepted");
    let stale = alice
        .call(
            OPS,
            "rpc.lookup",
            lookup.clone(),
            original.context(Some(intent.key)),
        )
        .await;
    stale.error("stale_incarnation");
    let unknown = alice
        .call(
            OPS,
            "rpc.lookup",
            lookup.clone(),
            resumed.context(Some("no-such-ask")),
        )
        .await
        .ok();
    assert_eq!(unknown["outcome"], "ambiguous");
    assert!(unknown.get("record").is_none());
    let mut incompatible = lookup.clone();
    incompatible["deadline_ms"] = record["deadline_ms"].clone();
    alice
        .call(
            OPS,
            "rpc.lookup",
            incompatible,
            resumed.context(Some(intent.key)),
        )
        .await
        .error("idempotency_conflict");
    let mut outside = resumed.context(Some(intent.key));
    outside["scope"]["workspace"] = json!("wrong-workspace");
    alice
        .call(OPS, "rpc.lookup", lookup, outside)
        .await
        .error("forbidden");
    alice
        .call(
            BASE,
            "status",
            json!({"request_id": 4}),
            resumed.context(None),
        )
        .await
        .error("invalid_input");
    bob.call(
        BASE,
        "ask",
        json!({"recipient_session_id": resumed.id, "text": "denied"}),
        target.context(Some("no-grant")),
    )
    .await
    .error("forbidden");
    assert_eq!(counts(&fixture).await, (1, 1));
    assert_eq!(stored_ask(&fixture, intent.key).await, committed);

    drop(bob);
    let mut bob = DirectMcp::open(process.address, &credentials.bob, BOB).await;
    let resumed_target = register(&mut bob, None, Some(&target)).await;
    let inbox = bob
        .call(BASE, "inbox", json!({}), resumed_target.context(None))
        .await
        .ok();
    let question = item(&inbox, "delivery_id", &committed.delivery);
    assert_eq!(question["payload"]["request_id"], id);
    assert_eq!(question["payload"]["payload"], RECOVERY_TEXT);
    let reply_args = json!({"request_id": id, "text": "recovered and answered"});
    bob.call(BASE, "reply", reply_args.clone(), target.context(None))
        .await
        .error("stale_incarnation");
    let reply = bob
        .call(BASE, "reply", reply_args, resumed_target.context(None))
        .await
        .ok();
    assert_eq!(reply["request_id"], id);
    assert_eq!(reply["status"], "succeeded");
    for (client, caller) in [(&mut alice, &resumed), (&mut bob, &resumed_target)] {
        let status = client
            .call(
                BASE,
                "status",
                json!({"request_id": id}),
                caller.context(None),
            )
            .await
            .ok();
        assert_eq!(status["request_id"], id);
        assert_eq!(status["status"], "succeeded");
        assert_eq!(status["result"], "recovered and answered");
    }

    // The second authenticated client can register a different logical session,
    // but that binding is not the request recipient even with the same principal.
    let unrelated = register(
        &mut bob,
        Some("Not a participant in the earlier request"),
        None,
    )
    .await;
    bob.call(
        BASE,
        "status",
        json!({"request_id": id}),
        unrelated.context(None),
    )
    .await
    .error("forbidden");
    bob.call(
        BASE,
        "reply",
        json!({"request_id": id, "text": "recovered and answered"}),
        unrelated.context(None),
    )
    .await
    .error("forbidden");
    // A valid own_delivery grant still conceals delivery IDs owned by another session.
    alice
        .call(
            OPS,
            "messages.ack",
            json!({"delivery_id": committed.delivery, "stage": "delivered"}),
            resumed.context(None),
        )
        .await
        .error("not_found");
    assert_eq!(counts(&fixture).await, (1, 1));
    let final_row = stored_ask(&fixture, intent.key).await;
    assert_eq!(
        final_row,
        StoredAsk {
            version: 2,
            ..committed
        }
    );

    process.stop().await;
    println!(
        "recovery: unread HTTP body; recovered request_id={id}, original deadline={}, rows=(1,1), stale/forbidden/invalid_input/not_found confirmed",
        final_row.deadline
    );
}
