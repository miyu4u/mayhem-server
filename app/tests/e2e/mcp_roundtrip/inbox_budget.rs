use super::*;

const ADAPTER_RESPONSE_BYTES: usize = 1024 * 1024;

#[tokio::test]
async fn inbox_wire_budget_drains_ascii_backlog_in_order() {
    let (_fixture, mut process, credentials) = setup().await;
    let mut alice = DirectMcp::open(process.address, &credentials.alice, ALICE).await;
    let mut bob = DirectMcp::open(process.address, &credentials.bob, BOB).await;
    let sender = register(&mut alice, None, None).await;
    let recipient = register(&mut bob, None, None).await;
    let mut accepted = Vec::new();
    for index in 0..12 {
        let body = format!("{index:02}{}", "x".repeat(96 * 1024 - 2));
        let sent = alice
            .call(
                BASE,
                "send",
                json!({"recipient_session_id": recipient.id, "text": &body}),
                sender.context(Some(&format!("budget-send-{index}"))),
            )
            .await
            .ok();
        accepted.push((sent, body));
    }
    let mut offset = 0;
    let mut cursor = None;
    let mut page_sizes = Vec::new();
    loop {
        let args = cursor
            .as_ref()
            .map_or_else(|| json!({}), |cursor| json!({"cursor": cursor}));
        let (page, bytes) = bob
            .call_measured(BASE, "inbox", args.clone(), recipient.context(None))
            .await;
        let page = page.ok();
        let items = page["items"].as_array().expect("inbox items");
        assert!(
            bytes <= ADAPTER_RESPONSE_BYTES,
            "HTTP response bytes: {bytes}, items: {}",
            items.len()
        );
        assert!(!items.is_empty());
        page_sizes.push(bytes);
        if offset == 0 {
            bob.call(
                OPS,
                "messages.ack",
                json!({"delivery_id": items[0]["delivery_id"], "stage": "invalid"}),
                recipient.context(None),
            )
            .await
            .error("invalid_input");
            let replay = bob
                .call(BASE, "inbox", args, recipient.context(None))
                .await
                .ok();
            assert_eq!(replay, page);
        }
        for item in items {
            let (expected, body) = &accepted[offset];
            assert_eq!(item["message_id"], expected["message_id"]);
            assert_eq!(item["delivery_id"], expected["delivery_id"]);
            assert!(
                item["payload"].as_str() == Some(body.as_str()),
                "payload mismatch at {offset}"
            );
            let delivery_id = text(item, "delivery_id");
            let args = json!({"delivery_id": delivery_id, "stage": "delivered"});
            let context = recipient.context(None);
            let ack = bob
                .call(OPS, "messages.ack", args.clone(), context.clone())
                .await
                .ok();
            let replay_ack = bob.call(OPS, "messages.ack", args, context).await.ok();
            assert_eq!(ack, replay_ack);
            offset += 1;
        }
        if page["has_more"] == false {
            assert!(page["next_cursor"].is_null());
            break;
        }
        let next = text(&page, "next_cursor");
        assert_ne!(cursor.as_deref(), Some(next));
        cursor = Some(next.to_owned());
    }
    eprintln!("ASCII HTTP response body sizes: {page_sizes:?}");
    assert!(page_sizes.len() > 1);
    assert_eq!(offset, accepted.len());
    let empty = bob
        .call(BASE, "inbox", json!({}), recipient.context(None))
        .await
        .ok();
    assert_eq!(empty["items"], json!([]));
    assert_eq!(empty["has_more"], false);
    assert_eq!(empty["next_cursor"], serde_json::Value::Null);
    process.stop().await;
}

#[tokio::test]
async fn inbox_wire_budget_preserves_escaped_utf8_and_rpc_replies() {
    let (_fixture, mut process, credentials) = setup().await;
    let mut alice = DirectMcp::open(process.address, &credentials.alice, ALICE).await;
    let mut bob = DirectMcp::open(process.address, &credentials.bob, BOB).await;
    let sender = register(&mut alice, None, None).await;
    let recipient = register(&mut bob, None, None).await;
    let payload = [
        '한',
        '🧪',
        '"',
        char::from(92),
        char::from(10),
        char::from(0),
    ]
    .iter()
    .collect::<String>()
    .repeat(5900);
    let mut expected = Vec::new();
    for index in 0..12 {
        let action = if index % 2 == 0 { "ask" } else { "send" };
        let body = format!("{index:02}{payload}");
        let accepted = alice
            .call(
                BASE,
                action,
                json!({"recipient_session_id": recipient.id, "text": body}),
                sender.context(Some(&format!("escaped-{index}"))),
            )
            .await
            .ok();
        expected.push((action, accepted, body));
    }
    let mut args = json!({"limit": 50});
    let mut offset = 0;
    let mut seen = std::collections::HashSet::new();
    let mut page_sizes = Vec::new();
    loop {
        let (page, bytes) = bob
            .call_measured(OPS, "messages.read", args, recipient.context(None))
            .await;
        let page = page.ok();
        assert!(
            bytes <= ADAPTER_RESPONSE_BYTES,
            "ops HTTP response bytes: {bytes}"
        );
        page_sizes.push(bytes);
        let items = page["items"].as_array().expect("inbox items");
        assert!(!items.is_empty());
        for item in items {
            let (action, accepted, body) = &expected[offset];
            let delivery = text(item, "delivery_id");
            assert!(seen.insert(delivery.to_owned()));
            let ack = bob
                .call(
                    OPS,
                    "messages.ack",
                    json!({"delivery_id": delivery, "stage": "delivered"}),
                    recipient.context(None),
                )
                .await
                .ok();
            assert_eq!(ack["delivery_id"], delivery);
            match *action {
                "ask" => {
                    let request_id = text(accepted, "request_id");
                    assert_eq!(item["payload"]["request_id"], request_id);
                    assert_eq!(item["payload"]["payload"], *body);
                    let answer = format!("answer-{offset}");
                    let reply = bob
                        .call(
                            BASE,
                            "reply",
                            json!({"request_id": request_id, "text": answer}),
                            recipient.context(None),
                        )
                        .await
                        .ok();
                    assert_eq!(reply["request_id"], request_id);
                    let status = alice
                        .call(
                            BASE,
                            "status",
                            json!({"request_id": request_id}),
                            sender.context(None),
                        )
                        .await
                        .ok();
                    assert_eq!(status["result"], answer);
                }
                "send" => {
                    assert_eq!(item["payload"], *body);
                    assert_eq!(item["delivery_id"], accepted["delivery_id"]);
                    assert_eq!(item["message_id"], accepted["message_id"]);
                }
                _ => unreachable!(),
            }
            offset += 1;
        }
        if page["has_more"] == false {
            assert!(page["next_cursor"].is_null());
            break;
        }
        let cursor = text(&page, "next_cursor");
        args = json!({"cursor": cursor, "limit": 50});
    }
    eprintln!("Escaped UTF-8 HTTP response body sizes: {page_sizes:?}");
    assert!(page_sizes.len() > 1);
    assert_eq!(offset, expected.len());
    process.stop().await;
}

#[tokio::test]
async fn inbox_wire_budget_reports_legacy_head_and_allows_explicit_recovery() {
    let (fixture, mut process, credentials) = setup().await;
    let mut alice = DirectMcp::open(process.address, &credentials.alice, ALICE).await;
    let mut bob = DirectMcp::open(process.address, &credentials.bob, BOB).await;
    let sender = register(&mut alice, None, None).await;
    let recipient = register(&mut bob, None, None).await;
    let mut accepted = Vec::new();
    for key in ["before", "legacy", "after"] {
        accepted.push(
            alice
                .call(
                    BASE,
                    "send",
                    json!({"recipient_session_id": recipient.id, "text": key}),
                    sender.context(Some(key)),
                )
                .await
                .ok(),
        );
    }
    let pool = fixture.database().get_sqlite_connection_pool();
    let oversized = json!("x".repeat(1024 * 1024));
    sqlx::query("UPDATE messages SET payload = ? WHERE message_key = ?")
        .bind(oversized.to_string())
        .bind(text(&accepted[1], "message_id"))
        .execute(pool)
        .await
        .expect("preexisting oversized fixture");

    let first = bob
        .call(BASE, "inbox", json!({}), recipient.context(None))
        .await
        .ok();
    assert_eq!(first["items"].as_array().unwrap().len(), 1);
    assert_eq!(first["items"][0]["delivery_id"], accepted[0]["delivery_id"]);
    assert_eq!(first["has_more"], true);
    let args = json!({"cursor": first["next_cursor"]});
    let (error, bytes) = bob
        .call_measured(BASE, "inbox", args.clone(), recipient.context(None))
        .await;
    assert!(bytes <= ADAPTER_RESPONSE_BYTES);
    let blocked = error.error("inbox_item_too_large");
    assert_eq!(blocked["delivery_id"], accepted[1]["delivery_id"]);
    assert_eq!(blocked["message_id"], accepted[1]["message_id"]);
    assert_eq!(
        bob.call(BASE, "inbox", args, recipient.context(None))
            .await
            .error("inbox_item_too_large"),
        blocked
    );
    let resume = text(&blocked, "resume_cursor");
    let recovered = bob
        .call(
            OPS,
            "messages.read",
            json!({"cursor": resume}),
            recipient.context(None),
        )
        .await
        .ok();
    assert_eq!(recovered["items"].as_array().unwrap().len(), 1);
    assert_eq!(
        recovered["items"][0]["delivery_id"],
        accepted[2]["delivery_id"]
    );
    let (stage, last_receipt): (String, Option<i64>) =
        sqlx::query_as("SELECT stage, last_receipt_at FROM deliveries WHERE delivery_key = ?")
            .bind(text(&accepted[1], "delivery_id"))
            .fetch_one(pool)
            .await
            .expect("legacy delivery retained");
    assert_eq!(stage, "QUEUED");
    assert_eq!(last_receipt, None);
    process.stop().await;
}
