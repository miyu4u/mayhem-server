"""MIX-01: one chain of observed native deliveries, one request, one publication."""

from uuid import uuid4


def case_115(lab):
    run = f"mix-{uuid4().hex}"
    topic = "lab/updates"
    evidence = {"hops": [], "subscribers": {}}
    seen_deliveries = set()
    seen_messages = set()

    def check(condition, phase):
        if not condition:
            error = AssertionError(phase)
            error.phase, error.evidence = phase, evidence
            raise error

    def call(host, action, **args):
        value = lab.call(host, action, args)
        check(isinstance(value, dict) and not (value.get("error") or value.get("code")),
              f"{host}_{action}_not_accepted")
        return value

    def witness(sender, receiver, delivery, message):
        entry = lab.receive(receiver, delivery)
        expected = "delivered" if receiver.startswith("H") else "context_enqueued"
        check(entry["delivery_id"] == delivery and entry["message_id"] == message
              and entry["recipient_session_id"] == lab.ids[receiver] and entry["receipt"] == expected
              and entry.get("native_session_id") and entry.get("entry_id"), "native_receipt_join")
        check(delivery not in seen_deliveries and message not in seen_messages, "distinct_direct_hops")
        seen_deliveries.add(delivery)
        seen_messages.add(message)
        index = len(seen_deliveries)
        evidence["hops"].append({"sender": sender, "receiver": receiver, "delivery": f"d{index}",
                                 "message": f"m{index}", "receipt": expected,
                                 "native_entry": f"{receiver}-hop{index}"})
        return entry["payload"]

    def send(sender, receiver, text):
        r = call(sender, "send", recipient_session_id=lab.ids[receiver], text=text)
        payload = witness(sender, receiver, r["delivery_id"], r["message_id"])
        check(payload == text, "direct_payload")
        return payload

    def page(host):
        result = call(host, "topics.read", subscription_id=subs[host])
        check(result.get("has_more") is False, "unexpected_extra_topic_page")
        return result["items"]

    def cursor(host):
        row = lab.db.execute("SELECT cursor_delivery_id FROM subscriptions WHERE subscription_key=? AND active=1",
                             (subs[host],)).fetchone()
        check(row is not None, "active_subscription_row")
        return row[0]

    check(len({lab.ids[h] for h in ("P1", "O1", "H1", "P2", "O2", "H2")}) == 6, "six_sessions")
    subs, initial = {}, {}
    for host in ("P1", "H1"):
        sub = call(host, "topics.subscribe", topic=topic, mode="durable")
        check(sub.get("active") is True, "subscribe_active")
        subs[host], initial[host] = sub["subscription_id"], sub["cursor_sequence"]
        check(cursor(host) == initial[host], "initial_cursor")
    check(subs["P1"] != subs["H1"], "independent_subscriptions")

    start = send("P1", "O2", run + "/start")
    question = start + "/confirm"
    ask = call("O2", "ask", recipient_session_id=lab.ids["H2"], text=question)
    request = ask["request_id"]
    check(ask["status"] == "accepted", "request_accepted")
    delivery = lab.delivery_for(request)
    # Joining the Broker's request->delivery against the native inbox is required;
    # the presence of a request in storage is not a witness of its arrival.
    row = lab.db.execute("SELECT m.message_key FROM deliveries d JOIN messages m ON m.id=d.ref_message_id "
                         "WHERE d.delivery_key=?", (delivery,)).fetchone()
    check(row is not None, "request_message")
    rpc = witness("O2", "H2", delivery, row[0])
    check(isinstance(rpc, dict) and rpc.get("kind") == "rpc.request" and rpc.get("operation") == "conversation.ask"
          and rpc.get("request_id") == request and rpc.get("payload") == question, "native_question")
    handed = send("H2", "P2", rpc["payload"] + "/relay")
    handed = send("P2", "O1", handed)
    confirmed = send("O1", "H2", handed + "/confirmed")
    reply = call("H2", "reply", request_id=rpc["request_id"], text=confirmed)
    status = call("O2", "status", request_id=request)
    check(reply["request_id"] == status["request_id"] == request and reply["status"] == status["status"] == "succeeded"
          and status["result"] == confirmed, "terminal_result")
    evidence["request"] = {"id": "r1", "sender": "O2", "respondent": "H2", "status": status["status"]}

    value = {"confirmation": status["result"]}
    pub = call("O2", "topics.publish", topic=topic, payload_type="json", payload=value, idempotency_key=run)
    check(pub["fanout_count"] == 2 and pub["message_id"] not in seen_messages, "one_fanout")
    items = {}
    for host in subs:
        items_read = page(host)
        check(len(items_read) == 1, "single_topic_item")
        item = items[host] = items_read[0]
        check(item["message_id"] == pub["message_id"] and item["payload"] == value, "publication_payload")
    deliveries = {items[h]["delivery_id"] for h in subs}
    check(len(deliveries) == 2 and deliveries == {r["delivery_id"] for r in pub["deliveries"]}
          and not deliveries.intersection(seen_deliveries), "publication_delivery_join")
    evidence["publication"] = {"sender": "O2", "message": "publication1", "fanout": pub["fanout_count"]}
    for host in ("P1", "H1"):
        if host == "H1":
            check(cursor(host) == initial[host] and page(host) == [items[host]], "other_cursor_unchanged")
        ack = call(host, "topics.ack", subscription_id=subs[host], delivery_id=items[host]["delivery_id"],
                   stage="delivered")
        check(ack["delivery_id"] == items[host]["delivery_id"] and ack["stage"] == "delivered"
              and ack["cursor_sequence"] == items[host]["sequence"] == cursor(host)
              and page(host) == [], "own_ack")
        evidence["subscribers"][host] = {"subscription": f"{host}-sub", "delivery": f"{host}-publication1",
                                         "cursor_before": initial[host], "cursor_after": cursor(host)}
    for host in subs:
        check(call(host, "topics.unsubscribe", subscription_id=subs[host])["active"] is False, "unsubscribe")
    return evidence
