"""RPC-01 through RPC-06 on the disposable six-session lab."""

import json
import time
from itertools import permutations
from uuid import uuid4


HOSTS = ("P1", "O1", "H1", "P2", "O2", "H2")


class RpcMismatch(AssertionError):
    """A controlled assertion code that can be included in a redacted report."""


def require(condition, code):
    if not condition:
        raise RpcMismatch(code)


def nonempty(value):
    return isinstance(value, str) and bool(value)


def matches(record, request_id, status):
    return record.get("request_id") == request_id and record.get("status") == status


class Conversations:
    """Keep raw IDs inside the run. Assign an alias only after checking uniqueness."""

    def __init__(self, lab, case):
        self.lab = lab
        self.marker = f"rpc-{case}-{uuid4().hex[:12]}"
        self.requests = set()
        self.deliveries = set()
        self.rows = []

    def begin(self, sender, target):
        self.rows.append({"sender": sender, "target": target})
        return self.rows[-1]

    def identify(self, row, request):
        require(nonempty(request) and request not in self.requests, "request_id_missing_or_reused")
        self.requests.add(request)
        row["request"] = f"request-{len(self.requests)}"
        return request

    def ask(self, row, text):
        result = self.lab.call(row["sender"], "ask", {
            "recipient_session_id": self.lab.ids[row["target"]], "text": text,
        })
        request = self.identify(row, result.get("request_id"))
        require(result == {"request_id": request, "status": "accepted"}, "ask_receipt_mismatch")
        row["ask"] = {"status": result["status"], "text": text}
        return request

    def receive(self, row, request, text):
        delivery = self.lab.delivery_for(request)
        require(nonempty(delivery) and delivery not in self.deliveries, "delivery_id_missing_or_reused")
        self.deliveries.add(delivery)
        target = row["target"]
        observed = self.lab.receive(target, delivery)
        require(observed.get("delivery_id") == delivery and observed.get("recipient_session_id") == self.lab.ids[target]
                and nonempty(observed.get("entry_id")) and nonempty(observed.get("native_session_id")),
                "native_entry_binding_mismatch")
        payload = observed["payload"]
        require(payload.get("kind") == "rpc.request" and payload.get("operation") == "conversation.ask"
                and payload.get("request_id") == request and payload.get("payload") == text,
                "native_request_mismatch")
        require(observed["receipt"] == ("delivered" if target.startswith("H") else "context_enqueued"),
                "receipt_stage_mismatch")
        row["receive"] = {
            "delivery": f"delivery-{len(self.deliveries)}", "request": row["request"],
            "native_entry": f"{target}-entry-{len(self.deliveries)}", "receipt": observed["receipt"],
            "text": payload["payload"],
        }
        return payload["request_id"]

    def finish(self, row, received, answer, status_call):
        reply = self.lab.call(row["target"], "reply", {"request_id": received, "text": answer})
        require(matches(reply, received, "succeeded"), "recipient_reply_mismatch")
        row["reply"] = {"request": row["request"], "status": reply["status"]}
        status = status_call("status", {"request_id": received})
        require(matches(status, received, "succeeded") and status.get("result") == answer,
                "sender_status_result_mismatch")
        row["status"] = {"request": row["request"], "status": status["status"], "result": status["result"]}
        return status["result"]

    def roundtrip(self, row, text, answer):
        request = self.ask(row, text)
        received = self.receive(row, request, text)
        return self.finish(row, received, answer,
                           lambda action, args: self.lab.call(row["sender"], action, args))

    def evidence(self):
        aliases, rows = {}, []
        for row in self.rows:
            public = row.copy()
            for step, field in (("ask", "text"), ("receive", "text"), ("status", "result")):
                detail = row.get(step)
                if isinstance(detail, dict) and field in detail:
                    value = detail[field]
                    if value not in aliases:
                        aliases[value] = f"value-{len(aliases) + 1}"
                    public[step] = {**detail, field: aliases[value]}
            rows.append(public)
        return {"marker": self.marker, "rows": rows}


def matrix(lab, same_cwd):
    run = Conversations(lab, "01" if same_cwd else "02")
    failed = False
    for sender, target in permutations(HOSTS, 2):
        if (sender[1] == target[1]) != same_cwd:
            continue
        row = run.begin(sender, target)
        label = "same" if same_cwd else ("cross" if sender[1] == "1" else "return")
        direction = f"{sender[0]}-{target[0]}"
        text = f"{run.marker}/{sender}-{target} {label} {direction}"
        answer = f"{run.marker}/{sender}-{target} ack {'' if same_cwd else label + ' '}{direction}"
        try:
            run.roundtrip(row, text, answer)
        except (RuntimeError, AssertionError, KeyError, TimeoutError) as exc:
            row["failed_after"] = next((step for step in ("reply", "receive", "ask") if step in row), "start")
            # Host exceptions can include command arguments or paths.
            row["failure"] = str(exc) if isinstance(exc, RpcMismatch) else type(exc).__name__
            failed = True
    if failed:
        error = AssertionError("rpc_matrix_incomplete")
        error.evidence = run.evidence()
        raise error
    return run.evidence()


def case_103(lab):
    return matrix(lab, same_cwd=True)


def case_104(lab):
    return matrix(lab, same_cwd=False)


def case_105(lab):
    run = Conversations(lab, "03")
    text = f"{run.marker}/relay start"
    for step, (sender, target) in enumerate(zip(HOSTS, (*HOSTS[1:], HOSTS[0])), start=1):
        text = run.roundtrip(run.begin(sender, target), text, f"{run.marker}/relay {step}")
    return run.evidence()


def case_106(lab):
    run = Conversations(lab, "04")
    row = run.begin("D", "H1")
    client = lab.direct("D")
    key = f"{run.marker}/lost"
    text = f"{run.marker}/recovery fixture"
    target = lab.ids["H1"]
    intent = {"target_session_id": target, "operation": "conversation.ask", "payload": text}
    client.discard_ask_response({"recipient_session_id": target, "text": text}, key=key)
    row["response_loss"] = "response_body_dropped_by_direct_transport"
    first = client.call("rpc.lookup", intent, key=key)
    require(first.get("outcome") == "found", "original_intent_not_found")
    record = first["record"]
    request = run.identify(row, record.get("request_id"))
    deadline = record.get("deadline_ms")
    require(type(deadline) is int and deadline > 0, "lookup_deadline_missing")
    repeat = client.call("rpc.lookup", intent, key=key)
    require(repeat.get("outcome") == "found" and repeat["record"].get("request_id") == request
            and repeat["record"].get("deadline_ms") == deadline, "lookup_identity_changed")
    changed = client.call("rpc.lookup", {**intent, "payload": f"{run.marker}/recovery changed"}, key=key)
    require(changed.get("code") == "idempotency_conflict", "changed_intent_not_conflict")
    unknown = client.call("rpc.lookup", intent, key=f"{run.marker}/unsent")
    require(unknown == {"outcome": "ambiguous"}, "unknown_intent_not_ambiguous")
    row["lookup"] = {"outcome": first["outcome"], "repeat": repeat["outcome"], "deadline_ms": deadline,
                     "conflict": changed["code"], "unsent": unknown["outcome"]}
    received = run.receive(row, request, text)
    run.finish(row, received, "recovered", client.call)
    # Query the isolated run after recovery; never use observer data to construct a lookup.
    records = lab.db.execute(
        """SELECT m.request_key, m.rpc_deadline_at, d.delivery_key FROM messages m
           JOIN sessions s ON s.id=m.ref_sender_session_id
           LEFT JOIN deliveries d ON d.ref_message_id=m.id
           WHERE s.session_key=? AND m.idempotency_key IN (?,?)""",
        (client.session_id, key, f"{run.marker}/unsent"),
    ).fetchall()
    require(len(records) == 1 and records[0][:2] == (request, deadline)
            and records[0][2] in run.deliveries, "recovery_cardinality_or_identity_changed")
    row["stored_message_delivery_pairs"] = len(records)
    return run.evidence()


def inbox_request(worker, request):
    args = {}
    cursors = set()
    while True:
        page = worker.call("inbox", args)
        for item in page["items"]:
            envelope = item.get("payload")
            if isinstance(envelope, dict) and envelope.get("request_id") == request:
                return envelope
        require(page.get("has_more") is True, "echo_request_missing_from_worker_inbox")
        cursor = page.get("next_cursor")
        require(nonempty(cursor) and cursor not in cursors, "echo_inbox_cursor_invalid")
        cursors.add(cursor)
        args = {"cursor": cursor}


def case_107(lab):
    run = Conversations(lab, "05")
    row = run.begin("D", "D-worker")
    sender, worker = lab.direct("D"), lab.direct("D-worker")
    require(sender.session_id != worker.session_id
            and not {sender.session_id, worker.session_id}.intersection(lab.ids.values()),
            "echo_sessions_not_independent")
    needed = {"rpc.request", "rpc.report", "rpc.status"}
    catalog = next(tool for tool in sender.tools() if tool["name"] == "mayhem_ops")
    exposed = needed.intersection(catalog["inputSchema"]["properties"]["action"]["enum"])
    require(exposed == needed, "rpc_operation_discovery_mismatch")
    row["advertised"] = sorted(exposed)
    original = {"items": [1, None, {"x": True}]}
    deadline = time.time_ns() // 1_000_000 + 300_000
    accepted = sender.call("rpc.request", {"target_session_id": worker.session_id, "operation": "fixture.echo",
                           "payload": original, "deadline_ms": deadline}, key=f"{run.marker}/echo")
    request = run.identify(row, accepted.get("request_id"))
    require(matches(accepted, request, "accepted") and accepted.get("deadline_ms") == deadline,
            "echo_not_accepted")
    envelope = inbox_request(worker, request)
    require(envelope.get("kind") == "rpc.request" and envelope.get("operation") == "fixture.echo",
            "worker_received_wrong_operation")
    # Echo the worker's decoded inbox value, not the sender's local object.
    value = envelope["payload"]
    expected = json.dumps(original, sort_keys=True)
    require(json.dumps(value, sort_keys=True) == expected, "echo_payload_changed")
    report = worker.call("rpc.report", {"request_id": envelope["request_id"],
                                        "report": {"kind": "result", "result": value}})
    require(matches(report, request, "succeeded"), "worker_report_failed")
    status = sender.call("rpc.status", {"request_id": request})
    require(matches(status, request, "succeeded") and json.dumps(status.get("result"), sort_keys=True) == expected,
            "stored_echo_result_changed")
    row.update({"operation": envelope["operation"], "path": "direct_mcp", "accepted": accepted["status"],
                "received": value, "report": report["status"], "status": status["status"], "result": status["result"]})
    return run.evidence()


def case_108(lab):
    run = Conversations(lab, "06")
    row = run.begin("P1", "H2")
    text = f"{run.marker}/private-reply"
    request = run.ask(row, text)
    received = run.receive(row, request, text)
    denied = {}
    for action, args in (("status", {}), ("reply", {"text": "wrong-party"})):
        result = lab.call("O1", action, {"request_id": request, **args})
        require(result == {"code": "forbidden"}, f"nonparty_{action}_not_denied_or_disclosed")
        denied[action] = result["code"]
    pending = lab.call("P1", "status", {"request_id": request})
    require(matches(pending, request, "accepted") and "result" not in pending, "request_changed_by_nonparty")
    row.update({"nonparty": "O1", "denied": denied, "before_reply": pending["status"]})
    run.finish(row, received, "right-party", lambda action, args: lab.call("P1", action, args))
    return run.evidence()
