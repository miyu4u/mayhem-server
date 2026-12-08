"""IPC-01..05: correlate real host observations with the isolated broker."""

from concurrent.futures import ThreadPoolExecutor
import http.client
from threading import Barrier
from urllib.parse import urlsplit
from uuid import uuid4

from six_stdio import open_stdio


HOSTS = ("P1", "O1", "H1", "P2", "O2", "H2")
PAGE_ERROR_CODES = {
    "invalid_input", "forbidden", "not_found", "stale_incarnation", "cursor_expired",
    "invalid_tool_correlation", "native_session_required", "native_tool_call_required",
    "mayhem_not_configured", "invalid_bearer_file", "mcp_unavailable", "mcp_forbidden",
    "mcp_action_rejected", "mcp_invalid_response", "mcp_response_unavailable",
    "mcp_session_expired", "mcp_unsupported_protocol", "mayhem_binding_unavailable",
}


def require(condition, code):
    if not condition:
        raise AssertionError(code)


def pages(lab, alias, action):
    cursor, seen, items = None, set(), []
    while True:
        result = lab.call(alias, action, {"cursor": cursor} if cursor else {})
        if not isinstance(result.get("items"), list) or type(result.get("has_more")) is not bool:
            # A bad native tool result is not an empty page. Keep its public
            # shape before cleanup without retaining arbitrary model text.
            code = result.get("code")
            failure = RuntimeError(f"{alias}_{action}_invalid_page")
            failure.page = {"host": alias, "action": action, "page_number": len(seen) + 1,
                            "code": code if isinstance(code, str) and code in PAGE_ERROR_CODES
                            else ("unclassified" if "code" in result else "absent"),
                            "items_type": type(result.get("items")).__name__,
                            "has_more_type": type(result.get("has_more")).__name__}
            raise failure
        items.extend(result["items"])
        if not result["has_more"]:
            return items, len(seen) + 1
        cursor = result.get("next_cursor")
        require(isinstance(cursor, str) and cursor and cursor not in seen,
                f"{alias}_{action}_invalid_cursor")
        seen.add(cursor)


def listed(items, session, alias):
    matches = [item for item in items if item["session_id"] == session]
    require(len(matches) == 1 and alias in (matches[0].get("introduction") or ""),
            "listed_introduction_or_session_mismatch")


def branch_inbox(lab, alias):
    return [entry for entry in lab.hosts[alias].entries()
            if entry.get("type") == "custom_message" and entry.get("customType") == "mayhem.inbox"]


def entry_ids(entries, delivery):
    return [entry["id"] for entry in entries if entry["details"]["deliveryId"] == delivery]


def counts(lab):
    return tuple(lab.db.execute(
        "SELECT (SELECT count(*) FROM messages), (SELECT count(*) FROM deliveries)"
    ).fetchone())


def send(lab, sender, target, marker):
    return lab.call(sender, "send", {"recipient_session_id": lab.ids[target], "text": marker})


class Run:
    def __init__(self, number):
        self.prefix = f"IPC-{number:02d}/{uuid4().hex}"
        self.messages, self.deliveries = set(), set()

    def marker(self, label):
        return f"{self.prefix}/{label}"

    def receive(self, lab, sender, target, label, response, *, sender_id=None):
        msg, delivery = response.get("message_id"), response.get("delivery_id")
        require(isinstance(msg, str) and msg and msg not in self.messages and
                isinstance(delivery, str) and delivery and delivery not in self.deliveries,
                "missing_or_reused_business_id")
        self.messages.add(msg)
        self.deliveries.add(delivery)
        marker = self.marker(label)
        observed = lab.receive(target, delivery)
        stage = "delivered" if target.startswith("H") else "context_enqueued"
        require(observed["receipt"] == stage and observed["payload"] == marker,
                "native_marker_or_receipt_mismatch")
        # Filter by the unique marker, not the returned IDs: a second commit or
        # a fan-out to a different recipient must produce an extra result.
        rows = lab.db.execute("""
            SELECT m.message_key,d.delivery_key,s.session_key,t.session_key,r.session_key,d.stage
              FROM messages m JOIN sessions s ON s.id=m.ref_sender_session_id
              LEFT JOIN sessions t ON t.id=m.ref_target_session_id
              LEFT JOIN deliveries d ON d.ref_message_id=m.id
              LEFT JOIN sessions r ON r.id=d.ref_recipient_session_id
             WHERE m.payload_type='text' AND json_extract(m.payload,'$')=?
        """, (marker,)).fetchall()
        require([tuple(row) for row in rows] == [
            (msg, delivery, sender_id or lab.ids[sender], lab.ids[target], lab.ids[target], stage.upper())
        ], "broker_route_or_receipt_mismatch")
        if not target.startswith("H"):
            require(len(entry_ids(branch_inbox(lab, target), delivery)) == 1, "native_entry_count_mismatch")
        # Publish case-local aliases only after correlating the real IDs above.
        return {"sender": sender, "target": target, "marker": label,
                "message": f"msg/{label}", "delivery": f"dly/{label}",
                "native": "stored_inbox_tool_result" if target.startswith("H") else "current_branch_entry",
                "receipt": stage, "broker_deliveries": len(rows)}

    def hop(self, lab, sender, target, label):
        response = send(lab, sender, target, self.marker(label))
        return self.receive(lab, sender, target, label, response), response["delivery_id"]


def case_98(lab):
    run = Run(1)
    rows, discovery, failures = [], {}, []
    first_failure = None
    for sender in HOSTS:
        try:
            items, discovery[sender] = pages(lab, sender, "list")
        except (AssertionError, KeyError, RuntimeError, TimeoutError) as exc:
            first_failure = first_failure or exc
            failures.append({"sender": sender, "phase": "list", "error_type": type(exc).__name__,
                             "page": getattr(exc, "page", None)})
            continue
        for target in HOSTS:
            if sender == target:
                continue
            phase = "discovery"
            try:
                listed(items, lab.ids[target], target)
                phase = "delivery"
                row, delivery = run.hop(lab, sender, target, f"{sender}_{target}")
                phase = "nonrecipient"
                witness = next(alias for alias in ("H1", "H2", "P1") if alias not in (sender, target))
                inbox, n = pages(lab, witness, "inbox")
                hits = sum(item["delivery_id"] == delivery for item in inbox)
                require(hits == 0, "nonrecipient_received_delivery")
                row.update(cwd="same" if sender[-1] == target[-1] else "different",
                           nonrecipient=witness, inbox_pages=n, inbox_matches=hits)
                rows.append(row)
            except (AssertionError, KeyError, RuntimeError, TimeoutError) as exc:
                first_failure = first_failure or exc
                failures.append({"sender": sender, "target": target, "phase": phase,
                                 "error_type": type(exc).__name__, "page": getattr(exc, "page", None)})
    evidence = {"run": run.prefix, "directions": rows, "list_pages": discovery}
    if failures:
        error = AssertionError("ipc_matrix_incomplete")
        error.evidence = {**evidence, "failures": failures}
        raise error from first_failure
    return evidence


def case_99(lab):
    run = Run(2)
    items, n = pages(lab, "O1", "list")
    require(lab.ids["P1"] != lab.ids["P2"], "homogeneous_peers_share_id")
    for alias in ("P1", "P2"):
        listed(items, lab.ids[alias], alias)
    out, delivery = run.hop(lab, "O1", "P2", "out")
    back, _ = run.hop(lab, "P2", "O1", "back")
    wrong = entry_ids(branch_inbox(lab, "P1"), delivery)
    require(not wrong, "same_cwd_pi_received_out")
    return {"run": run.prefix, "list_pages": n, "directions": [out, back],
            "P1_out_branch_matches": len(wrong)}


def case_100(lab):
    run = Run(3)
    scopes = {alias: tuple(lab.db.execute(
        "SELECT ref_workspace_id,profile FROM sessions WHERE session_key=?", (lab.ids[alias],)
    ).fetchone()) for alias in ("H1", "O1", "P2")}
    require(scopes["H1"] == scopes["P2"] and scopes["H1"][0] == scopes["O1"][0]
            and scopes["H1"][1] != scopes["O1"][1], "scope_setup_mismatch")
    items, n = pages(lab, "H1", "list")
    listed(items, lab.ids["P2"], "P2")
    require([item["session_id"] for item in items] == [lab.ids["P2"]], "scope_list_not_exclusively_P2")
    allowed, _ = run.hop(lab, "H1", "P2", "allowed")
    before = counts(lab)
    previous = [e["id"] for e in branch_inbox(lab, "O1")]
    denied = send(lab, "H1", "O1", run.marker("denied"))
    code = denied.get("error", denied.get("code"))
    if isinstance(code, dict):
        code = code.get("code")
    require(code in ("forbidden", "not_found") and not {"message_id", "delivery_id"}.intersection(denied),
            "foreign_profile_denial_missing")
    require(counts(lab) == before, "denial_wrote_business_rows")
    require([e["id"] for e in branch_inbox(lab, "O1")] == previous, "denial_changed_O1_inbox")
    return {"run": run.prefix, "list_pages": n, "visible_peers": ["P2"], "allowed": allowed, "O1_list_matches": 0,
            "denial": {"layer": "native_tool_result", "code": code, "success_ids": 0,
                       "new_messages": 0, "new_deliveries": 0, "new_branch_entries": 0}}


def case_101(lab):
    run = Run(4)
    host = lab.hosts["O2"]
    before = counts(lab)
    prior = [e["id"] for e in branch_inbox(lab, "O2")]
    lab.hosts["P1"].cancel_send(lab.ids["O2"], run.marker("cancel"))
    require(before == counts(lab) and prior == [e["id"] for e in branch_inbox(lab, "O2")],
            "cancel_created_delivery")
    barrier = Barrier(2)

    def concurrent(sender):
        barrier.wait(timeout=10)
        return send(lab, sender, "O2", run.marker(sender))

    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = {sender: pool.submit(concurrent, sender) for sender in ("P1", "H2")}
        responses = {sender: job.result() for sender, job in jobs.items()}
    rows = [run.receive(lab, sender, "O2", sender, result) for sender, result in responses.items()]
    entries = branch_inbox(lab, "O2")
    previous = {key: entry_ids(entries, key) for key in run.deliveries}

    def generation():
        row = lab.db.execute("SELECT incarnation FROM sessions WHERE session_key=? AND status='ONLINE'",
                             (lab.ids["O2"],)).fetchone()
        require(row is not None, "logical_session_missing")
        return row[0]

    old = generation()
    host.reconnect()
    new = generation()
    require(new == old + 1, "same_session_generation_did_not_advance")
    after, _ = run.hop(lab, "P1", "O2", "after")
    entries = branch_inbox(lab, "O2")
    require(all(len(ids) == 1 and entry_ids(entries, key) == ids for key, ids in previous.items()),
            "old_delivery_replayed_or_branch_changed")
    require(counts(lab) == (before[0] + 3, before[1] + 3), "unexpected_concurrent_business_rows")
    return {"run": run.prefix, "cancel_new_messages": 0, "cancel_new_deliveries": 0,
            "cancel_new_branch_entries": 0, "directions": [*rows, after],
            "incarnations": [old, new], "old_entries_retained_once": len(previous)}


def case_102(lab):
    run = Run(5)
    base = urlsplit(lab.url)
    origin = f"{base.scheme}://{base.netloc}"
    with open_stdio(lab.stdio_bin, lab.cwds["B"], origin + "/mcp", lab.token_files["D"]) as proxy:
        scope = {"workspace": lab.workspace, "profile": lab.profile}
        registered = proxy.tool("mayhem_ops", "sessions.register", {
            "host_kind": "operator", "capabilities": ["message_send"],
            "introduction": "D synthetic STDIO client",
        }, {"scope": scope})
        session, incarnation = registered["session_id"], registered["incarnation"]
        require(session and session not in lab.ids.values() and incarnation == 1, "stdio_session_not_new")
        response = proxy.tool("mayhem", "send", {
            "recipient_session_id": lab.ids["H1"], "text": run.marker("pipe"),
        }, {"session_id": session, "incarnation": incarnation, "scope": scope,
            "idempotency_key": run.marker("pipe")})
        transport_id = proxy.request_id
        pipe = run.receive(lab, "D", "H1", "pipe", response, sender_id=session)
        exit_code = proxy.eof()
    conn = http.client.HTTPConnection(base.hostname, base.port, timeout=5)
    try:
        conn.request("GET", "/ready")
        ready = conn.getresponse().status
    finally:
        conn.close()
    require(ready == 200, "core_lost_after_stdio_eof")
    after_eof, _ = run.hop(lab, "H1", "O1", "http")
    return {"run": run.prefix, "stdio": pipe, "send_jsonrpc_id": transport_id,
            "proxy_exit": exit_code, "core_ready": ready, "http_after_eof": after_eof}
