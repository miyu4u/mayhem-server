"""Join Core receipt evidence to the exact entry in its owning native conversation."""

import json
import time

from six_broker_client import require


def _receipt(row, stage):
    if row["stage"] == "QUEUED":
        return None
    history = [r for r in json.loads(row["receipt_history"]) if r.get("stage") == stage]
    require(row["stage"] == stage and len(history) == 1 and isinstance(history[0].get("evidence"), dict)
            and history[0].get("incarnation") == row["recipient_incarnation"], "receipt_generation_or_stage_mismatch")
    return history[0]["evidence"]


def _hermes_inbox(lab, alias, delivery_id):
    args, cursors = {}, set()
    while True:
        page = lab.call(alias, "inbox", args)
        require(isinstance(page.get("items"), list), "explicit_native_inbox_failed")
        if any(item.get("delivery_id") == delivery_id for item in page["items"]) or not page["has_more"]:
            return
        cursor = page.get("next_cursor")
        require(isinstance(cursor, str) and cursor and cursor not in cursors, "explicit_inbox_cursor_invalid")
        cursors.add(cursor)
        args = {"cursor": cursor}


def _hermes_witness(host, proof, row):
    require(proof.get("source") == "hermes:state.db:tool-result:v1"
            and proof.get("native_session_id") == host.session_id, "hermes_receipt_wrong_session")
    # rows() selects only persisted tool results of the live viewer's native session.
    match = [r for r in host.rows() if r["row_id"] == proof.get("native_row_id")
             and r["tool_call_id"] == proof.get("tool_call_id") and r["tool_name"] == "mayhem"]
    require(len(match) == 1, "hermes_receipt_has_no_unique_native_row")
    items = [i for i in match[0]["result"]["items"] if i["delivery_id"] == row["delivery_key"]]
    require(len(items) == 1 and items[0]["message_id"] == row["message_key"], "hermes_native_item_mismatch")
    return match[0]["row_id"], items[0]["payload"]


def _branch_witness(host, proof, row):
    native = host.session_id
    logical, delivery = row["session_key"], row["delivery_key"]
    require(all(isinstance(value, str) and value.strip() for value in
                (native, logical, delivery, row["message_key"]))
            and proof.get("source") == host.kind + "_session_branch" and proof.get("host_session_id") == native
            and proof.get("session_id") == logical and proof.get("delivery_id") == delivery,
            "receipt_not_from_bound_branch")
    entries = host.entries()  # selected leaf's ancestry, not an arbitrary journal tail
    position = {e["id"]: i for i, e in enumerate(entries)}
    emitted = [e for e in entries if e.get("type") == "custom_message" and e.get("customType") == "mayhem.inbox"
               and e.get("details", {}).get("deliveryId") == delivery]
    require(len(emitted) == 1, "receipt_has_no_unique_native_entry")
    entry = emitted[0]
    details = entry["details"]
    require(entry["id"] == proof.get("entry_id") and entry.get("excludeFromContext") is not True
            and details.get("sessionId") == logical and details.get("nativeSessionId") == native
            # First-turn entries also carry the message ID. Ordinary follow-ups
            # identify the same Broker row by its unique delivery ID.
            and ("messageId" not in details or details["messageId"] == row["message_key"])
            and position[entry["id"]] <= position.get(proof.get("branch_id"), -1),
            "receipt_not_on_current_native_branch")
    content = entry["content"]
    # The native entry is the adapter's rendered context, not raw MCP JSON.
    # Verify its operation, quoted request ID and text against the stored request;
    # never substitute the Broker's payload for missing/queued native content.
    if row["message_kind"] == "RPC_REQUEST":
        operation = row["rpc_operation"]
        rid = row["request_key"]
        require(isinstance(rid, str) and bool(rid.strip()), "native_context_request_id_mismatch")
        quoted = json.dumps(rid, ensure_ascii=False, separators=(",", ":")).replace("\u2028", "\\u2028").replace("\u2029", "\\u2029")
        prefix = f"Mayhem conversation.ask from a peer (request_id={quoted}):\n"
        require(operation == "conversation.ask" and isinstance(content, str) and content.startswith(prefix),
                "native_context_not_rendered_ask")
        payload = {"kind": row["operation"], "operation": operation, "request_id": rid, "payload": content[len(prefix):]}
    else:
        prefix = "One-way message from a Mayhem peer:\n"
        require(isinstance(content, str) and content.startswith(prefix), "native_context_not_rendered_message")
        payload = content[len(prefix):]
    return entry["id"], payload


def receive(lab, alias, delivery_id):
    host = lab.hosts[alias]
    hermes = alias.startswith("H")
    expected = "DELIVERED" if hermes else "CONTEXT_ENQUEUED"
    deadline = time.monotonic() + 30
    next_boundary = time.monotonic() + .4
    if hermes:
        _hermes_inbox(lab, alias, delivery_id)
    while time.monotonic() < deadline:
        row = lab.db.execute("""
            SELECT d.delivery_key,d.recipient_incarnation,d.stage,d.receipt_history,
                   m.message_key,m.message_kind,m.operation,m.rpc_operation,m.request_key,m.payload,
                   s.session_key,s.principal
              FROM deliveries d JOIN messages m ON m.id=d.ref_message_id
              JOIN sessions s ON s.id=d.ref_recipient_session_id
             WHERE d.delivery_key=? AND d.stream='inbox' AND m.ref_target_session_id=s.id
               AND m.ref_workspace_id=s.ref_workspace_id AND m.profile=s.profile
        """, (delivery_id,)).fetchone()
        require(row and row["session_key"] == lab.ids[alias] and row["principal"] == "six-" + alias,
                "delivery_not_addressed_to_this_native_session")
        proof = _receipt(row, expected)
        if proof is not None:
            entry, payload = (_hermes_witness if hermes else _branch_witness)(host, proof, row)
            stored = json.loads(row["payload"])
            if row["message_kind"] == "RPC_REQUEST":
                require(isinstance(payload, dict) and payload.get("kind") == row["operation"] == "rpc.request"
                        and payload.get("operation") == row["rpc_operation"] and payload.get("request_id") == row["request_key"]
                        and payload.get("payload") == stored, "persisted_native_rpc_payload_mismatch")
            else:
                require(payload == stored, "persisted_native_text_mismatch")
            return {"native": alias, "entry_id": entry, "native_session_id": host.session_id,
                    "recipient_session_id": row["session_key"], "incarnation": row["recipient_incarnation"],
                    "delivery_id": delivery_id, "message_id": row["message_key"], "receipt": expected.lower(),
                    "payload": payload}
        # OMP may buffer nextTurn until another native prompt; Hermes may need
        # another real boundary to reconcile a result already committed by the host.
        # list is read-only and never fabricates either an inbox entry or an ACK.
        if (alias.startswith("O") or hermes) and time.monotonic() >= next_boundary:
            page = lab.call(alias, "list", {})
            require("items" in page, "native_receiver_boundary_failed")
            next_boundary = time.monotonic() + 1
        time.sleep(.05)
    raise RuntimeError(alias + "_persisted_" + expected.lower() + "_receipt_missing")
