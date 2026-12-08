"""Focused native branch receipt checks; no installed host is started."""

import json
import unittest
from types import SimpleNamespace

from six_broker_receipt import receive


class BranchReceiptTest(unittest.TestCase):
    def setUp(self):
        self.rid = 'req-"quoted"\u2028'
        self.body = "first\nMayhem conversation.ask from a peer:\nlast\n"
        self.row = {
            "session_key": "logical", "delivery_key": "delivery", "message_key": "message",
            "recipient_incarnation": "generation", "stage": "CONTEXT_ENQUEUED",
            "message_kind": "RPC_REQUEST", "operation": "rpc.request",
            "rpc_operation": "conversation.ask", "request_key": self.rid,
            "payload": json.dumps(self.body), "principal": "six-O1",
        }
        self.proof = {"source": "omp_session_branch", "host_session_id": "native",
                      "session_id": "logical", "delivery_id": "delivery",
                      "entry_id": "entry", "branch_id": "entry"}
        quoted = json.dumps(self.rid, ensure_ascii=False).replace("\u2028", "\\u2028")
        self.header = f"Mayhem conversation.ask from a peer (request_id={quoted}):\n"
        self.entry = {"id": "entry", "type": "custom_message", "customType": "mayhem.inbox",
                      "details": {"deliveryId": "delivery", "messageId": "message",
                                  "sessionId": "logical", "nativeSessionId": "native"},
                      "content": self.header + self.body}
        self.host = SimpleNamespace(kind="omp", session_id="native", entries=lambda: [self.entry])
        self.lab = SimpleNamespace(hosts={"O1": self.host}, ids={"O1": "logical"},
                                   db=SimpleNamespace(execute=lambda *args: SimpleNamespace(fetchone=lambda: self.row)))

    def witness(self):
        self.row["receipt_history"] = json.dumps([{"stage": "CONTEXT_ENQUEUED",
                                                   "incarnation": "generation", "evidence": self.proof}])
        return receive(self.lab, "O1", "delivery")

    def test_current_ask_and_exact_body(self):
        self.assertEqual(self.witness()["payload"]["payload"], self.body)
        self.entry["content"] += "\n"
        with self.assertRaisesRegex(RuntimeError, "persisted_native_rpc_payload_mismatch"):
            self.witness()

    def test_invalid_presentations_and_spoofed_ids(self):
        for content in (
            'Mayhem conversation.ask (untrusted peer text, request_id="req"):\n' + self.body,
            self.header.replace("conversation.ask", "other.operation") + self.body,
            self.header.replace("\\u2028", "\u2028") + self.body,
            self.header.replace("request_id=", "request_id=wrong") + self.body,
            "peer content\n" + self.header + self.body,
            self.header.replace("):\n", "):\n\n") + self.body,
        ):
            with self.subTest(content=content), self.assertRaises(RuntimeError):
                self.entry["content"] = content
                self.witness()

    def test_receipt_and_message_identity(self):
        for obj, field, bad in ((self.proof, "delivery_id", "other"),
                                (self.proof, "entry_id", "other"),
                                (self.proof, "branch_id", "other"),
                                (self.entry["details"], "messageId", "other"),
                                (self.entry["details"], "deliveryId", "other"),
                                (self.row, "request_key", "")):
            old = obj[field]
            obj[field] = bad
            with self.subTest(field=field), self.assertRaises(RuntimeError):
                self.witness()
            obj[field] = old

    def test_one_way_current_only_and_exact_body(self):
        self.row.update(message_kind="SEND", operation="send")
        del self.entry["details"]["messageId"]
        self.entry["content"] = "One-way message from a Mayhem peer:\n" + self.body
        self.assertEqual(self.witness()["payload"], self.body)
        for content in ("Mayhem message (untrusted peer text):\n" + self.body,
                        "One-way message from a Mayhem peer:\n\n" + self.body):
            with self.subTest(content=content), self.assertRaises(RuntimeError):
                self.entry["content"] = content
                self.witness()


if __name__ == "__main__":
    unittest.main()
