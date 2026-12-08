"""TASK-152 AC3: native optional operations against the disposable real Broker.

Run from the repository root after integrating the candidate, with the binary and
host prerequisites of parity_roundtrip configured:
    python3 -m unittest discover -s packages/mayhem-server/app/tests/e2e -p parity_optional.py -v

The provider scripts native tool calls only; it never fabricates operation results.
"""

import unittest

from host_roundtrip_driver import _schema_actions
from parity_roundtrip import native_lab


def stored(lab, alias):
    session = lab.ids[alias]
    row = lab.db.execute(
        "SELECT introduction, introduction_updated_at FROM sessions WHERE session_key=?",
        (session,),
    ).fetchone()
    if row is None:
        raise AssertionError("missing Broker session")
    history = lab.db.execute(
        "SELECT h.previous_introduction, h.introduction, h.changed_at "
        "FROM session_introduction_history h JOIN sessions s ON s.id=h.ref_session_id "
        "WHERE s.session_key=? ORDER BY h.id", (session,),
    ).fetchall()
    return tuple(row), [tuple(item) for item in history]


def assert_native_operations(test, host, kind):
    tools = [tool["function"] for tool in host.wire.requests(kind)[0]["tools"]]
    operations = [tool for tool in tools if tool["name"] == "mayhem_ops"]
    test.assertEqual(len(operations), 1)
    test.assertEqual(_schema_actions(operations[0]["parameters"]),
                     {"messages.status", "sessions.update_introduction"})


def denied(test, result):
    test.assertIsInstance(result, dict)
    test.assertIn(result.get("code", result.get("error")), ("forbidden", "not_found"))


class NativeOptionalOperations(unittest.TestCase):
    def test_hermes_and_omp_authorized_operations_and_ownership(self):
        with native_lab(optional=True) as lab:
            for alias in ("H1", "O1"):
                assert_native_operations(self, lab.hosts[alias], "hermes" if alias.startswith("H") else "omp")
            for alias, peer in (("H1", "O1"), ("O1", "H1")):
                with self.subTest(host=alias):
                    before = stored(lab, alias)
                    peer_before = stored(lab, peer)
                    sent = lab.call(alias, "send", {"recipient_session_id": lab.ids[peer],
                                                     "text": "optional operation owned message"})
                    self.assertTrue(sent.get("message_id"), "native send did not return a message ID")
                    status = lab.hosts[alias].call("messages.status", {"message_id": sent["message_id"]})
                    self.assertEqual(status.get("message_id"), sent["message_id"])
                    self.assertEqual(status.get("delivery_id"), sent["delivery_id"])
                    self.assertTrue(status.get("status"))
                    self.assertTrue(status.get("stage"))
                    foreign = lab.call(peer, "send", {"recipient_session_id": lab.ids[alias],
                                                       "text": "optional operation foreign message"})
                    self.assertTrue(foreign.get("message_id"))
                    denied(self, lab.hosts[alias].call("messages.status", {"message_id": foreign["message_id"]}))
                    self.assertEqual(stored(lab, alias), before)
                    self.assertEqual(stored(lab, peer), peer_before)
                    introduction = "TASK-152 optional introduction " + alias
                    update = lab.hosts[alias].call("sessions.update_introduction", {"introduction": introduction})
                    self.assertEqual(update.get("session_id"), lab.ids[alias])
                    self.assertEqual(update.get("introduction"), introduction)
                    updated, history = stored(lab, alias)
                    self.assertEqual(updated[0], introduction)
                    self.assertEqual(updated[1], update.get("introduction_updated_at_ms"))
                    self.assertEqual(len(history), len(before[1]) + 1)
                    self.assertEqual(history[-1][:2], (before[0][0], introduction))
                    self.assertEqual(stored(lab, peer), peer_before)

    def test_exposed_operations_without_grants(self):
        with native_lab(optional=True, ops_grantees=()) as lab:
            for alias in ("H2", "O1"):
                assert_native_operations(self, lab.hosts[alias], "hermes" if alias.startswith("H") else "omp")
            for alias in ("H2", "O1"):
                with self.subTest(host=alias):
                    before = stored(lab, alias)
                    sent = lab.call(alias, "send", {"recipient_session_id": lab.ids["H1"],
                                                    "text": "optional operation no-grant message"})
                    self.assertTrue(sent.get("message_id"))
                    denied(self, lab.hosts[alias].call("messages.status", {"message_id": sent["message_id"]}))
                    denied(self, lab.hosts[alias].call("sessions.update_introduction",
                                                       {"introduction": "must not persist"}))
                    self.assertEqual(stored(lab, alias), before)


if __name__ == "__main__":
    unittest.main()
