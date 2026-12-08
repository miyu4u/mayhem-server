"""Offline contract tests for the host roundtrip evidence reducer and readers."""
from contextlib import closing
import importlib.util
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("verify-host-roundtrip.py")
spec = importlib.util.spec_from_file_location("host_roundtrip", SCRIPT)
fixture = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixture)


class SourceObservationTests(unittest.TestCase):
    def test_git_worktree_and_revision(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            def git(*args):
                return subprocess.run(
                    ["git", "-C", str(root), *args], capture_output=True, text=True, check=True
                ).stdout.strip()

            git("init", "-q")
            git("config", "user.email", "test@example.invalid")
            git("config", "user.name", "Test")
            tracked = root / "driver.py"
            tracked.write_text("original\n")
            git("add", "driver.py")
            git("commit", "-qm", "initial")
            head = git("rev-parse", "HEAD")
            clean = fixture.observe_source(root)
            self.assertEqual(clean["revision"], head)
            self.assertEqual(clean["worktree_state"], "clean")
            self.assertEqual(fixture.observe_source(root, head), clean)
            with self.assertRaisesRegex(fixture.FixtureError, "source_revision_mismatch"):
                fixture.observe_source(root, "0" * 40)
            tracked.write_text("modified\n")
            self.assertEqual(fixture.observe_source(root, head)["worktree_state"], "modified")
            tracked.write_text("original\n")
            (root / "untracked").write_text("new\n")
            self.assertEqual(fixture.observe_source(root)["worktree_state"], "modified")

    def test_revision_option_for_all_modes(self):
        common = ["--hermes-source", "/tmp/source", "--hermes-python", "/tmp/python",
                  "--core", "/tmp/core", "--migration", "/tmp/migration"]
        for mode in ("preflight", "prepare", "run"):
            args = [mode, *common]
            if mode == "run":
                args += ["--scenario", "/tmp/driver.py"]
            with self.subTest(mode=mode):
                self.assertIsNone(fixture.parse(args).revision)
                self.assertEqual(fixture.parse([*args, "--revision", "a" * 40]).revision, "a" * 40)


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name).resolve()
        self.reader = fixture.Fixture.__new__(fixture.Fixture)
        self.reader.hermes_home = root / "hermes"
        self.reader.hermes_home.mkdir(mode=0o700)
        self.reader.omp_sessions = root / "omp"
        self.reader.omp_sessions.mkdir(mode=0o700)
        self.reader.evidence = self.evidence = fixture.Evidence()
        for host in fixture.HOSTS:
            self.evidence.register(host, host + "-native", host + "-broker")
            self.evidence.model_request(host, host + "-native", [{"name": "mayhem"}])
        self.db = self.reader.hermes_home / "state.db"
        with closing(sqlite3.connect(self.db)) as db:
            db.execute(
                "CREATE TABLE messages (id INTEGER, session_id TEXT, role TEXT, tool_name TEXT, "
                "tool_call_id TEXT, content TEXT)"
            )

    def emit_direction(self, sender, *, request_override=None):
        receiver = next(h for h in fixture.HOSTS if h != sender)
        message = {"message_id": sender + "-message", "delivery_id": sender + "-msg-delivery"}
        request = {"request_id": sender + "-request", "delivery_id": sender + "-req-delivery"}
        e = self.evidence
        e.event(sender, "send", sender, sender + "-native", tool_call_id="send-call", **message)
        e.event(sender, "message_received", receiver, receiver + "-native", tool_call_id="inbox-message", **message)
        e.event(sender, "ask", sender, sender + "-native", tool_call_id="ask-call", status="accepted", **request)
        e.event(sender, "request_received", receiver, receiver + "-native", tool_call_id="inbox-request", **request)
        e.event(sender, "reply", receiver, receiver + "-native", tool_call_id="reply-call", status="succeeded", **(request_override or request))
        e.event(sender, "status", sender, sender + "-native", tool_call_id="status-call", status="succeeded", **request)
        for ids in (message, request):
            e.receipt(receiver, receiver + "-broker", ids["delivery_id"], fixture.STAGES[receiver])
        return receiver, message, request

    def hermes_records(self, message, request, *, session="hermes-native", call_message="inbox-message", call_request="inbox-request"):
        with closing(sqlite3.connect(self.db)) as db, db:
            for row_id, call, ids in ((1, call_message, message), (2, call_request, request)):
                db.execute("INSERT INTO messages VALUES (?, ?, 'tool', 'mayhem', ?, ?)",
                           (row_id, session, call, json.dumps({"structuredContent": {"items": [ids]}})))
        self.reader.observe_hermes_inbox("hermes-native", "inbox-message")
        self.reader.observe_hermes_inbox("hermes-native", "inbox-request")

    def omp_records(self, message, request, *, tip="request", request_parent="message", header_id="omp-native"):
        path = self.reader.omp_sessions / "private.jsonl"
        records = [
            {"type": "session", "id": header_id},
            {"type": "custom_message", "customType": "mayhem", "id": "message", "parentId": None,
             "details": {"deliveryId": message["delivery_id"]}},
            {"type": "custom_message", "customType": "mayhem", "id": "request", "parentId": request_parent,
             "details": {"deliveryId": request["delivery_id"]}},
            {"type": "message", "id": "sibling", "parentId": "message"},
        ]
        path.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
        self.reader.observe_omp_branch(path, "omp-native", tip, "mayhem")

    def assessment(self, sender):
        receiver = next(h for h in fixture.HOSTS if h != sender)
        return self.evidence.report("native_observations_for_review")["directions"][sender + "_to_" + receiver]["assessment"]

    def test_native_persistence_correlates_both_directions_and_sources_are_distinct(self):
        _, hm, hr = self.emit_direction("hermes")
        _, om, or_ = self.emit_direction("omp")
        self.omp_records(hm, hr)
        self.hermes_records(om, or_)
        report = self.evidence.report("native_observations_for_review")
        for sender in fixture.HOSTS:
            self.assertEqual(self.assessment(sender), "correlated")
            receiver = next(h for h in fixture.HOSTS if h != sender)
            observations = report["directions"][sender + "_to_" + receiver]["observations"]
            received = [o for o in observations if o["phase"] in ("message_received", "request_received")]
            self.assertEqual(len(received), 2)
            for record in received:
                self.assertEqual(record["source"], "hermes_explicit_inbox" if receiver == "hermes" else "omp_adapter_poll")
                self.assertEqual(record["host_persistence"][0]["source"], "hermes_sqlite_messages" if receiver == "hermes" else "omp_session_branch")
                self.assertNotEqual(record["host_session_id"], record["session_id"])
                self.assertNotEqual(record["delivery_id"], record["host_persistence"][0]["entry_id"])

    def test_reply_chain_mismatch_is_unconfirmed(self):
        _, message, request = self.emit_direction("omp", request_override={"request_id": "wrong-request", "delivery_id": "omp-req-delivery"})
        self.hermes_records(message, request)
        self.assertEqual(self.assessment("omp"), "unconfirmed")

    def test_hermes_wrong_tool_call_or_session_or_missing_persistence(self):
        for fault in ("call", "session", "missing"):
            with self.subTest(fault=fault):
                # Each subcase gets an independent database and reducer.
                case = EvidenceTests(methodName="runTest")
                case.setUp()
                try:
                    _, message, request = case.emit_direction("omp")
                    if fault != "missing":
                        case.hermes_records(message, request, session="other-session" if fault == "session" else "hermes-native", call_request="wrong-call" if fault == "call" else "inbox-request")
                    self.assertEqual(case.assessment("omp"), "unconfirmed")
                finally:
                    case.doCleanups()

    def test_omp_wrong_tip_sibling_wrong_session_and_missing_persistence(self):
        for fault in ("wrong-tip", "sibling", "session", "missing"):
            with self.subTest(fault=fault):
                case = EvidenceTests(methodName="runTest")
                case.setUp()
                try:
                    _, message, request = case.emit_direction("hermes")
                    if fault != "missing":
                        case.omp_records(message, request, tip={"wrong-tip": "absent", "sibling": "sibling"}.get(fault, "request"), header_id="wrong-session" if fault == "session" else "omp-native")
                    self.assertEqual(case.assessment("hermes"), "unconfirmed")
                finally:
                    case.doCleanups()

    def test_omp_branch_change_does_not_reuse_prior_persistence(self):
        _, message, request = self.emit_direction("hermes")
        self.omp_records(message, request)
        self.assertEqual(self.assessment("hermes"), "correlated")
        self.omp_records(message, request, tip="sibling")
        self.assertEqual(self.assessment("hermes"), "unconfirmed")

    def test_omp_native_title_slot_is_not_session_identity(self):
        _, message, request = self.emit_direction("hermes")
        self.omp_records(message, request)
        path = self.reader.omp_sessions / "private.jsonl"
        transcript = path.read_bytes()
        fields = {"type": "title", "v": 1, "title": "", "updatedAt": "2000-01-01T00:00:00Z", "pad": ""}
        size = len(json.dumps(fields, separators=(",", ":")).encode()) + 1
        fields["pad"] = "x" * (256 - size)
        slot = json.dumps(fields, separators=(",", ":")).encode() + b"\n"
        self.assertEqual(len(slot), 256)
        for prefix, records, expected in (
            (slot, transcript, "correlated"),
            (slot + slot, transcript, "unconfirmed"),
            (slot.replace(b"\n", b" \n"), transcript, "unconfirmed"),
            (slot, transcript.replace(b"omp-native", b"wrong-native"), "unconfirmed"),
            (slot, b"malformed\n" + transcript.split(b"\n", 1)[1], "unconfirmed"),
        ):
            path.write_bytes(prefix + records)
            self.reader.observe_omp_branch(path, "omp-native", "request", "mayhem")
            self.assertEqual(self.assessment("hermes"), expected)

    def test_registered_first_provider_request_and_later_ops_load(self):
        evidence = fixture.Evidence()
        evidence.model_request("omp", "omp-native", [{"name": "mayhem"}])
        evidence.register("omp", "omp-native", "omp-broker")
        evidence.model_request("omp", "omp-native", [{"name": "mayhem"}])
        self.assertIsNone(evidence.report("native_observations_for_review")["hosts"]["omp"]["first_provider_request"])
        self.evidence.model_request("omp", "omp-native", [{"function": {"name": "mayhem_ops"}}])
        host = self.evidence.report("native_observations_for_review")["hosts"]["omp"]
        self.assertEqual(host["first_provider_request"]["tools"], ["mayhem"])
        self.assertTrue(host["mayhem_ops_loaded"])

    def test_sensitive_values_are_not_public_even_in_id_slots(self):
        secrets = ["SENTINEL_BODY", "SENTINEL_BEARER", "SENTINEL_RESUME", "SENTINEL_PROOF", "SENTINEL_DIGEST"]
        e = fixture.Evidence()
        e.register("hermes", secrets[0], secrets[1])
        e.register("omp", secrets[2], secrets[3])
        e.model_request("hermes", secrets[0], [{"name": secrets[4], "body": secrets[0]}])
        e.event("hermes", "send", "hermes", secrets[0], message_id=secrets[1], delivery_id=secrets[2], tool_call_id=secrets[4], body=secrets[0], bearer=secrets[1], resume=secrets[2], proof=secrets[3], digest=secrets[4])
        e.event("hermes", "message_received", "omp", secrets[2], message_id=secrets[1], delivery_id=secrets[2], tool_call_id=secrets[3], body=secrets[0])
        e.persisted("omp", secrets[2], secrets[2], secrets[4], branch_id=secrets[3], proof=secrets[3])
        public = json.dumps(e.report("native_observations_for_review"))
        for secret in secrets:
            self.assertNotIn(secret, public)

    def test_cli_sample_is_explicitly_synthetic_not_host_acceptance(self):
        result = subprocess.run([sys.executable, str(SCRIPT), "sample"], text=True, capture_output=True, check=True)
        report = json.loads(result.stdout)
        self.assertEqual(report["kind"], "synthetic_example_not_host_acceptance")
        self.assertEqual(report, fixture.sample())
        self.assertEqual({d["assessment"] for d in report["directions"].values()}, {"correlated", "unconfirmed"})


if __name__ == "__main__":
    unittest.main()
