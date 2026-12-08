"""Verify fixture credentials and the metadata-only Core relay."""

from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import http.client
import json
import os
from pathlib import Path
import sqlite3
import stat
import tempfile
from threading import Thread
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from host_roundtrip_driver import GRANTS, Scenario, ScenarioFailure, _schema_actions, _seed_workspace, configure
from host_roundtrip_observer import Event, Observer
from host_roundtrip_provider import ModelWire


class CorePeer(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.requests.append((self.path, self.headers.get("Authorization"), request))
        if request["id"] == "redirect":
            self.send_response(307)
            self.send_header("Location", "http://example.invalid/forbidden")
            self.end_headers()
            return
        result = {"delivery_id": "dly-1", "stage": "delivered", "last_receipt_at": 1700000000000,
                  "private_body": "sensitive-body"}
        if request["id"] == "wrong":
            result["delivery_id"] = "other"
        response = {"jsonrpc": "2.0", "id": request["id"], "result": {"structuredContent": result}}
        size = json.dumps(response).encode()
        payload = b"data: " + size + b"\n\n" if request["id"] == "stream" else size
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream" if request["id"] == "stream" else "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


@contextmanager
def core_peer():
    with ThreadingHTTPServer(("127.0.0.1", 0), CorePeer) as server:
        server.requests = []
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


class DriverBoundaryTests(unittest.TestCase):
    def fixture(self, home, port):
        files = {host: home / f"{host}.bearer" for host in ("hermes", "omp")}
        for host, path in files.items():
            path.write_text(f"fixture-{host}-only\n", encoding="ascii")
        return SimpleNamespace(root=home, scope={"workspace": "temporary-ws", "profile": "roundtrip"},
                               bearer_files=files, core_env={}, args=SimpleNamespace(port=port),
                               groups=[SimpleNamespace(pid=os.getpid(), poll=lambda: None)],
                               report={"core_health": "observed", "broker_readiness": "observed"})

    def test_credentials_are_private_scope_and_relation_grants(self):
        with tempfile.TemporaryDirectory() as root:
            fixture = self.fixture(Path(root), 0)
            configure(fixture)
            path = Path(fixture.core_env["MAYHEM_CREDENTIALS_FILE"])
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            entries = json.loads(path.read_text())["credentials"]
            self.assertEqual([entry["principal"] for entry in entries], ["fixture-hermes", "fixture-omp"])
            for entry in entries:
                grant, = entry["grants"]
                self.assertEqual(grant["scope"], fixture.scope)
                self.assertEqual(len(grant["invoke"]), len(GRANTS))
                invocations = {item["action"]: item.get("resource") for item in grant["invoke"]}
                self.assertEqual(invocations["messages.ack"], {"kind": "delivery", "relation": "own_delivery"})
                self.assertEqual(invocations["inbox"], {"kind": "session", "relation": "own_session"})
                self.assertIsNone(invocations["sessions.register"])
                self.assertNotIn("*", json.dumps(grant))
        self.assertEqual(_schema_actions({"anyOf": [
            {"properties": {"action": {"enum": ["send", "ask"]}}},
            {"properties": {"action": {"const": "inbox"}}},
        ]}), {"send", "ask", "inbox"})

    def test_workspace_seed_uses_only_the_owned_migrated_database(self):
        with tempfile.TemporaryDirectory() as root, tempfile.TemporaryDirectory() as outside:
            home = Path(root)
            fixture = self.fixture(home, 0)
            fixture.database = home / "not-migrated.sqlite"
            fixture.report["sqlite_migration"] = "observed"
            with self.assertRaisesRegex(ScenarioFailure, "workspace_bootstrap_boundary"):
                _seed_workspace(fixture)
            self.assertFalse(fixture.database.exists())
            other = Path(outside) / "unowned.sqlite"
            other.touch()
            fixture.database.symlink_to(other)
            with self.assertRaisesRegex(ScenarioFailure, "workspace_bootstrap_boundary"):
                _seed_workspace(fixture)
            self.assertEqual(other.stat().st_size, 0)
            fixture.database.unlink()
            with closing(sqlite3.connect(fixture.database)) as db:
                db.execute("CREATE TABLE workspace (_created_at INT, _updated_at INT, workspace_key TEXT UNIQUE, display_name TEXT)")
                db.execute("CREATE TABLE seaql_migrations (version TEXT PRIMARY KEY)")
                db.execute("INSERT INTO seaql_migrations VALUES ('unexpected value')")
                db.commit()
                with self.assertRaisesRegex(ScenarioFailure, "invalid_fixture_schema_versions"):
                    _seed_workspace(fixture)
                self.assertNotIn("schema_versions", fixture.report)
                self.assertEqual(db.execute("SELECT workspace_key FROM workspace").fetchall(), [])
                db.execute("DELETE FROM seaql_migrations")
                versions = ["m20261121_000001_initial_schema", "m20261201_000002_session_introductions"]
                db.executemany("INSERT INTO seaql_migrations VALUES (?)", [(version,) for version in reversed(versions)])
                db.commit()
                _seed_workspace(fixture)
                self.assertEqual(fixture.report["schema_versions"], versions)
                self.assertEqual(db.execute("SELECT workspace_key FROM workspace").fetchall(),
                                 [(fixture.scope["workspace"],)])

    def test_omp_waits_for_auto_inbox_then_rechecks_receipts_against_current_ancestry(self):
        binding = Event(1, "omp", "sessions.register", "broker-session", 1, {})
        direct = {"message_id": "message", "delivery_id": "direct"}
        request = {"request_id": "request", "delivery_id": "ask"}
        seen, turns = [], []
        now = 0.0

        def advance(interval):
            nonlocal now
            now += interval

        def events(**filters):
            self.assertEqual(filters["host"], "omp")
            if filters.get("action") == "messages.ack":
                branch = "active-tip" if turns else "sibling-tip"
                return tuple(Event(4, "omp", "messages.ack", binding.session_id, binding.incarnation, {
                    "source": "omp_session_branch", "host_session_id": "native", "session_id": binding.session_id,
                    "stage": "context_enqueued", "delivery_id": item["delivery_id"], "branch_id": branch,
                    "entry_id": item["delivery_id"] + "-entry",
                }) for item in (direct, request))
            seen.append(now)
            items = (direct, request) if len(seen) > 2 else (direct,)
            return (Event(2, "omp", "inbox", binding.session_id, binding.incarnation, {"items": items}),)

        history = {("omp", "native", item["delivery_id"]): [(item["delivery_id"] + "-entry", {})]
                   for item in (direct, request)}
        fixture = SimpleNamespace(check_interruption=lambda: None, evidence=SimpleNamespace(history=history),
                                  observe_omp_branch=lambda *_args: frozenset({"active-tip"}))
        observer = SimpleNamespace(events=events)
        controller = SimpleNamespace(branch=lambda: (Path("fixture-session"), "native", "active-tip"))
        with patch("host_roundtrip_driver._hosts", return_value={"omp": controller}):
            scenario = Scenario(fixture, observer, None)
        scenario.bindings["omp"] = binding
        scenario.states["omp"] = "native"
        with (patch("host_roundtrip_driver.sleep", side_effect=advance),
              patch("host_roundtrip_driver.monotonic", side_effect=lambda: now),
              patch.object(scenario, "_turn", side_effect=lambda host: turns.append((host, now)))):
            self.assertEqual(scenario._read_omp("direct", "request"), (direct, request))
        (host, when), = turns
        self.assertEqual(host, "omp")
        self.assertGreater(when, seen[2])

    @unittest.skipUnless(Path("/usr/sbin/lsof").is_file(), "requires native lsof")
    def test_exact_relay_preserves_request_and_does_not_keep_body_credentials_or_digest(self):
        with tempfile.TemporaryDirectory() as root, core_peer() as peer:
            fixture = self.fixture(Path(root), peer.server_port)
            observer = Observer(fixture)
            with ModelWire(observer.relay, observer.record_provider) as wire:
                for request_id, bearer, status in (
                    ("stream", "fixture-hermes-only", 200),
                    ("wrong", "fixture-hermes-only", 200),
                    ("redirect", "fixture-hermes-only", 502),
                    ("forbidden", "unknown-bearer", 403),
                ):
                    request = {
                        "jsonrpc": "2.0", "id": request_id, "method": "tools/call", "params": {
                            "name": "mayhem_ops", "arguments": {
                                "action": "messages.ack", "args": {
                                    "delivery_id": "dly-1", "stage": "delivered",
                                    "evidence": {"source": "hermes:state.db:tool-result:v1",
                                                 "native_row_id": "4", "proof_digest": "sensitive-digest"},
                                },
                                "context": {"session_id": "sess-1", "incarnation": 1},
                            },
                        },
                    }
                    connection = http.client.HTTPConnection("127.0.0.1", wire.port, timeout=4)
                    try:
                        connection.request("POST", "/mcp", json.dumps(request),
                                           {"Authorization": f"Bearer {bearer}", "Content-Type": "application/json"})
                        response = connection.getresponse()
                        self.assertEqual(response.status, status)
                        self.assertIsNone(response.getheader("Location"))
                        response.read()
                    finally:
                        connection.close()
                    if status != 403:
                        self.assertEqual(peer.requests[-1], ("/mcp", f"Bearer {bearer}", request))
                captured, = observer.events()
                self.assertEqual(captured.fields,
                                 {"delivery_id": "dly-1", "stage": "delivered", "native_row_id": "4",
                                  "source": "hermes:state.db:tool-result:v1"})
                self.assertEqual(len(peer.requests), 3)
                for secret in ("fixture-hermes-only", "sensitive-digest", "sensitive-body"):
                    self.assertNotIn(secret, repr(observer.events()))
