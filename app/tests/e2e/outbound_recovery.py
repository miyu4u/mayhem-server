"""Process crash acceptance for the three adapters against a migrated loopback Broker."""

from contextlib import closing
from functools import partial
import importlib
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import stat
import sys
from types import SimpleNamespace


PACKAGES = Path(__file__).resolve().parents[4]
SCRIPT = Path(__file__).resolve()


def hermes_child(native, phase, action, target, body):
    sys.path.insert(0, str(Path(os.environ["MAYHEM_TEST_HERMES_ADAPTER"]) / "src"))
    from mayhem_interconnect_adapter_hermes.main import create_gateway
    from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter
    from mayhem_interconnect_adapter_hermes.connector.mcp.client import MCPClient
    from mayhem_interconnect_adapter_hermes.connector.mcp.transports.streamable_http import StreamableHTTPTransport
    from mayhem_interconnect_adapter_hermes.surface.hermes_tools import HermesToolsSurface

    class TracingAdapter(MCPAdapter):
        def _call(self, tool, op, args, context, **exchange):
            if phase == "before" and op == action:
                os._exit(79)
            result = super()._call(tool, op, args, context, **exchange)
            observation = ({k: result[k] for k in ("session_id", "incarnation")}
                           if op == "sessions.register" else result)
            print(json.dumps({"op": op, "result": observation}), flush=True)
            if phase == "after" and op == action:
                os._exit(79)
            return result

    env = os.environ
    client = TracingAdapter(MCPClient(StreamableHTTPTransport(
        env["MAYHEM_MCP_URL"], Path(env["MAYHEM_BEARER_TOKEN_FILE"]))))
    gateway = create_gateway(Path(env["HERMES_HOME"]), {
        "workspace": env["MAYHEM_WORKSPACE"], "profile": env["MAYHEM_PROFILE"],
    }, env["MAYHEM_INTRODUCTION"], client)
    surface = HermesToolsSurface(partial(gateway.submit, "tools"))
    gateway.begin(native)
    if phase != "resume":
        args = {} if action == "list" else {"recipient_session_id": target, "text": body}
        result = surface.handle({"action": action, "args": args},
                                session_id=native, tool_call_id="never-committed" if phase == "before" else "call-" + action)
        print(json.dumps({"output": json.loads(result)}))
        if phase == "retry" and action == "ask" and "request_id" in json.loads(result):
            binding = gateway._bound(native)
            assert json.loads(result)["request_id"] in gateway.service.request_ids(binding.context(gateway.scope))


def scenario(f, kind, target):
    pi_omp = Path(os.environ.get("MAYHEM_TEST_PI_OMP_ADAPTER", PACKAGES / "mayhem-adapter-pi-omp")).resolve()
    hermes = Path(os.environ.get("MAYHEM_TEST_HERMES_ADAPTER", PACKAGES / "mayhem-adapter-hermes")).resolve()
    cmd = ([sys.executable, "-B", SCRIPT, "hermes-child"] if kind == "hermes" else
           [shutil.which("bun"), pi_omp / "tests/runtime/outbound_child.ts", kind])
    env = {"MAYHEM_MCP_URL": f.core_url + "/mcp", "MAYHEM_WORKSPACE": f.scope["workspace"],
           "MAYHEM_PROFILE": f.scope["profile"], "MAYHEM_INTRODUCTION": "Recovery " + kind,
           "MAYHEM_BEARER_TOKEN_FILE": str(f.bearer_files["omp"]), "PI_CODING_AGENT_DIR": str(f.root / kind),
           "MAYHEM_TEST_HERMES_ADAPTER": str(hermes)}

    def run(phase, action="", body="", native="owner"):
        proc, log = f.spawn("hermes", [*cmd, native, phase, action, target, body], env,
                            ports=[f.args.port], split_stderr=True)
        expected = 79 if phase in ("before", "after") else 0
        assert proc.wait(timeout=12) == expected, (
            kind, phase, log.read_text()[-3000:], log.with_suffix(".stderr").read_text()[-3000:])
        return [json.loads(line) for line in log.read_text().splitlines()]

    def observed(events, op):
        return [e["result"] for e in events if e.get("op") == op]

    with closing(sqlite3.connect(f.database.as_uri() + "?mode=ro", uri=True)) as db:
        def rows():
            return db.execute("""
              SELECT m.message_key,d.delivery_key,m.request_key,m.rpc_deadline_at
              FROM messages m JOIN deliveries d ON d.ref_message_id=m.id
              JOIN sessions s ON s.id=m.ref_sender_session_id WHERE s.session_key=? ORDER BY m.id
            """, (owner,)).fetchall()

        lost = run("after", "send", "fixture message")
        registered, = observed(lost, "sessions.register")
        owner = registered["session_id"]
        sent, = observed(lost, "send")
        msg, = rows()
        assert msg[:2] == (sent["message_id"], sent["delivery_id"])
        if kind == "hermes":
            journal, = (f.hermes_home / "mayhem/outbound").glob("*.sqlite")
            with closing(sqlite3.connect(journal.as_uri() + "?mode=ro", uri=True)) as state:
                assert state.execute("SELECT sender,target,body,pending FROM intent").fetchall() == [
                    (owner, target, "fixture message", 1)]
        else:
            journal, = (f.root / kind / "mayhem/send").glob("*.json")
            intent = json.loads(journal.read_text())
            assert (intent["scope"], intent["session_id"], intent["target_session_id"], intent["payload"]) == (
                f.scope, owner, target, "fixture message")
        assert stat.S_IMODE(journal.stat().st_mode) == 0o600
        other = run("resume", native="other")
        assert [e["op"] for e in other] == ["sessions.register"]
        resumed = run("retry", "send", "fixture message")
        assert observed(resumed, "sessions.register") == [{"session_id": owner, "incarnation": 2}], (kind, resumed)
        retry, = observed(resumed, "send")
        assert (retry["message_id"], retry["delivery_id"]) == msg[:2]
        assert resumed[-1]["output"] == retry and rows() == [msg]
        conflict = run("retry", "send", "changed")
        assert conflict[-1]["output"] == {"error": "idempotency_conflict"} and not observed(conflict, "send")
        lost = run("after", "ask", "fixture question")
        ask, = observed(lost, "ask")
        before = rows()
        assert len(before) == 2 and before[1][2] == ask["request_id"]
        other = run("resume", native="other")
        assert [e["op"] for e in other] == ["sessions.register"]
        resumed = run("retry", "ask", "fixture question")
        lookup, = observed(resumed, "rpc.lookup")
        assert lookup["outcome"] == "found"
        record = lookup["record"]
        assert (record["request_id"], record["deadline_ms"]) == before[1][2:]
        assert resumed[-1]["output"] == record and record["request_id"] == ask["request_id"]
        assert not observed(resumed, "status") and not observed(resumed, "ask") and rows() == before
        # On the next process start even lookup is unnecessary: the receipt is on disk.
        cached = run("retry", "ask", "fixture question")
        assert [e.get("op") for e in cached] == ["sessions.register", None], cached
        assert cached[-1]["output"] == record and rows() == before
        conflict = run("retry", "ask", "changed")
        assert conflict[-1]["output"] == {"error": "idempotency_conflict"} and not observed(conflict, "ask")
        run("before", "ask", "uncommitted question")
        ambiguous = run("resume")
        assert observed(ambiguous, "rpc.lookup") == [{"outcome": "ambiguous"}]
        assert not observed(ambiguous, "ask") and rows() == before

        if kind == "hermes":
            pending = journal
        else:
            pending, = [path for path in (f.root / kind / "mayhem").glob("pending-*")
                        if any(path.glob("ask-*"))]
        saved = pending.with_name(pending.name + ".saved")
        pending.rename(saved)
        try:
            pending.write_bytes(b"unreadable journal")
            peers = run("read", "list")
            assert [event.get("op") for event in peers] == ["sessions.register", "list", None], (kind, peers)
            assert observed(peers, "sessions.register")[0]["session_id"] == owner
            assert any(item["session_id"] == target for item in peers[-1]["output"]["items"])
            assert pending.read_bytes() == b"unreadable journal" and rows() == before
        finally:
            pending.unlink(missing_ok=True)
            saved.rename(pending)
        assert observed(run("resume"), "rpc.lookup") == [{"outcome": "ambiguous"}] and rows() == before
        print(json.dumps({"host": kind, "sender": owner, "message": msg[0], "delivery": msg[1],
                          "request": record["request_id"], "deadline_ms": record["deadline_ms"],
                          "messages": len(before), "deliveries": len(before), "ambiguous_writes": 0}))


def acceptance():
    from six_broker_client import Wire
    from six_broker_grants import RELATION
    fixture = importlib.import_module("verify-host-roundtrip")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    f = fixture.Fixture(SimpleNamespace(port=port, mode="run"), {})
    with f.isolated():
        f.core = fixture.executable(os.environ["MAYHEM_TEST_CORE"], "core")
        f.migration = fixture.executable(os.environ["MAYHEM_TEST_MIGRATION"], "migration")
        actions = []
        for op in ("sessions.register", "send", "ask", "rpc.lookup", "list"):
            grant = {"tool": "mayhem_ops" if "." in op else "mayhem", "action": op}
            if op in RELATION:
                kind, relation = RELATION[op]
                grant["resource"] = {"kind": kind, "relation": relation}
            actions.append(grant)
        path = f.root / "credentials.json"
        fixture.write_private(path, json.dumps({"credentials": [
            {"principal": role, "token": token.read_text().strip(), "grants": [
                {"scope": f.scope, "discover": ["mayhem", "mayhem_ops"], "invoke": actions}]}
            for role, token in f.bearer_files.items()]}))
        f.core_env["MAYHEM_CREDENTIALS_FILE"] = str(path)
        f.start_core()
        with closing(sqlite3.connect(f.database)) as db, db:
            db.execute("INSERT INTO workspace (_created_at,_updated_at,workspace_key) VALUES (1,1,?)",
                       (f.scope["workspace"],))
        wire = Wire(f.core_url, f.bearer_files["hermes"], "recovery-target")
        target = wire.invoke("sessions.register", {"host_kind": "hermes", "introduction": "Target",
                             "capabilities": ["conversation.ask"]}, {"scope": f.scope})["session_id"]
        for kind in ("pi", "omp", "hermes"):
            scenario(f, kind, target)


if __name__ == "__main__":
    if sys.argv[1:2] == ["hermes-child"]:
        hermes_child(*sys.argv[2:])
    else:
        acceptance()
