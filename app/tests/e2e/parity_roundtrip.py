"""Installed Hermes/Pi/OMP cross-host acceptance using a single fixture Broker."""

from contextlib import ExitStack, closing, contextmanager
import hashlib
import importlib
import json
import os
from pathlib import Path
import re
import secrets
import socket
import sqlite3
from types import SimpleNamespace
from host_roundtrip_driver import ACTIONS, _schema_actions

from six_broker_client import Wire, require
from six_broker_grants import RELATION
from six_hermes import NativeHost as Hermes
from six_ipc import Run, pages
from six_lab import Lab
from six_pi_omp import NativeHost as PiOmp
from six_rpc import Conversations


KINDS = {"P1": "pi", "O1": "omp", "H1": "hermes", "H2": "hermes"}


def diagnostic(exc):
    code = str(exc)
    return code if re.fullmatch(r"[A-Za-z0-9_.]{1,100}", code) else type(exc).__name__


class ParityLab:
    call = Lab.call
    receive = Lab.receive
    delivery_for = Lab.delivery_for

    def _scope(self, _alias):
        return self.fixture.scope


def permissions(scope, operations):
    invoke = []
    for action in sorted(operations):
        grant = {"tool": "mayhem_ops" if "." in action else "mayhem", "action": action}
        relation = RELATION.get(action)
        if action == "sessions.update_introduction":
            relation = ("session", "own_session")
        if relation:
            grant["resource"] = dict(zip(("kind", "relation"), relation))
        invoke.append(grant)
    return [{"scope": scope, "discover": ["mayhem", "mayhem_ops"], "invoke": invoke}]


@contextmanager
def native_lab(optional=False, ops_grantees=("P1", "O1", "H1")):
    fixture = importlib.import_module("verify-host-roundtrip")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    f = fixture.Fixture(SimpleNamespace(port=port, mode="run"), {})
    lab = ParityLab()
    lab.fixture, lab.url, lab.token_files = f, f"http://127.0.0.1:{port}", {}
    lab.hosts, lab.ids, lab.unavailable = {}, {}, {}
    bins = Path(os.environ["MAYHEM_BIN_DIR"]).resolve(strict=True)
    f.core, f.migration = [fixture.executable(str(bins / exe), exe)
                           for exe in ("mayhem-core", "mayhem-migrations")]
    with f.isolated(), ExitStack() as cleanup:
        credentials = []
        for alias in (*KINDS, "discovery", "elsewhere"):
            actions = {"sessions.register"}
            if alias in KINDS:
                actions.update(("sessions.close", "sessions.heartbeat", "messages.read", "messages.ack",
                                "list", "send", "ask", "inbox", "reply", "status", "rpc.lookup"))
            if alias == "discovery" or (optional and alias in ops_grantees and alias in {"O1", "H1"}):
                actions.add("sessions.update_introduction")
            if optional and alias in ops_grantees:
                actions.add("messages.status")
            token = secrets.token_urlsafe(32)
            path = f.root / (alias + ".bearer")
            fixture.write_private(path, token + "\n")
            lab.token_files[alias] = path
            scope = {**f.scope, "profile": "elsewhere"} if alias == "elsewhere" else f.scope
            credentials.append({"principal": "six-" + alias, "token": token, "grants": permissions(scope, actions)})
        path = f.root / "credentials.json"
        fixture.write_private(path, json.dumps({"credentials": credentials}))
        f.core_env["MAYHEM_CREDENTIALS_FILE"] = str(path)
        f.start_core()
        with closing(sqlite3.connect(f.database)) as db, db:
            db.execute("INSERT INTO workspace (_created_at,_updated_at,workspace_key) VALUES (1,1,?)",
                       (f.scope["workspace"],))
        lab.db = cleanup.enter_context(closing(sqlite3.connect(f.database.as_uri() + "?mode=ro", uri=True)))
        lab.db.row_factory = sqlite3.Row
        other_cwd = f.root / "other-work"
        other_cwd.mkdir(mode=0o700)
        for alias, kind in KINDS.items():
            env = {"MAYHEM_MCP_URL": lab.url + "/mcp", "MAYHEM_BEARER_TOKEN_FILE": str(lab.token_files[alias]),
                   "MAYHEM_WORKSPACE": f.scope["workspace"], "MAYHEM_PROFILE": f.scope["profile"],
                   "MAYHEM_INTRODUCTION": alias}
            if kind != "hermes":
                prefix = f"MAYHEM_{kind.upper()}"
                env.update({prefix + "_POLL_MS": "250", prefix + "_AUTO_POLL": "1", prefix + "_START_TURN": "0"})
            env.update({k: os.environ[k] for k in ("HERMES_LAUNCHER", "MAYHEM_TEST_PI",
                                                    "MAYHEM_TEST_OMP") if k in os.environ})
            host = (Hermes if kind == "hermes" else PiOmp)(kind, alias, other_cwd if alias == "H2" else f.work,
                                                           f.root / alias, env)
            cleanup.callback(host.close)
            try:
                host.start()
                require("items" in host.call("list", {}), alias + "_native_registration_failed")
                row = lab.db.execute("SELECT session_key, host_kind FROM sessions WHERE principal=? AND profile=?",
                                     ("six-" + alias, f.scope["profile"])).fetchall()
                require(len(row) == 1 and row[0][1].lower() == kind, alias + "_logical_owner_mismatch")
            except Exception as exc:
                if optional:
                    raise
                lab.unavailable[alias] = diagnostic(exc)
                continue
            lab.hosts[alias] = host
            lab.ids[alias] = row[0][0]
        yield lab


def discovery(lab):
    wire = Wire(lab.url, lab.token_files["discovery"], "seed-discovery")
    scope = lab.fixture.scope
    outside = Wire(lab.url, lab.token_files["elsewhere"], "other-profile")
    hidden = outside.invoke("sessions.register", {"host_kind": "operator", "capabilities": [],
                            "introduction": "Outside scope"}, {"scope": {**scope, "profile": "elsewhere"}})
    require(isinstance(hidden.get("session_id"), str), "outside_scope_setup_failed")
    for n in range(51):
        seed = wire.invoke("sessions.register", {"host_kind": "operator", "capabilities": [],
                           "introduction": f"Discovery fixture {n}"}, {"scope": scope})
        require(isinstance(seed.get("session_id"), str), "seed_registration_failed")
    context = {"scope": scope, "session_id": seed["session_id"], "incarnation": seed["incarnation"]}
    for n in range(4):
        update = wire.invoke("sessions.update_introduction", {"introduction": f"Fixture change {n}"}, context)
        require(update.get("session_id") == seed["session_id"], "seed_intro_change_failed")
    result = {}
    for alias in lab.hosts:
        items, count = pages(lab, alias, "list")
        require(all(i["session_id"] != hidden["session_id"] for i in items), alias + "_visible_other_scope")
        matches = [i for i in items if i["session_id"] == seed["session_id"]]
        require(count >= 2 and len(matches) == 1 and matches[0]["introduction"] == "Fixture change 3",
                alias + "_native_paginated_discovery_failed")
        history = matches[0]["introduction_history"]
        require(len(history) == 3 and {x["introduction"] for x in history} ==
                {"Fixture change 1", "Fixture change 2", "Fixture change 3"}
                and all(isinstance(x["changed_at_ms"], int) and x["changed_at_ms"] > 0 for x in history),
                alias + "_native_history_mismatch")
        result[alias] = {"pages": count, "recent_changes": 3, "other_profile_matches": 0}
    return result


def baseline(lab, report):
    report["unavailable"] = lab.unavailable
    report["versions"] = {alias: host.version for alias, host in lab.hosts.items()}
    report["first_model_actions"] = {}
    for alias, host in lab.hosts.items():
        tools = [t["function"] for t in host.wire.requests(KINDS[alias])[0]["tools"]]
        names = [t["name"] for t in tools]
        require(names.count("mayhem") == 1 and names.count("mayhem_ops") == 1
                and names.count("mayhem_topics") == 1,
                alias + "_unexpected_baseline_tools")
        actions = _schema_actions(next(t["parameters"] for t in tools if t["name"] == "mayhem"))
        require(actions == ACTIONS, alias + "_unexpected_baseline_actions")
        report["first_model_actions"][alias] = sorted(actions)
    messages, rpc = Run(152), Conversations(lab, "native-parity")
    report["directions"] = []
    for hermes in ("H1", "H2"):
        for peer in ("P1", "O1"):
            for sender, target in ((hermes, peer), (peer, hermes)):
                pair = {"sender": sender, "target": target, "cwd": "same" if hermes == "H1" else "different"}
                report["directions"].append(pair)
                missing = [host for host in (sender, target) if host not in lab.hosts]
                if missing:
                    pair.update(status="blocked", missing=missing)
                    continue
                label = f"{sender}-{target}"
                try:
                    pair["send"], _ = messages.hop(lab, sender, target, label)
                except Exception as exc:
                    pair["send"] = {"failure": diagnostic(exc)}
                row = rpc.begin(sender, target)
                try:
                    rpc.roundtrip(row, rpc.marker + "/" + label, rpc.marker + "/answer-" + label)
                except Exception as exc:
                    row["failure"] = diagnostic(exc)
                pair["ask"] = rpc.evidence()["rows"][-1]
                pair["status"] = "fail" if "failure" in pair["send"] or "failure" in row else "pass"
    report["discovery"] = discovery(lab)
    require(all(pair["status"] == "pass" for pair in report["directions"]), "native_matrix_incomplete")


def main():
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path, help="new sanitized report file")
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions must be enabled")
    report = {"status": "incomplete", "mode": "manual Hermes inbox; Pi/OMP automatic inbox without follow-up turn"}
    with args.output.open("x", encoding="utf8") as out:
        try:
            with native_lab() as lab:
                with open(lab.fixture.core, "rb") as binary:
                    report["core_sha256"] = hashlib.file_digest(binary, "sha256").hexdigest()
                baseline(lab, report)
            report["status"] = "pass"
        except Exception as error:
            report["failure"] = diagnostic(error)
            raise
        finally:
            json.dump(report, out, ensure_ascii=False, indent=2)
            out.write("\n")


if __name__ == "__main__":
    main()
