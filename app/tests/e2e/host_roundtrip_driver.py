"""TASK-44: configure/observe scenario for verify-host-roundtrip.py.

The standalone `native-prepare` mode uses the installed hosts without Adapters
or Core. It is intentionally separate from the two-host Broker acceptance.
"""

from contextlib import closing
import json
import os
from pathlib import Path
import re
import runpy
import sqlite3
import sys
from time import monotonic, sleep, time_ns

from host_roundtrip_observer import Observer, inbox_items, mapping, string
from host_roundtrip_provider import ModelWire


HOSTS = ("hermes", "omp")
ACTIONS = {"list", "list-cwd", "list-machine", "send", "ask", "inbox", "reply", "status"}
STAGES = {"hermes": "delivered", "omp": "context_enqueued"}
GRANTS = (
    ("mayhem", "list", None, None),
    ("mayhem", "send", "session", "scope_recipient"),
    ("mayhem", "ask", "session", "scope_recipient"),
    ("mayhem", "inbox", "session", "own_session"),
    ("mayhem", "reply", "request", "rpc_party"),
    ("mayhem", "status", "request", "rpc_party"),
    ("mayhem_ops", "sessions.register", None, None),
    ("mayhem_ops", "sessions.heartbeat", "session", "own_session"),
    ("mayhem_ops", "sessions.close", "session", "own_session"),
    ("mayhem_ops", "messages.read", "session", "own_session"),
    ("mayhem_ops", "messages.ack", "delivery", "own_delivery"),
    ("mayhem_ops", "rpc.lookup", "session", "rpc_requester"),
)


class ScenarioFailure(RuntimeError):
    pass


def _require(condition, code):
    if not condition:
        raise ScenarioFailure(code)


def configure(fixture):
    """Use only the two disposable principals and the exact fixture scope."""
    path = fixture.root / "core-credentials.json"
    invoke = [
        {"tool": tool, "action": action, **({"resource": {"kind": kind, "relation": relation}} if kind else {})}
        for tool, action, kind, relation in GRANTS
    ]
    credentials = {
        "credentials": [{
            "token": fixture.bearer_files[host].read_text(encoding="ascii").strip(),
            "principal": f"fixture-{host}",
            "grants": [{"scope": fixture.scope, "discover": ["mayhem", "mayhem_ops"], "invoke": invoke}],
        } for host in HOSTS],
    }
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w", encoding="utf-8") as stream:
        json.dump(credentials, stream)
    fixture.core_env["MAYHEM_CREDENTIALS_FILE"] = str(path)


def _seed_workspace(fixture):
    # Core registration requires a workspace row. Bootstrap only this
    # disposable migrated database; sessions and traffic still go through MCP.
    database = fixture.database.resolve()
    _require(database.is_relative_to(fixture.root.resolve()) and database.is_file()
             and fixture.report.get("sqlite_migration") == "observed", "workspace_bootstrap_boundary")
    now = time_ns() // 1_000_000
    with closing(sqlite3.connect(database.as_uri() + "?mode=rw", uri=True)) as db, db:
        versions = [version for version, in db.execute("SELECT version FROM seaql_migrations ORDER BY version")]
        _require(versions and all(isinstance(v, str) and re.fullmatch(r"m[0-9]{8}_[0-9]{6}_[a-z0-9_]+", v)
                                  for v in versions), "invalid_fixture_schema_versions")
        db.execute("INSERT INTO workspace (_created_at, _updated_at, workspace_key, display_name) VALUES (?, ?, ?, ?)",
                   (now, now, fixture.scope["workspace"], "Mayhem roundtrip fixture"))
    fixture.report["schema_versions"] = versions


def _hosts(fixture, wire, *, adapter):
    from host_roundtrip_hermes import HermesHost
    from host_roundtrip_omp import OmpHost

    return {
        "hermes": HermesHost(fixture, wire.base_url("hermes"), wire.port, adapter=adapter),
        "omp": OmpHost(fixture, wire.base_url("omp"), wire.port, adapter=adapter),
    }


def _native_id(host, controller):
    if host == "hermes":
        return controller.session_id
    return mapping(controller.state()).get("sessionId")


def _schema_actions(schema):
    if not isinstance(schema, dict):
        return set()
    property_ = mapping(mapping(schema.get("properties")).get("action"))
    values = property_.get("enum", [])
    result = {value for value in values if isinstance(value, str)} if isinstance(values, list) else set()
    if string(property_.get("const")):
        result.add(property_["const"])
    for keyword in ("anyOf", "oneOf", "allOf"):
        variants = schema.get(keyword, [])
        if isinstance(variants, list):
            for variant in variants:
                result.update(_schema_actions(variant))
    return result


class Scenario:
    def __init__(self, fixture, observer, wire):
        self.fixture = fixture
        self.observer = observer
        self.wire = wire
        self.controllers = _hosts(fixture, wire, adapter=True)
        self.states = {}
        self.bindings = {}
        self.introductions = {}
        self.omp_ancestry = frozenset()
        self.model_cursors = {host: 0 for host in HOSTS}
        self.summary = {"mode": "actual_core_two_host_driver", "phase": "initialize_hosts",
                        "directions": {sender: "unverified" for sender in HOSTS}, "model_tool_calls": []}

    def _turn(self, host, action=None, args=None):
        self.fixture.check_interruption()
        call_id = self.wire.arm(host, action, args)
        self.controllers[host].prompt("Run the next synthetic Mayhem fixture step.")
        if action:
            result = self.wire.result(host, call_id)
            _require(isinstance(result, dict) and not result.get("error"), f"{host}_{action}_result_missing")
            self.summary["model_tool_calls"].append({"host": host, "action": action, "fixture_call": call_id})
            return call_id, result
        return None, None

    def bootstrap(self):
        for host in HOSTS:
            self.summary["phase"] = f"start_{host}"
            self.controllers[host].start()
            self._turn(host)
            native_id = _native_id(host, self.controllers[host])
            _require(string(native_id), f"{host}_native_session_missing")
            registration = self.observer.events(host=host, action="sessions.register")
            requests = self.observer.model_requests(host)
            _require(len(registration) == 1 and requests, f"{host}_registration_or_provider_missing")
            number, names, schema = requests[0]
            _require(registration[0].number < number, f"{host}_first_model_before_registration")
            _require(names.count("mayhem") == 1 and names.count("mayhem_ops") == 1
                     and _schema_actions(schema) == ACTIONS,
                     f"{host}_first_tools_mismatch")
            self.states[host] = native_id
            self.bindings[host] = registration[0]
            self.fixture.evidence.register(host, native_id, registration[0].session_id)
            self._model_evidence(host)
        self.summary["first_model_tool_actions"] = sorted(ACTIONS)
        self.summary["binding_source"] = "authenticated_core_registration_before_provider_request"

    def _model_evidence(self, host):
        requests = self.observer.model_requests(host)
        for _, names, _ in requests[self.model_cursors[host]:]:
            self.fixture.evidence.model_request(host, self.states[host], [{"name": name} for name in names])
        self.model_cursors[host] = len(requests)

    def host_activity(self):
        result = {}
        aliases = {}
        for host in HOSTS:
            binding = self.bindings.get(host)
            if binding is None:
                continue
            evidence = result[host] = {
                "incarnation": binding.incarnation,
                "registration_count": len(self.observer.events(host=host, action="sessions.register")),
            }
            evidence["adapter_call_sequence"] = [
                event.action for event in self.observer.events(host=host)
                if event.action in ("sessions.register", "sessions.heartbeat", "sessions.close",
                                    "messages.read", "messages.ack")
                or (host == "omp" and event.action == "inbox")
            ]
            evidence["provider_tool_lists"] = [
                [name if name in ("mayhem", "mayhem_ops")
                 else aliases.setdefault(name, f"other_tool-{len(aliases) + 1}") for name in names]
                for _, names, _ in self.observer.model_requests(host)
            ]
        return result

    def _ensure_same(self, host):
        registrations = self.observer.events(host=host, action="sessions.register")
        _require(len(registrations) == 1 and registrations[0] == self.bindings[host]
                 and _native_id(host, self.controllers[host]) == self.states[host],
                 f"{host}_binding_changed")

    def _record(self, sender, action, host, call_id, result):
        evidence = self.fixture.evidence
        fields = {name: result.get(name) for name in ("message_id", "delivery_id", "request_id", "status")}
        evidence.event(sender, action, host, self.states[host], tool_call_id=call_id, **fields)

    def _match_core_result(self, host, action, result, after, target=None):
        binding = self.bindings[host]
        events = [event for event in self.observer.events(host=host, action=action) if event.number > after]
        _require(len(events) == 1 and events[0].session_id == binding.session_id
                 and events[0].incarnation == binding.incarnation
                 and all(result.get(key) == value for key, value in events[0].fields.items()
                         if key != "recipient_session_id")
                 and (target is None or events[0].fields.get("recipient_session_id") == target),
                 f"{host}_{action}_core_result_mismatch")

    def _matched_turn(self, host, action, args):
        previous = self.observer.events()
        call_id, result = self._turn(host, action, args)
        self._match_core_result(host, action, result, previous[-1].number if previous else 0,
                                args.get("recipient_session_id"))
        return call_id, result

    def _matching_receipt(self, host, delivery, inbox_call=None):
        native = self.states[host]
        binding = self.bindings[host]
        history = self.fixture.evidence.history.get((host, native, delivery), ())
        for event in self.observer.events(host=host, action="messages.ack"):
            values = event.fields
            if (event.session_id != binding.session_id or event.incarnation != binding.incarnation
                    or values.get("delivery_id") != delivery or values.get("stage") != STAGES[host]):
                continue
            if host == "hermes":
                if (values.get("source") == "hermes:state.db:tool-result:v1"
                        and values.get("native_session_id") == native and values.get("tool_call_id") == inbox_call
                        and (values.get("native_row_id"), {"tool_call_id": inbox_call}) in history):
                    return True
            elif (values.get("source") == "omp_session_branch" and values.get("host_session_id") == native
                  and values.get("session_id") == binding.session_id and values.get("branch_id") in self.omp_ancestry
                  and any(entry == values.get("entry_id") for entry, _ in history)):
                return True
        return False

    def _read_omp(self, direct_delivery, request_id):
        binding = self.bindings["omp"]
        items = {}
        deadline = monotonic() + 12
        next_turn = None
        while monotonic() < deadline:
            self.fixture.check_interruption()
            branch = self.controllers["omp"].branch()
            if branch is not None:
                path, native_id, tip = branch
                _require(native_id == self.states["omp"], "omp_branch_session_mismatch")
                self.omp_ancestry = self.fixture.observe_omp_branch(
                    Path(path), native_id, tip, "mayhem.inbox",
                ) or frozenset()
            for event in self.observer.events(host="omp"):
                if (event.action in ("inbox", "messages.read") and event.session_id == binding.session_id
                        and event.incarnation == binding.incarnation):
                    for item in event.fields["items"]:
                        items.setdefault(item["delivery_id"], item)
            request = [item for item in items.values() if item.get("request_id") == request_id]
            if len(request) == 1 and direct_delivery in items:
                if (self._matching_receipt("omp", direct_delivery)
                        and self._matching_receipt("omp", request[0]["delivery_id"])):
                    return items[direct_delivery], request[0]
                now = monotonic()
                if next_turn is None:
                    next_turn = now + 0.25  # Poll saw both items; give the Adapter time to queue them.
                elif now >= next_turn:
                    # A native turn can flush nextTurn context. No model tool
                    # call is issued; a late poll can still use the next turn.
                    self._turn("omp")
                    next_turn = monotonic() + 2
            sleep(0.1)
        raise ScenarioFailure("omp_automatic_persisted_receipt_missing")

    def _receive(self, sender, receiver, message, ask):
        read_call = None
        delivery = message["delivery_id"]
        if receiver == "hermes":
            # Ask replies do not require an ask response to carry a delivery_id.
            read_call, result = self._turn("hermes", "inbox", {})
            self.fixture.observe_hermes_inbox(self.states["hermes"], read_call)
            items = inbox_items(result)
        else:
            items = self._read_omp(delivery, ask["request_id"])
        direct = [item for item in items if item["delivery_id"] == delivery]
        request = [item for item in items if item.get("request_id") == ask["request_id"]]
        _require(len(direct) == len(request) == 1 and direct[0].get("message_id") == message["message_id"],
                 f"{receiver}_receipt_business_ids_mismatch")
        for stage, item in (("message_received", direct[0]), ("request_received", request[0])):
            delivery_id = item["delivery_id"]
            _require(self._matching_receipt(receiver, delivery_id, read_call),
                     f"{receiver}_persisted_receipt_missing")
            self._record(sender, stage, receiver, read_call, item)
            self.fixture.evidence.receipt(receiver, self.bindings[receiver].session_id,
                                          delivery_id, STAGES[receiver])

    def direction(self, sender, receiver):
        self.summary["phase"] = f"{sender}_to_{receiver}"
        recipient = self.bindings[receiver].session_id
        _, result = self._matched_turn(sender, "list", {})
        peers = [item for item in result.get("items", ()) if mapping(item).get("session_id") == recipient]
        _require(len(peers) == 1 and string(peers[0].get("introduction")),
                 "peer_introduction_not_observed")
        self.introductions[receiver] = peers[0]["introduction"]
        _require(len(set(self.introductions.values())) == len(self.introductions), "peer_introductions_not_distinct")
        tool_id, message = self._matched_turn(sender, "send", {
            "recipient_session_id": recipient, "text": "Fixture notice.",
        })
        _require(string(message.get("message_id")) and string(message.get("delivery_id")), "send_ids_missing")
        self._record(sender, "send", sender, tool_id, message)
        tool_id, ask = self._matched_turn(sender, "ask", {
            "recipient_session_id": recipient, "text": "Fixture question.",
        })
        _require(string(ask.get("request_id")) and ask.get("status") == "accepted", "ask_not_accepted")
        self._record(sender, "ask", sender, tool_id, ask)
        self._receive(sender, receiver, message, ask)
        request = ask["request_id"]
        expected = f"Fixture reply from {receiver}."
        tool_id, reply = self._matched_turn(receiver, "reply", {"request_id": request, "text": expected})
        _require(reply.get("request_id") == request and reply.get("status") == "succeeded", "reply_mismatch")
        self._record(sender, "reply", receiver, tool_id, reply)
        tool_id, status = self._matched_turn(sender, "status", {"request_id": request})
        _require(status.get("request_id") == request and status.get("status") == "succeeded"
                 and status.get("result") == expected, "status_result_mismatch")
        self._record(sender, "status", sender, tool_id, status)
        for host in HOSTS:
            self._ensure_same(host)
            self._model_evidence(host)
        self.summary["directions"][sender] = "correlated"


def observe(fixture):
    observer = Observer(fixture)
    _seed_workspace(fixture)
    with ModelWire(mcp_handler=observer.relay, on_provider_request=observer.record_provider) as wire:
        scenario = Scenario(fixture, observer, wire)
        fixture.report["scenario"] = scenario.summary
        try:
            scenario.bootstrap()
            scenario.direction("hermes", "omp")
            scenario.direction("omp", "hermes")
            scenario.summary["phase"] = "completed"
            scenario.summary["acceptance"] = "correlated"
        except ScenarioFailure as error:
            scenario.summary["diagnostic"] = str(error)
            raise
        finally:
            scenario.summary["host_activity"] = scenario.host_activity()
            fixture.report["evidence"] = fixture.evidence.report("native_observations_for_review")


def _native_prepare(argv):
    """Prepare real host CLI processes with only a synthetic local model."""
    module = runpy.run_path(str(Path(__file__).with_name("verify-host-roundtrip.py")))
    report = {"kind": "native_host_preparation_not_broker_acceptance", "stages": {}}
    fixture = None
    status = 1
    os.umask(0o077)
    try:
        args = module["parse"](["prepare", *argv])
        fixture = module["Fixture"](args, report)
        with fixture.isolated(), ModelWire() as wire:
            fixture.preflight()
            report["core_boundary"] = "not_started"
            for host, controller in _hosts(fixture, wire, adapter=False).items():
                report["phase"] = host
                controller.start()
                wire.arm(host)
                controller.prompt("Run the synthetic local model preparation check.")
                original = _native_id(host, controller)
                _require(original and len(wire.requests(host)) == 1, "native_session_or_model_wire_missing")
                if host == "omp":
                    path, session, tip = controller.branch()
                    _require(path.is_file() and session == original and tip, "omp_first_native_tip_missing")
                wire.arm(host)
                controller.prompt("Continue the synthetic local model preparation check.")
                _require(_native_id(host, controller) == original and len(wire.requests(host)) == 2,
                         "native_session_reuse_not_observed")
                if host == "omp":
                    next_path, session, next_tip = controller.branch()
                    _require(next_path == path and session == original and next_tip and next_tip != tip,
                             "omp_native_tip_did_not_advance")
                else:
                    database = (fixture.hermes_home / "state.db").resolve()
                    _require(database.is_relative_to(fixture.hermes_home) and database.is_file(),
                             "hermes_native_db_missing")
                    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
                        user_rows = db.execute("SELECT count(*) FROM messages WHERE session_id=? AND role='user'",
                                               (original,)).fetchone()
                    _require(user_rows == (2,), "hermes_native_turns_not_persisted")
                report["stages"][host] = {"actual_model_wire": True, "model_requests": 2,
                                          "same_private_native_session": True, "native_persistence": True}
        fixture.check_interruption()
        report["phase"] = "completed"
        status = 0
    except ScenarioFailure as error:
        report["error"] = str(error)
    except Exception:
        report["error"] = "native_host_preparation_failed"
    if fixture is not None and hasattr(fixture, "root"):
        report["temporary_state_removed"] = not fixture.root.exists()
    print(json.dumps(report, indent=2))
    return status


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] != "native-prepare":
        sys.exit("Use verify-host-roundtrip.py run --scenario with this file, or native-prepare for a smoke.")
    sys.exit(_native_prepare(sys.argv[2:]))
