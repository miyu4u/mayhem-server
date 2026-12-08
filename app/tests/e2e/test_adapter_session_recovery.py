"""Real Core restart and TTL recovery with three continuously open native hosts."""
from contextlib import ExitStack, closing
import http.client
import json
import os
from pathlib import Path
import signal
import subprocess
from time import monotonic, sleep, time_ns
import unittest
from urllib.parse import urlsplit

from six_broker_client import Wire
from six_hermes import NativeHost as HermesHost
from six_lab import Lab, stop_core
from six_pi_omp import NativeHost as PiOmpHost


HOSTS = {"P2": "pi", "O1": "omp", "H2": "hermes"}


@unittest.skipUnless(os.environ.get("MAYHEM_TEST_ADAPTER_RESTART") == "1", "opt-in native restart fixture")
class NativeRecovery(unittest.TestCase):
    def until(self, fn, message, timeout=40):
        deadline = monotonic() + timeout
        while monotonic() < deadline:
            result = fn()
            if result:
                return result
            sleep(0.10)
        self.fail(message)

    def test_open_hosts_resume_after_core_restarts(self):
        with Lab(115) as lab:
            lab._broker()
            port = urlsplit(lab.url).port
            core = Path(os.environ["MAYHEM_BIN_DIR"]) / "mayhem-core"
            env = {"HOME": str(lab.root), "TMPDIR": str(lab.root), "PATH": os.defpath,
                   "MAYHEM_BIND": f"127.0.0.1:{port}",
                   "MAYHEM_CREDENTIALS_FILE": str(lab.root / "credentials.json"),
                   "DATABASE_URL": f"sqlite://{lab.root / 'core.sqlite'}"}

            def restart(previous):
                stop_core(previous)
                with (lab.root / "restarted-core.log").open("ab") as log:
                    proc = subprocess.Popen([core, "--stream-operations"], env=env, cwd=lab.root,
                                            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=log)
                lab.resources.callback(stop_core, proc)

                def ready():
                    self.assertIsNone(proc.poll(), "restarted Core exited")
                    try:
                        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=1)) as conn:
                            conn.request("GET", "/ready")
                            with closing(conn.getresponse()) as response:
                                return response.status == 200
                    except OSError:
                        return False

                self.until(ready, "restarted Core not ready", timeout=8)
                return proc

            def rows(alias):
                return lab.db.execute(
                    "SELECT session_key, incarnation, expires_at, last_heartbeat_at FROM sessions WHERE principal=?",
                    ("six-" + alias,)).fetchall()

            hosts = {}
            for alias, kind in HOSTS.items():
                options = {"MAYHEM_MCP_URL": lab.url + "/mcp", "MAYHEM_WORKSPACE": lab.workspace,
                           "MAYHEM_PROFILE": lab.profile, "MAYHEM_BEARER_TOKEN_FILE": lab.token_files[alias],
                           "MAYHEM_INTRODUCTION": kind, "MAYHEM_" + kind.upper() + "_START_TURN": "1"}
                if kind == "hermes":
                    host = HermesHost(kind, alias, lab.cwds[alias], lab.homes[alias] / "native", options,
                                      session_source="tui", receive=True)
                else:
                    host = PiOmpHost(kind, alias, lab.cwds[alias], lab.homes[alias] / "native", options)
                lab.resources.callback(host.close)
                host.start()
                hosts[alias] = host
            originals = {alias: tuple(rows(alias)[0]) for alias in hosts}
            for alias in hosts:
                self.assertEqual(len(rows(alias)), 1)
                self.assertEqual(originals[alias][1], 1)

            short = restart(lab.core_process)
            for alias in hosts:
                self.assertEqual(tuple(rows(alias)[0])[:2], originals[alias][:2])
            self.until(lambda: all(rows(alias)[0][3] > originals[alias][3] for alias in hosts),
                       "heartbeat did not resume within TTL")
            for alias in hosts:
                self.assertEqual(tuple(rows(alias)[0])[:2], originals[alias][:2])

            scope = {"workspace": lab.workspace, "profile": lab.profile}

            def register(alias, original=None):
                sender = Wire(lab.url, lab.token_files[alias], alias)
                args = {"host_kind": "omp" if alias == "O2" else "pi", "capabilities": []}
                if original:
                    args.update(resume_session_id=original["session_id"], resume_secret=original["resume_secret"])
                registered = sender.invoke("sessions.register", args, {"scope": scope})
                self.assertIn("session_id", registered, registered)
                context = {"scope": scope, "session_id": registered["session_id"], "incarnation": registered["incarnation"]}
                return sender, registered, context

            def send(sender, context, alias, action, marker):
                args = {"recipient_session_id": originals[alias][0], "text": marker}
                return sender.invoke(action, args, {**context, "idempotency_key": marker})

            def receipt(delivery):
                row = lab.db.execute("SELECT stage, receipt_history FROM deliveries WHERE delivery_key=?", (delivery,)).fetchone()
                return json.loads(row[1]) if row and row[0] == "CONTEXT_ENQUEUED" else None

            def verify(alias, delivery, marker, before):
                host, kind = hosts[alias], HOSTS[alias]
                self.until(lambda: any(marker in json.dumps(req) for req in host.wire.requests(kind)[before:]),
                           f"{kind} automatic turn did not see recovered delivery")
                history = self.until(lambda: receipt(delivery), f"{kind} receipt not observed")
                [record] = [item for item in history if item["stage"] == "CONTEXT_ENQUEUED"]
                self.assertEqual(record["incarnation"], 2)
                proof = record["evidence"]
                if kind == "hermes":
                    with host._transcript() as db:
                        found = db.execute("SELECT id FROM messages WHERE session_id=? AND role='user' AND instr(content,?)>0",
                                           (host.session_id, marker)).fetchall()
                    self.assertEqual([str(row[0]) for row in found], [proof["native_row_id"]])
                else:
                    found = [entry["id"] for entry in host.entries() if entry.get("details", {}).get("deliveryId") == delivery]
                    self.assertEqual(found, [proof["entry_id"]])

            asker, asker_before, ask_context = register("O2")
            before_ask = len(hosts["H2"].wire.requests("hermes"))
            hosts["H2"].wire.arm("hermes")
            # Leave a tracked delivery queued while the Ink gateway is paused. Its
            # lease and delivery then cross the real process outage together.
            gateway = hosts["H2"].host.gateway
            os.kill(gateway.pid, signal.SIGSTOP)
            try:
                ask_marker = "adapter-restart-fixture-ask"
                question = send(asker, ask_context, "H2", "ask", ask_marker)
                self.assertIn("request_id", question, question)
                question_delivery = lab.delivery_for(question["request_id"])
                self.assertEqual(lab.db.execute("SELECT stage FROM deliveries WHERE delivery_key=?", (question_delivery,)).fetchone()[0], "QUEUED")
                stop_core(short)
            finally:
                os.kill(gateway.pid, signal.SIGCONT)
            def original_heartbeat(alias):
                wire = Wire(lab.url, lab.token_files[alias], alias)
                logical, generation = originals[alias][:2]
                return wire.invoke("sessions.heartbeat", {}, {"scope": scope, "session_id": logical, "incarnation": generation})

            expiry_rows = {alias: rows(alias)[0][2] for alias in hosts}
            expires_at = max(expiry_rows.values())
            self.until(lambda: time_ns() // 1_000_000 > expires_at, "Core TTL elapsed", timeout=65)
            # Observe the expired binding directly before letting the existing
            # owners poll the restarted Core. No native input is sent.
            with ExitStack() as paused:
                for alias, host in hosts.items():
                    if alias == "H2":
                        os.kill(gateway.pid, signal.SIGSTOP)
                        paused.callback(os.kill, gateway.pid, signal.SIGCONT)
                    else:
                        host.suspend()
                        paused.callback(host.resume)
                restart(short)
                for alias in hosts:
                    self.assertEqual(original_heartbeat(alias), {"code": "inactive_session"})
            self.until(lambda: all(rows(alias)[0][1] == 2 for alias in hosts), "native owner did not resume")
            for alias in hosts:
                self.assertEqual(len(rows(alias)), 1)
                self.assertEqual(rows(alias)[0][0], originals[alias][0])
                self.assertEqual(original_heartbeat(alias), {"code": "stale_incarnation"})
            verify("H2", question_delivery, ask_marker, before_ask)

            sender, _, context = register("P1")
            for alias, host in hosts.items():
                kind = HOSTS[alias]
                marker = "adapter-restart-fixture-" + kind
                before = len(host.wire.requests(kind))
                host.wire.arm(kind)
                sent = send(sender, context, alias, "send", marker)
                self.assertIn("delivery_id", sent, sent)
                verify(alias, sent["delivery_id"], marker, before)
                print(json.dumps({"host": kind, "session_id": originals[alias][0], "incarnation": [1, 2],
                                  "expires_at": expiry_rows[alias], "recovered_expires_at": rows(alias)[0][2], "delivery_id": sent["delivery_id"],
                                  "automatic_turn": True}), flush=True)

            reply = hosts["H2"].call("reply", {"request_id": question["request_id"], "text": "fixture reply after restart"})
            self.assertEqual(reply.get("status"), "succeeded", reply)
            asker, _, ask_context = register("O2", asker_before)
            status = asker.invoke("status", {"request_id": question["request_id"]}, ask_context)
            self.assertEqual(status.get("status"), "succeeded", status)
            print(json.dumps({"request_id": question["request_id"], "delivery_id": question_delivery,
                              "request_state": status["status"], "expired_at": expires_at}), flush=True)
