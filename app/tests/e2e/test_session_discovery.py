"""Compare installed Pi, OMP and Hermes discovery with a disposable Core."""

import os
from pathlib import Path
import re
import unittest

from six_broker_client import Wire
from six_hermes import NativeHost as Hermes
from six_lab import Lab
from six_pi_omp import NativeHost as PiOmp


class SessionDiscoveryTests(unittest.TestCase):
    def test_native_lists_and_selected_delivery_targets(self):
        lab = Lab(98)  # The IPC fixture grants list and send to all three native hosts.
        with lab.resources:
            # /tmp is a symlink on macOS; hosts can report different spellings of it.
            lab._broker(temp_parent="/Users/Shared")
            shared = lab.root / "shared work tree"
            shared.mkdir(mode=0o700)
            fixtures = {
                "P1": ("pi", shared, "desk one"),
                "O1": ("omp", shared, "studio"),
                "H1": ("hermes", lab.cwds["B"], "desk one"),
            }
            for alias, (kind, cwd, machine) in fixtures.items():
                options = {
                    "MAYHEM_MCP_URL": lab.url + "/mcp",
                    "MAYHEM_WORKSPACE": lab.workspace,
                    "MAYHEM_PROFILE": lab.profile,
                    "MAYHEM_BEARER_TOKEN_FILE": lab.token_files[alias],
                    "MAYHEM_MACHINE_NAME": machine,
                    f"MAYHEM_{kind.upper()}_AUTO_POLL": "0",
                }
                if path := os.environ.get(f"{kind.upper()}_BIN"):
                    options["HERMES_LAUNCHER" if kind == "hermes" else f"MAYHEM_TEST_{kind.upper()}"] = path
                if kind == "hermes":
                    host = Hermes(kind, alias, cwd, lab.homes[alias], options, session_source="tui")
                else:
                    host = PiOmp(kind, alias, cwd, lab.homes[alias], options)
                lab.resources.callback(host.close)
                lab.hosts[alias] = host.start()
                host.call("list", {})

            rows = {row["principal"].removeprefix("six-"): row for row in lab.db.execute(
                "SELECT principal, session_key, introduction, introduction_updated_at, incarnation, machine_name, cwd FROM sessions"
            )}
            self.assertEqual(set(rows), set(fixtures))
            ids = {key: row["session_key"] for key, row in rows.items()}
            for alias, (_, cwd, machine) in fixtures.items():
                with self.subTest(host=alias):
                    self.assertRegex(lab.hosts[alias].version, r"^\d+\.\d+\.\d+")
                    self.assertIsNone(rows[alias]["introduction"])
                    self.assertIsNone(rows[alias]["introduction_updated_at"])
                    self.assertTrue(Path(rows[alias]["cwd"]).samefile(cwd))
                    self.assertEqual((rows[alias]["cwd"], rows[alias]["machine_name"]), (str(cwd), machine))
                    context = {"scope": lab._scope(alias), "session_id": ids[alias],
                               "incarnation": rows[alias]["incarnation"]}
                    direct = Wire(lab.url, lab.token_files[alias], alias)
                    peers = set(fixtures) - {alias}
                    for action, args, expected in (
                        ("list", {}, peers),
                        ("list-cwd", {}, {p for p in peers if fixtures[p][1] == cwd}),
                        ("list-cwd", {"cwd": str(shared)}, peers & {"P1", "O1"}),
                        ("list-machine", {}, peers),
                        ("list-machine", {"machine_name": "desk one"}, peers & {"P1", "H1"}),
                        ("list", {"cwd": str(shared), "machine_name": "desk one"}, peers & {"P1"}),
                    ):
                        reply = lab.call(alias, action, args)
                        self.assertEqual(reply, direct.invoke(action, args, context))
                        by_id = {item["session_id"]: (item["cwd"], item["machine_name"]) for item in reply["items"]}
                        self.assertEqual(len(reply["items"]), len(expected))
                        self.assertEqual(by_id, {ids[p]: (str(fixtures[p][1]), fixtures[p][2]) for p in expected})

                    target = {"P1": "O1", "O1": "H1", "H1": "P1"}[alias]
                    filter_name = fixtures[target][2]
                    marker = f"session-discovery-{alias}-to-{target}"
                    host = lab.hosts[alias]
                    if alias == "H1":
                        output = host.host.mayhem_command(f"list-cwd {shared}")
                        [line] = [line for line in output.splitlines() if ids[target] in line]
                        self.assertIn(f'machine_name: "{filter_name}"', line)
                        self.assertIn(f'cwd: "{shared}"', line)
                        self.assertIn(ids["O1"], output)
                        [number] = re.findall(r"^(\d+)\. ", line)
                        self.assertIn(ids[target], host.host.mayhem_command(f"select {number}"))
                        before = lab.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
                        self.assertIn("Blank message", host.host.mayhem_command("text "))
                        self.assertEqual(lab.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0], before)
                        accepted = host.host.mayhem_command(f"text {marker}")
                        self.assertIn("Send accepted by broker", accepted)
                        self.assertIn(ids[target], accepted)
                        self.assertIn("not yet confirmed", accepted)
                        [sent] = lab.db.execute(
                            "SELECT m.message_key, d.delivery_key FROM messages m "
                            "JOIN sessions s ON s.id=m.ref_sender_session_id "
                            "JOIN deliveries d ON d.ref_message_id=m.id "
                            "JOIN sessions r ON r.id=d.ref_recipient_session_id "
                            "WHERE s.session_key=? AND r.session_key=? AND m.operation='messages.send'",
                            (ids[alias], ids[target]),
                        ).fetchall()
                        for key in sent:
                            self.assertIn(key, accepted)
                        self.assertEqual(lab.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0], before + 1)
                        self.assertIn("no active selection", host.host.mayhem_command(f"text {marker}"))
                        self.assertEqual(lab.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0], before + 1)
                    else:
                        before = tuple(lab.db.execute(
                            "SELECT (SELECT COUNT(*) FROM messages), (SELECT COUNT(*) FROM deliveries)"
                        ).fetchone())
                        # No dialog handler: listing must be read-only, not a picker.
                        notices = host._prompt(f"/mayhem list-machine {filter_name}", command=True)
                        self.assertTrue(notices)
                        self.assertTrue(all(level == "info" for level, _ in notices))
                        output = "\n".join(text for _, text in notices)
                        expected = {p for p in peers if fixtures[p][2] == filter_name}
                        for peer in peers:
                            matching = [line for line in output.splitlines() if ids[peer] in line]
                            if peer in expected:
                                self.assertEqual(len(matching), 1)
                                self.assertIn("cwd=" + str(fixtures[peer][1]), matching[0])
                                self.assertIn("machine_name=" + fixtures[peer][2], matching[0])
                            else:
                                self.assertEqual(matching, [])
                        self.assertEqual(tuple(lab.db.execute(
                            "SELECT (SELECT COUNT(*) FROM messages), (SELECT COUNT(*) FROM deliveries)"
                        ).fetchone()), before)

                        def dialog(frame):
                            if frame["method"] == "input":
                                return marker
                            [row] = [row for row in frame["options"] if ids[target] in row]
                            self.assertIn("cwd=" + str(fixtures[target][1]), row)
                            self.assertIn("machine_name=" + filter_name, row)
                            return row

                        host._prompt("/mayhem send", command=True, dialog=dialog)
                    receivers = lab.db.execute(
                        "SELECT r.session_key FROM messages m JOIN sessions s ON s.id=m.ref_sender_session_id "
                        "JOIN deliveries d ON d.ref_message_id=m.id JOIN sessions r ON r.id=d.ref_recipient_session_id "
                        "WHERE s.session_key=? AND m.operation='messages.send'",
                        (ids[alias],),
                    ).fetchall()
                    self.assertEqual([row[0] for row in receivers], [ids[target]])
                    body = f"addressed by ID: {alias} to {target}"
                    command = f"send {ids[target]} {body}"
                    if alias == "H1":
                        accepted = host.host.mayhem_command(command)
                    else:
                        # No dialog handler: any recipient picker or body prompt fails the test.
                        notices = host._prompt("/mayhem " + command, command=True)
                        accepted = "\n".join(text for level, text in notices if level == "info")
                    [sent] = lab.db.execute(
                        "SELECT m.message_key, d.delivery_key, s.session_key, r.session_key FROM messages m "
                        "JOIN sessions s ON s.id=m.ref_sender_session_id "
                        "JOIN deliveries d ON d.ref_message_id=m.id JOIN sessions r ON r.id=d.ref_recipient_session_id "
                        "WHERE m.operation='messages.send' AND json_extract(m.payload,'$')=?", (body,),
                    ).fetchall()
                    self.assertEqual(tuple(sent)[2:], (ids[alias], ids[target]))
                    for receipt_id in tuple(sent)[:2]:
                        self.assertIn(receipt_id, accepted)
            print("Installed hosts: " + ", ".join(
                f"{fixtures[alias][0]} {host.version}" for alias, host in lab.hosts.items()
            ))


if __name__ == "__main__":
    unittest.main()
