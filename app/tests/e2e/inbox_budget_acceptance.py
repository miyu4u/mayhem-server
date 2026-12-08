"""Verify the inbox byte budget over SQLite STDIO, PostgreSQL HTTP or installed hosts."""

import argparse
from contextlib import ExitStack, closing, contextmanager
from functools import partial
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import time
import subprocess
import tempfile
from unittest.mock import patch

import six_pi_omp
import six_hermes

from polling_acceptance import Core
from six_lab import Lab, private_file
from six_stdio import open_stdio

ADAPTER_BYTES = 1 << 20
MESSAGE_COUNT = 12


def bodies(size=96 * 1024):
    for index in range(MESSAGE_COUNT):
        yield f"{index:02}" + "x" * (size - 2)


def transport(binaries, mode):
    with ExitStack() as stack:
        core = Core(stack, binaries, postgres=mode == "postgres")
        sender, recipient = core.register(0), core.register(1)
        accepted = [core.call(0, "send", {"recipient_session_id": recipient["session_id"], "text": body},
                              sender, key=f"budget-{index}") for index, body in enumerate(bodies())]
        if mode == "stdio":
            bearer_file = core.root / "stdio-bearer"
            private_file(bearer_file, core.tokens[1] + chr(10))
            stdio = stack.enter_context(open_stdio(binaries / "mayhem-adapter-stdio", core.root,
                                                  f"http://127.0.0.1:{core.port}/mcp", bearer_file))

        def read(args):
            if mode == "stdio":
                page = stdio.tool("mayhem", "inbox", {**args, "wait_ms": 20}, recipient)
                return page, stdio.last_frame_bytes
            with closing(core.begin(1, "inbox", {**args, "wait_ms": 20}, recipient)) as conn:
                response = conn.getresponse()
                assert response.status == 200
                body = response.read()
                result = json.loads(body)["result"]
                assert not result.get("isError")
                return result["structuredContent"], len(body)

        pages, seen, args = [], [], {}
        while True:
            page, size = read(args)
            assert 0 < size <= ADAPTER_BYTES and page["items"]
            pages.append(size)
            for item in page["items"]:
                expected = accepted[len(seen)]
                assert all(item[key] == expected[key] for key in ("message_id", "delivery_id"))
                delivery_id = item["delivery_id"]
                seen.append(delivery_id)
                receipt = {"delivery_id": delivery_id, "stage": "delivered"}
                ack = (stdio.tool("mayhem_ops", "messages.ack", receipt, recipient) if mode == "stdio"
                       else core.call(1, "messages.ack", receipt, recipient))
                assert ack["delivery_id"] == delivery_id
            if not page["has_more"]:
                assert page["next_cursor"] is None
                break
            cursor = page["next_cursor"]
            assert cursor.endswith(seen[-1]) and cursor != args.get("cursor")
            args = {"cursor": cursor}
        assert len(seen) == MESSAGE_COUNT and len(set(seen)) == MESSAGE_COUNT and len(pages) > 1
        assert not read({})[0]["items"]
        print(json.dumps({"transport": mode, "page_bytes": pages, "acked": len(seen)}), flush=True)


@contextmanager
def paused_receivers(lab):
    # Pause only disposable Pi and OMP processes. Hermes CLI reads on the
    # explicit inbox tool turn, so the Hermes backlog accumulates by itself.
    with ExitStack() as resume:
        for alias in ("P1", "O1"):
            host = lab.hosts[alias]
            host.suspend()
            resume.callback(host.resume)
        yield


def hermes_auto(stack, binaries, source):
    # Exercise the shipping adapter and actual HTTP transport. The injection
    # callback records the native notification without invoking a model.
    sys.path.insert(0, str(source / "src"))
    stack.callback(sys.path.remove, str(source / "src"))
    from mayhem_interconnect_adapter_hermes.binding import Binding
    from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter
    from mayhem_interconnect_adapter_hermes.connector.mcp.client import MCPClient
    from mayhem_interconnect_adapter_hermes.connector.mcp.transports.streamable_http import StreamableHTTPTransport
    from mayhem_interconnect_adapter_hermes.gateway.delivery import Delivery
    from mayhem_interconnect_adapter_hermes.main import create_gateway, create_receiver

    core = Core(stack, binaries)
    sender = core.register(0)
    capabilities = ("messages.receipt.context_enqueued",)
    recipient = core.register(1, host_kind="hermes", capabilities=capabilities)
    accepted = [core.call(0, "send", {"recipient_session_id": recipient["session_id"], "text": body},
                          sender, key=f"hermes-auto-{index}") for index, body in enumerate(bodies())]
    bearer_file = core.root / "hermes-bearer"
    private_file(bearer_file, core.tokens[1] + chr(10))
    client = MCPAdapter(MCPClient(StreamableHTTPTransport(f"http://127.0.0.1:{core.port}/mcp", bearer_file)))
    initial = client.read_inbox(recipient)
    assert 0 < len(initial["items"]) < MESSAGE_COUNT and initial["has_more"]
    home = core.root / "hermes-auto"
    home.mkdir(mode=0o700)
    native_id = "fixture-hermes-session"
    transcript = home / "state.db"
    with closing(sqlite3.connect(transcript)) as db, db:
        db.execute("CREATE TABLE messages(id INTEGER PRIMARY KEY,session_id,role,content,api_content,"
                   "display_kind,display_metadata,tool_name,tool_call_id)")

    def inject(text, *, session_key):
        assert session_key == native_id
        with closing(sqlite3.connect(transcript)) as db, db:
            db.execute("INSERT INTO messages(session_id,role,content,display_kind) VALUES (?,?,?,?)",
                       (native_id, "user", text, "internal_notification"))

    gateway = create_gateway(home, core.scope, "inbox budget fixture", client)
    stack.callback(gateway.unload)
    delivery = Delivery(gateway.service, gateway.host_state, gateway.registry, start_turn=True)
    receiver = create_receiver(delivery, wait_ms=20)
    stack.callback(receiver.close)
    binding = Binding(recipient["session_id"], recipient["incarnation"], core.scope, capabilities)
    route = gateway.registry.open("ink", native_id, native_id,
                                  binding=(binding.session_id, binding.incarnation),
                                  deliver=lambda text, _delivery, key: inject(text, session_key=key))
    receiver.start(native_id, native_id, binding, route=route)
    deadline = time.monotonic() + 25
    with closing(sqlite3.connect(core.path)) as db:
        while time.monotonic() < deadline:
            rows = db.execute("SELECT delivery_key, stage, receipt_history FROM deliveries ORDER BY id").fetchall()
            if len(rows) == MESSAGE_COUNT and all(row[1] == "CONTEXT_ENQUEUED" for row in rows):
                break
            time.sleep(0.15)
        else:
            with closing(sqlite3.connect(transcript)) as native_db:
                count, = native_db.execute("SELECT count(*) FROM messages").fetchone()
            with closing(sqlite3.connect(gateway.host_state.path)) as journal:
                intents = journal.execute("SELECT kind, witness IS NOT NULL, done, count(*) FROM intent GROUP BY 1,2,3").fetchall()
            stages = sorted({row[1] for row in rows})
            raise AssertionError(f"Hermes receive fixture: {stages=}, {count=}, {intents=}")
    receiver.close()
    with closing(sqlite3.connect(transcript)) as db:
        entries = db.execute("SELECT id, content FROM messages ORDER BY id").fetchall()
    assert len(entries) == MESSAGE_COUNT
    for (row_id, content), (delivery, _, history), expected, body in zip(entries, rows, accepted, bodies(), strict=True):
        assert delivery == expected["delivery_id"] and delivery in content and content.endswith(body)
        receipts = [item for item in json.loads(history) if item["stage"] == "CONTEXT_ENQUEUED"]
        assert len(receipts) == 1 and str(receipts[0]["evidence"]["native_row_id"]) == str(row_id)
    print(json.dumps({"adapter": "hermes", "received": MESSAGE_COUNT, "mode": "poll-injection-fixture"}), flush=True)


def native(binaries):
    os.environ["MAYHEM_BIN_DIR"] = str(binaries)
    roles = {"P1": "pi", "O1": "omp", "H1": "hermes"}
    with ExitStack() as stack:
        # Read only committed adapter sources, whether stored as gitlinks or flattened trees.
        repository = Path(__file__).resolve().parents[5]
        adapters = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="budget-adapters-")))
        for name, module in (("pi-omp", six_pi_omp), ("hermes", six_hermes)):
            relative = f"packages/mayhem-adapter-{name}"
            revision = subprocess.check_output(["git", "rev-parse", f"HEAD:{relative}"],
                                               cwd=repository, text=True).strip()
            entry = subprocess.check_output(["git", "ls-tree", "HEAD", "--", relative],
                                            cwd=repository, text=True).strip()
            kind = entry.split()[1]
            archive = adapters / f"{name}.tar"
            destination = adapters / name
            if kind == "commit":
                subprocess.run(["git", "archive", "--output", str(archive), revision],
                               cwd=repository / relative, check=True)
                shutil.unpack_archive(archive, destination, filter="data")
                source = destination
            elif kind == "tree":
                subprocess.run(["git", "archive", "--output", str(archive), "HEAD", "--", relative],
                               cwd=repository, check=True)
                shutil.unpack_archive(archive, destination, filter="data")
                source = destination / relative
            else:
                raise RuntimeError(f"unexpected adapter object type: {kind}")
            stack.enter_context(patch.object(module, "ADAPTER",
                                             source / "src/mayhem_interconnect_adapter_hermes"
                                             if name == "hermes" else source))
            if name == "hermes":
                hermes_source = source
            print(json.dumps({"adapter": name, "object": revision, "object_type": kind}), flush=True)
        hermes_auto(stack, binaries, hermes_source)
        # OMP may defer context insertion until a prompt. Keep the synthetic
        # provider's context capacity independent of the MCP transport ceiling.
        lab = stack.enter_context(Lab(102, context_window=2_000_000))
        sender = lab.direct("D")
        accepted = {}
        with paused_receivers(lab):
            for alias in roles:
                size = 4 * 1024 if alias == "H1" else 96 * 1024
                accepted[alias] = [sender.call("send", {"recipient_session_id": lab.ids[alias], "text": body},
                                               f"budget-{alias}-{index}") for index, body in enumerate(bodies(size))]
                for item in accepted[alias]:
                    stage, = lab.db.execute("SELECT stage FROM deliveries WHERE delivery_key=?", (item["delivery_id"],)).fetchone()
                    assert stage == "QUEUED"
        for alias, kind in roles.items():
            host = lab.hosts[alias]
            if alias != "H1":
                stack.enter_context(patch.object(host, "entries", partial(host.entries, persisted_leaf=True)))
            entries = set()
            size = 4 * 1024 if alias == "H1" else 96 * 1024
            for item, body in zip(accepted[alias], bodies(size), strict=True):
                observed = lab.receive(alias, item["delivery_id"])
                assert observed["message_id"] == item["message_id"] and observed["payload"] == body
                entries.add((observed["entry_id"], observed["delivery_id"]))
            assert len(entries) == MESSAGE_COUNT
            print(json.dumps({"host": kind, "version": lab.hosts[alias].version, "received": len(entries), "message_bytes": size,
                              "mode": "manual" if alias == "H1" else "poll"}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("stdio", "postgres", "native"))
    parser.add_argument("--bin-dir", type=Path, required=True)
    options = parser.parse_args()
    if not __debug__:
        parser.error("run without -O or PYTHONOPTIMIZE")
    binaries = options.bin_dir.resolve(strict=True)
    if options.mode == "native":
        native(binaries)
    else:
        transport(binaries, options.mode)
