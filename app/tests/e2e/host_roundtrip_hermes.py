"""Run one native Hermes session on a fixture-owned foreground gateway."""

import asyncio
import json
import os
from pathlib import Path
import socket
import stat
import subprocess
import sys
import time
from urllib.parse import urlsplit
from uuid import uuid4


def _owned_listener(pid, port):
    result = subprocess.run(["/usr/sbin/lsof", "-nP", "-a", "-p", str(pid),
                             "-iTCP:" + str(port), "-sTCP:LISTEN", "-Fn"],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                            text=True, timeout=5, check=False)
    return result.returncode == 0 and f"n127.0.0.1:{port}" in result.stdout.splitlines()


def _private_socket(home, root):
    """Reject redirected, non-private or external control nodes before dialing."""
    home, root = Path(home), Path(root)
    node = home / "gateway.sock"
    if not os.path.lexists(node):
        pointer = home / "gateway.sock.path"
        metadata = pointer.lstat()
        if (not stat.S_ISREG(metadata.st_mode) or metadata.st_uid != os.getuid()
                or stat.S_IMODE(metadata.st_mode) & 0o077 or metadata.st_size > 4096):
            raise RuntimeError("unsafe Hermes control pointer")
        node = Path(pointer.read_text(encoding="utf-8").strip())
    if not node.is_absolute() or not node.resolve().is_relative_to(root):
        raise RuntimeError("Hermes control socket outside fixture")
    metadata = node.lstat()
    if (not stat.S_ISSOCK(metadata.st_mode) or metadata.st_uid != os.getuid()
            or stat.S_IMODE(metadata.st_mode) & 0o077):
        raise RuntimeError("unsafe Hermes control socket")
    return node


def _identity(home, root, pid, port):
    node = _private_socket(home, root)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
        peer.settimeout(1)
        peer.connect(str(node))
        peer.sendall(b'{"protocol":1,"verb":"identify","id":1}\n')
        data = bytearray()
        while b"\n" not in data and len(data) <= 524288:
            chunk = peer.recv(min(65536, 524289 - len(data)))
            if not chunk:
                break
            data.extend(chunk)
    reply = json.loads(data.split(b"\n", 1)[0])
    owner = reply.get("result", {})
    profiles = owner.get("served_profiles", [])
    if (reply.get("ok") is not True or reply.get("protocol") != 1 or reply.get("id") != 1
            or owner.get("runtime_protocol") != 1 or owner.get("state") != "ready"
            or owner.get("pid") != pid or owner.get("api_origin") != f"http://127.0.0.1:{port}"
            or not isinstance(profiles, list)
            or sum(isinstance(p, dict) and Path(p.get("home", "/")).resolve() == Path(home)
                   for p in profiles) != 1):
        raise RuntimeError("Hermes gateway identity mismatch")
    return owner


async def _gateway_dialogue():
    """Keep one canonical gateway viewer open for all fixture turns."""
    from hermes_cli.gateway_client import connect_gateway
    from hermes_cli import gateway_runtime
    from hermes_cli.version_info import get_version_info

    home = Path(os.environ["MAYHEM_TEST_GATEWAY_HOME"])
    root = Path(os.environ["MAYHEM_TEST_GATEWAY_ROOT"])
    pid = int(os.environ["MAYHEM_TEST_GATEWAY_PID"])
    port = int(os.environ["MAYHEM_TEST_GATEWAY_PORT"])
    identity = _identity(home, root, pid, port)
    discovery = gateway_runtime._endpoint(identity, home)
    if discovery.state != "ready" or discovery.endpoint is None or not _owned_listener(pid, port):
        raise RuntimeError("Hermes viewer requires its owned gateway")

    def frame(kind, session_id, sequence=None, **fields):
        print(json.dumps({"fixture_hermes": kind, "session_id": session_id, "sequence": sequence, **fields}), flush=True)

    # An explicit endpoint uses the installed viewer's authenticated transport
    # without any implicit gateway discovery, start, or replacement.
    async with connect_gateway(endpoint=discovery.endpoint) as client:
        selected = {"toolsets": ["mayhem"]} if os.environ["MAYHEM_TEST_HERMES_ADAPTER"] == "1" else {}
        snapshot = await client.rpc(
            "session.create", request_id=uuid4().hex,
            source=os.environ.get("MAYHEM_TEST_HERMES_SOURCE", "cli"), cwd=str(Path.cwd()),
            provider="custom", model="mayhem-fixture", base_url=os.environ["MAYHEM_TEST_HERMES_MODEL"],
            api_key="fixture-only", max_turns=8, ignore_rules=True, **selected,
        )
        session_id = snapshot.get("stored_session_id")
        if not isinstance(session_id, str) or not session_id:
            raise RuntimeError("Hermes native session identifier missing")
        subscription = snapshot.get("subscription_id")
        frame("ready", session_id, version=get_version_info().display_version)
        while raw := await asyncio.to_thread(sys.stdin.readline):
            request = json.loads(raw)
            if request.get("reopen") is True:
                detached = await client.rpc("session.detach", session_id=session_id, subscription_id=subscription)
                if detached.get("detached") is not True:
                    raise RuntimeError("Hermes viewer failed to detach")
                snapshot = await client.rpc("session.resume", session_id=session_id)
                if snapshot.get("stored_session_id") != session_id:
                    raise RuntimeError("Hermes reopened a different session")
                subscription = snapshot.get("subscription_id")
                frame("reopened", session_id, request["sequence"])
                continue
            if "slash" in request:
                result = await client.rpc("slash.exec", session_id=session_id, command=request["slash"])
                frame("slash", session_id, request["sequence"], result=result)
                continue
            receipt = await client.rpc("prompt.submit", session_id=session_id, input_id=uuid4().hex,
                                       text=request["prompt"])
            admission = receipt.get("admission_id")
            if not isinstance(admission, str) or not admission:
                raise RuntimeError("Hermes native prompt was not admitted")
            while True:
                event = await client.events.get()
                if isinstance(event, Exception):
                    raise RuntimeError("Hermes gateway disconnected") from event
                params = event.get("params") or {}
                if params.get("session_id") != session_id:
                    continue
                if params.get("type") == "session.replay_gap":
                    raise RuntimeError("Hermes viewer lost turn evidence")
                payload = params.get("payload") or {}
                own = params.get("admission_id") or payload.get("admission_id")
                if own != admission or params.get("type") != "message.complete":
                    continue
                if payload.get("outcome") != "completed":
                    raise RuntimeError("Hermes native prompt did not complete")
                settled = await client.rpc("prompt.receipt", session_id=session_id, admission_id=admission,
                                           include_result=True)
                result = settled.get("result") or {}
                if result.get("completed") is not True or result.get("session_id", session_id) != session_id:
                    raise RuntimeError("Hermes native result did not preserve the session")
                frame("completed", session_id, request["sequence"])
                break


class HermesHost:
    """One fixture-scoped conversation; ``prompt`` accepts synthetic text only."""

    def __init__(self, fixture, model_url, port, *, adapter=True, adapter_settings=None, plugin_entry=None,
                 session_source="cli"):
        if session_source not in {"cli", "tui"}:
            raise ValueError("unsupported Hermes fixture session source")
        self.fixture = fixture
        self.model_url = model_url
        self.port = port
        self.adapter = adapter
        self.adapter_settings = adapter_settings
        self.plugin_entry = plugin_entry or {}
        self.session_source = session_source
        self.session_id = None
        self.gateway = None
        self.gateway_port = None
        self.viewer = None
        self._offset = 0
        self._pending = b""
        self._sequence = 0

    def start(self):
        if self.gateway is not None:
            raise RuntimeError("Hermes host already started")
        parsed = urlsplit(self.model_url)
        if (type(self.port) is not int or not 0 < self.port < 65536
                or parsed.scheme != "http" or parsed.hostname != "127.0.0.1"
                or parsed.port != self.port or parsed.username is not None or parsed.password is not None
                or parsed.query or parsed.fragment or not parsed.path.startswith("/")):
            raise ValueError("invalid fixture model URL")
        if not _owned_listener(os.getpid(), self.port):
            raise RuntimeError("model listener is not owned by fixture process")
        f = self.fixture
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            self.gateway_port = listener.getsockname()[1]
        config = {
            "webapp": {"enabled": True, "host": "127.0.0.1", "port": self.gateway_port},
            "gateway": {"multiplex_profiles": False, "standalone": True},
            "auxiliary": {"title_generation": {"enabled": False}},
            "model": {"provider": "custom", "default": "mayhem-fixture", "base_url": self.model_url},
            "tools": {"tool_search": {"enabled": "off"}},
            "plugins": {"enabled": []},
        }
        if self.adapter:
            if (f.report.get("broker_readiness") != "observed"
                    or not (f.hermes_home / "plugins" / "mayhem" / "plugin.yaml").is_file()):
                raise RuntimeError("Hermes Adapter launch requires fixture preflight and staging")
            settings = self.adapter_settings or {
                "endpoint": f"http://127.0.0.1:{self.port}/mcp",
                "token_file": str(f.bearer_files["hermes"]), "workspace": f.scope["workspace"],
                "profile": f.scope["profile"], "introduction": "I am the Mayhem fixture Hermes reviewer.",
            }
            core = urlsplit(settings["endpoint"])
            if (core.scheme != "http" or core.hostname != "127.0.0.1" or not core.port
                    or core.path != "/mcp" or core.username or core.password or core.query or core.fragment):
                raise ValueError("invalid fixture broker URL")
            config["plugins"] = {"enabled": ["mayhem"], "entries": {
                "mayhem": {**self.plugin_entry, "settings": settings}}}
            if self.plugin_entry.get("allow_gateway_injection") is True:
                config["plugins"]["isolation"] = "in_process"
            f.report["host_launch_attempted"] = True
        config_path = f.hermes_home / "config.yaml"
        with open(config_path, "x", encoding="utf-8", opener=lambda p, flags: os.open(p, flags, 0o600)) as out:
            json.dump(config, out)
        ports = (self.port, self.gateway_port)
        if self.adapter and core.port != self.port:
            ports += (core.port,)
        self.gateway, self.gateway_log = f.spawn(
            "hermes", [*f.commands["hermes"], "gateway", "run", "--no-supervise", "--force"],
            {"HERMES_GATEWAY_PROFILE_PIN": "1"}, ports=ports)
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            f.check_interruption()
            if self.gateway.poll() is not None:
                raise RuntimeError("foreground Hermes gateway exited before readiness")
            try:
                _identity(f.hermes_home, f.root, self.gateway.pid, self.gateway_port)
                if _owned_listener(self.gateway.pid, self.gateway_port):
                    break
            except (OSError, ValueError, TypeError, RuntimeError, subprocess.SubprocessError):
                pass
            time.sleep(0.1)
        else:
            raise RuntimeError("owned Hermes gateway readiness timed out")

        command = list(f.commands["hermes"])
        marker = "runpy.run_module('hermes_cli.main', run_name='__main__', alter_sys=True)"
        if len(command) != 4 or command[1:3] != ["-IB", "-c"] or marker not in command[3]:
            raise RuntimeError("unsupported installed Hermes bootstrap")
        viewer = ("sys.path.insert(0, " + repr(str(Path(__file__).resolve().parent)) + "); "
                  "import asyncio,host_roundtrip_hermes; asyncio.run(host_roundtrip_hermes._gateway_dialogue())")
        command[3] = command[3].replace(marker, viewer, 1)
        extra = {"MAYHEM_TEST_GATEWAY_HOME": str(f.hermes_home), "MAYHEM_TEST_GATEWAY_ROOT": str(f.root),
                 "MAYHEM_TEST_GATEWAY_PID": str(self.gateway.pid), "MAYHEM_TEST_GATEWAY_PORT": str(self.gateway_port),
                 "MAYHEM_TEST_HERMES_ADAPTER": "1" if self.adapter else "0",
                 "MAYHEM_TEST_HERMES_MODEL": self.model_url,
                 "MAYHEM_TEST_HERMES_SOURCE": self.session_source,
                 "HERMES_GATEWAY_PROFILE_PIN": "1"}
        self.viewer, self.log = f.spawn("hermes", command, extra, (self.gateway_port,), stdin=subprocess.PIPE)
        ready = self._wait("ready", None)
        self.session_id, self.version = ready["session_id"], ready["version"]
        if not isinstance(self.session_id, str) or not self.session_id:
            raise RuntimeError("Hermes viewer did not obtain a native session")
        return self

    def _wait(self, kind, sequence):
        deadline = time.monotonic() + 150
        while time.monotonic() < deadline:
            self.fixture.check_interruption()
            with self.log.open("rb") as stream:
                stream.seek(self._offset)
                chunk = stream.read()
                self._offset = stream.tell()
            lines = (self._pending + chunk).split(b"\n")
            self._pending = lines.pop()
            for line in lines:
                try:
                    response = json.loads(line)
                except (ValueError, UnicodeDecodeError):
                    continue  # native diagnostics share the private log
                if (isinstance(response, dict) and response.get("fixture_hermes") == kind
                        and response.get("sequence") == sequence):
                    return response
            if self.viewer.poll() is not None or self.gateway.poll() is not None:
                raise RuntimeError("Hermes viewer or gateway exited; see private fixture logs")
            time.sleep(0.025)
        raise RuntimeError("Hermes viewer response timed out; see private fixture logs")

    def _query(self, fields, response_kind):
        if self.viewer is None or self.viewer.poll() is not None or self.gateway.poll() is not None:
            raise RuntimeError("Hermes fixture viewer is not running")
        self._sequence += 1
        request = {"sequence": self._sequence, **fields}
        try:
            self.viewer.stdin.write((json.dumps(request) + "\n").encode("utf-8"))
            self.viewer.stdin.flush()
        except OSError:
            raise RuntimeError("Hermes fixture viewer input closed") from None
        response = self._wait(response_kind, self._sequence)
        if response["session_id"] != self.session_id:
            raise RuntimeError("Hermes viewer changed the native session")
        return response

    def prompt(self, synthetic_prompt):
        if not isinstance(synthetic_prompt, str) or not synthetic_prompt.strip() or "\x00" in synthetic_prompt:
            raise ValueError("synthetic prompt must be nonempty text")
        return self._query({"prompt": synthetic_prompt}, "completed")

    def reopen(self):
        return self._query({"reopen": True}, "reopened")

    def mayhem_command(self, args):
        if self.session_source != "tui":
            raise RuntimeError("Mayhem command fixture requires a native TUI session")
        result = self._query({"slash": "mayhem " + args}, "slash")["result"]
        if result.get("type") != "exec" or not isinstance(result.get("output"), str):
            raise RuntimeError("expected native Mayhem command output")
        return result["output"]
