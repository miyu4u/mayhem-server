"""Control an isolated installed OMP RPC session against the fixture model wire.

The RPC stream and native session contain synthetic test content and stay in the
private fixture directory. Branch identity comes from the native RPC tree, not
from the last line of an append-only session file.
"""

import json
import os
from pathlib import Path
import subprocess
import time
from urllib.parse import urlsplit


class OmpHost:
    def __init__(self, fixture, model_url, port, *, adapter=True):
        self.fixture = fixture
        self.model_url = model_url
        self.port = port
        self.adapter = adapter
        self.process = None
        self.log = None
        self.session_id = None
        self._offset = 0
        self._pending = b""
        self._frames = []
        self._sequence = 0

    def start(self):
        if self.process is not None:
            raise RuntimeError("OMP host already started")
        parsed = urlsplit(self.model_url)
        if (type(self.port) is not int or not 0 < self.port < 65536
                or parsed.scheme != "http" or parsed.hostname != "127.0.0.1"
                or parsed.port != self.port or parsed.username is not None
                or parsed.password is not None or parsed.query or parsed.fragment
                or parsed.path != "/omp/v1"):
            raise ValueError("invalid fixture model URL")
        # Match the fixture's ownership test even on the no-adapter path.
        check = subprocess.run(["/usr/sbin/lsof", "-nP", "-a", "-p", str(os.getpid()),
                                "-iTCP", "-sTCP:LISTEN", "-Fn"],
                               capture_output=True, text=True, timeout=5, check=False)
        if check.returncode != 0 or f"n127.0.0.1:{self.port}" not in check.stdout.splitlines():
            raise RuntimeError("model listener is not owned by fixture process")
        f = self.fixture
        if any(f.omp_sessions.iterdir()):
            raise RuntimeError("OMP fixture session directory is not empty")
        config = {"providers": {"mayhem-fixture": {
            "baseUrl": self.model_url, "api": "openai-completions", "auth": "none",
            "models": [{"id": "scripted", "name": "Scripted fixture", "reasoning": False,
                        "input": ["text"], "contextWindow": 128000, "maxTokens": 4096,
                        "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0}}]}}}
        with open(f.omp_agent / "models.yml", "x", encoding="utf-8",
                  opener=lambda p, flags: os.open(p, flags, 0o600)) as output:
            json.dump(config, output)
        args = ["--mode", "rpc", "--no-ui", "--model", "mayhem-fixture/scripted",
                "--no-judge", "--no-spotlight"]
        if self.adapter:
            f.host_env["omp"].setdefault("MAYHEM_OMP_AUTO_POLL", "1")
            f.host_env["omp"].setdefault("MAYHEM_OMP_START_TURN", "0")
            self.process, self.log = f.launch_host("omp", args, provider_port=self.port,
                                                   observer_port=self.port, stdin=subprocess.PIPE)
        else:
            command = [*f.commands["omp"], "--offline", "--no-extensions", "--no-skills",
                       "--no-rules", "--no-context-files", "--session-dir", str(f.omp_sessions), *args]
            self.process, self.log = f.spawn("omp", command, ports=(self.port,), stdin=subprocess.PIPE)
        self._wait(lambda frame: frame.get("type") == "ready", 90)
        state = self.state()
        self.session_id = state.get("sessionId")
        model = state.get("model") or {}
        if (not isinstance(self.session_id, str) or not self.session_id
                or model.get("provider") != "mayhem-fixture" or model.get("id") != "scripted"):
            raise RuntimeError("OMP did not select the fixture model and a fresh session")
        return self

    def _read_frames(self):
        with self.log.open("rb") as stream:
            stream.seek(self._offset)
            chunk = stream.read()
            self._offset = stream.tell()
        lines = (self._pending + chunk).split(b"\n")
        self._pending = lines.pop()
        for line in lines:
            try:
                frame = json.loads(line)
            except (ValueError, UnicodeDecodeError):
                continue  # stderr diagnostics share the private file with RPC stdout
            if isinstance(frame, dict) and frame.get("type") in {
                    "ready", "response", "prompt_result", "session_settled"}:
                self._frames.append(frame)

    def _wait(self, predicate, timeout=90):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self.fixture.check_interruption()
            self._read_frames()
            for index, frame in enumerate(self._frames):
                if predicate(frame):
                    return self._frames.pop(index)
            if self.process.poll() is not None:
                raise RuntimeError("OMP exited; see private fixture log")
            time.sleep(0.025)
        raise RuntimeError("OMP RPC timed out; see private fixture log")

    def _send(self, kind, **fields):
        if self.process is None or self.process.poll() is not None or self.process.stdin is None:
            raise RuntimeError("OMP host is not running")
        self._sequence += 1
        request_id = f"fixture-{self._sequence}"
        command = {"id": request_id, "type": kind, **fields}
        try:
            self.process.stdin.write((json.dumps(command) + "\n").encode("utf-8"))
            self.process.stdin.flush()
        except (BrokenPipeError, OSError):
            raise RuntimeError("OMP RPC input closed; see private fixture log") from None
        return request_id

    def _response(self, request_id, kind, timeout=90):
        frame = self._wait(lambda item: item.get("type") == "response"
                           and item.get("id") == request_id, timeout)
        if frame.get("command") != kind or frame.get("success") is not True:
            raise RuntimeError("OMP RPC command failed; see private fixture log")
        return frame.get("data") or {}

    def state(self):
        state = self._response(self._send("get_state"), "get_state")
        if self.session_id is not None and state.get("sessionId") != self.session_id:
            raise RuntimeError("OMP native session changed unexpectedly")
        model = state.get("model") or {}
        if model.get("provider") != "mayhem-fixture" or model.get("id") != "scripted":
            raise RuntimeError("OMP fixture model changed unexpectedly")
        return state

    def prompt(self, synthetic_prompt):
        if not isinstance(synthetic_prompt, str) or not synthetic_prompt.strip() or "\x00" in synthetic_prompt:
            raise ValueError("synthetic prompt must be nonempty text")
        self._read_frames()
        self._frames = [frame for frame in self._frames if frame.get("type") != "session_settled"]
        request_id = self._send("prompt", message=synthetic_prompt)
        response = self._response(request_id, "prompt", 150)
        if response.get("agentInvoked") is False:
            raise RuntimeError("OMP prompt did not invoke the agent")
        result = self._wait(lambda item: item.get("type") == "prompt_result"
                            and item.get("id") == request_id, 150)
        if result.get("status") != "completed" or result.get("agentInvoked") is not True:
            raise RuntimeError("OMP prompt failed; see private fixture log")
        if not result.get("sessionSettled"):
            self._wait(lambda item: item.get("type") == "session_settled", 150)
        self.state()
        return result

    def branch(self):
        state = self.state()
        tree = self._response(self._send("get_tree"), "get_tree")
        path = state.get("sessionFile")
        tip = tree.get("leafId")
        if not isinstance(path, str) or not path:
            raise RuntimeError("OMP session path unavailable")
        path = Path(path).resolve()
        if not path.is_relative_to(self.fixture.omp_sessions.resolve()):
            raise RuntimeError("OMP session outside fixture")
        if tip is not None and (not isinstance(tip, str) or not tip):
            raise RuntimeError("OMP branch tip invalid")
        return path, self.session_id, tip
