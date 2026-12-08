"""Installed Pi/OMP, each with its own sandbox, provider, native session and adapter binding."""

from contextlib import ExitStack, suppress
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import signal
import subprocess
import time
from urllib.parse import urlsplit
from uuid import uuid4

from host_roundtrip_provider import ModelWire


ADAPTER = Path(__file__).resolve().parents[4] / "mayhem-adapter-pi-omp"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


class NativeHost:
    def __init__(self, kind, alias, cwd, home, env, *, context_window=128000):
        self.kind = kind.lower()
        require(self.kind in ("pi", "omp"), "unknown_native_host")
        self.alias = alias
        self.cwd = Path(cwd).resolve(strict=True)
        self.home = Path(home).resolve()
        self.agent = self.home / "agent"
        self.sessions = self.home / "sessions"
        self.options = env
        self.context_window = context_window
        self.session_id = self.session_file = self.process = None
        self.suspended = False
        self.resources = ExitStack()

    def start(self):
        require(self.process is None, "native_host_already_started")
        try:
            self._start()
            return self
        except BaseException:
            self.close()
            raise

    def _start(self):
        operator = Path(pwd.getpwuid(os.getuid()).pw_dir).resolve()
        bearer = Path(self.options["MAYHEM_BEARER_TOKEN_FILE"]).resolve(strict=True)
        endpoint = urlsplit(self.options["MAYHEM_MCP_URL"])
        require(endpoint.scheme == "http" and endpoint.hostname == "127.0.0.1" and endpoint.port and
                endpoint.netloc == f"127.0.0.1:{endpoint.port}" and endpoint.path == "/mcp"
                and not endpoint.query and not endpoint.fragment, "expected_fixture_core_url")
        require(all(not path.is_relative_to(operator) and path != Path("/")
                    for path in (self.cwd, self.home, bearer)), "fixture_paths_outside_operator_home_required")
        self.home.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.agent.mkdir(mode=0o700)
        self.sessions.mkdir(mode=0o700)
        state = self.home / "state"
        (state / "omp").mkdir(mode=0o700, parents=True)
        self.wire = self.resources.enter_context(ModelWire())
        prefix = f"MAYHEM_{self.kind.upper()}"
        env = {key: str(self.options[key]) for key in (
            "MAYHEM_MCP_URL", "MAYHEM_WORKSPACE", "MAYHEM_PROFILE")}
        if "MAYHEM_INTRODUCTION" in self.options:
            env["MAYHEM_INTRODUCTION"] = self.options["MAYHEM_INTRODUCTION"]
        if "MAYHEM_MACHINE_NAME" in self.options:
            env["MAYHEM_MACHINE_NAME"] = self.options["MAYHEM_MACHINE_NAME"]
        env.update({
            "MAYHEM_BEARER_TOKEN_FILE": str(bearer),
            "HOME": str(self.home), "USERPROFILE": str(self.home), "TMPDIR": str(self.home),
            "PI_CODING_AGENT_DIR": str(self.agent), "XDG_STATE_HOME": str(state),
            "XDG_CACHE_HOME": str(self.home / "cache"), "XDG_DATA_HOME": str(self.home / "data"),
            "XDG_CONFIG_HOME": str(self.home / "config"), "PI_OFFLINE": "1", "OPENSSL_CONF": "/dev/null",
            "PATH": "/opt/homebrew/bin:/usr/bin:/bin",
        })
        for suffix, default in (("AUTO_POLL", "1"), ("POLL_MS", "100"), ("START_TURN", "0")):
            key = f"{prefix}_{suffix}"
            env[key] = self.options.get(key, default)
        for suffix in ("POLL_MODE", "POLL_WAIT_MS", "SINGLE_CORE", "PROXY_IDLE_MS", "POLL_JITTER_PERCENT"):
            key = f"{prefix}_{suffix}"
            if key in self.options:
                env[key] = str(self.options[key])
        exe_key = f"MAYHEM_TEST_{self.kind.upper()}"
        binary = Path(self.options.get(exe_key) or os.getenv(exe_key) or shutil.which(self.kind) or "").resolve(strict=True)
        require(binary.is_file() and os.access(binary, os.X_OK), "native_host_executable_missing")
        config = {"providers": {"scripted": {"api": "openai-completions", "baseUrl": self.wire.base_url(self.kind),
            "apiKey": "loopback-fixture", "models": [{"id": "probe", "name": "Fixture", "reasoning": False,
            "input": ["text"], "contextWindow": self.context_window, "maxTokens": 1024}]}}}
        (self.agent / "models.json").write_text(json.dumps(config))
        args = ["--offline", "--mode", "rpc", "--no-extensions", "-e", ADAPTER / "src/main.ts", "--no-skills",
                "--no-context-files", "--session-dir", self.sessions]
        reads = []
        if self.kind == "pi":
            args += ["--no-prompt-templates", "--no-themes", "--no-mcp", "--no-builtin-tools",
                     "--provider", "scripted", "--model", "probe"]
            if binary.is_relative_to(operator):
                install = binary.parent.parent / "install"
                current = install / "current-version"
                version = current.read_text().strip()
                require(re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version), "invalid_pi_install_version")
                release = (install / "releases" / version / "node_modules").resolve(strict=True)
                require(release.is_relative_to(install), "pi_release_outside_install")
                reads += [f"(literal {json.dumps(str(binary))})", f"(literal {json.dumps(str(current))})",
                          f"(subpath {json.dumps(str(release))})"]
        else:
            args += ["--no-prewalk", "--no-title", "--no-rules", "--no-lsp", "--no-judge", "--no-spotlight",
                     "--model", "scripted/probe"]
        policy = " ".join([
            "(version 1) (allow default) (deny file-write*)",
            f'(allow file-write* (subpath {json.dumps(str(self.home))}) (literal "/dev/null"))',
            f"(deny file-read-data (subpath {json.dumps(str(operator))}))",
            f"(allow file-read-data (subpath {json.dumps(str(ADAPTER / 'src'))})",
            f"(subpath {json.dumps(str(ADAPTER / 'node_modules'))})",
            f"(literal {json.dumps(str(ADAPTER / 'package.json'))})", *reads, ")",
            '(deny mach-lookup (global-name "com.apple.securityd") (global-name "com.apple.secd"))',
            "(deny network-outbound)",
            *(f'(allow network-outbound (remote ip "localhost:{port}"))' for port in (self.wire.port, endpoint.port)),
        ])
        launch = ["/usr/bin/sandbox-exec", "-p", policy, binary]
        info = subprocess.run([*launch, "--version"], cwd=self.cwd, env=env, capture_output=True,
                              text=True, timeout=15, check=True)
        match = re.search(r"\b\d+\.\d+\.\d+\b", info.stdout)
        require(match, "native_version_missing")
        self.version = match[0]
        self.binary = binary
        log = self.home / "rpc.jsonl"
        errors = self.home / "stderr.log"
        with log.open("xb") as stdout, errors.open("xb") as stderr:
            self.process = subprocess.Popen([*launch, *args], cwd=self.cwd, env=env, stdin=subprocess.PIPE,
                                            stdout=stdout, stderr=stderr, start_new_session=True)
        self.stream = self.resources.enter_context(log.open("rb"))
        self.partial = b""
        state = self._rpc("get_state")
        self.session_id = state["sessionId"]
        self.session_file = Path(state["sessionFile"]).resolve()
        require(self.session_file.is_relative_to(self.sessions) and state.get("model", {}).get("provider") == "scripted"
                and state["model"]["id"] == "probe", "unexpected_native_session")
        # Both adapters require a durable current leaf before acknowledging an incoming delivery.
        self.wire.arm(self.kind)
        self._prompt("Start the synthetic fixture session.")
        offered = {tool["function"]["name"] for tool in self.wire.requests(self.kind)[0]["tools"]}
        require({"mayhem", "mayhem_topics"} <= offered, "unexpected_native_mayhem_tools")
        require(self.entries(), "native_seed_not_persisted")

    def _send(self, frame):
        self.process.stdin.write(json.dumps(frame).encode() + b"\n")
        self.process.stdin.flush()

    def _frames(self, stage):
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            chunk = self.stream.readline(4 << 20)
            if not chunk:
                require(self.process.poll() is None, f"{self.alias}_{stage}_native_exit")
                time.sleep(.01)
                continue
            line = self.partial + chunk
            require(len(line) < 4 << 20, "native_frame_too_large")
            if not line.endswith(b"\n"):
                self.partial = line
                continue
            self.partial = b""
            frame = json.loads(line)
            require(frame.get("type") != "extension_error", f"{self.alias}_extension_error")
            yield frame
        raise TimeoutError(f"{self.alias}_{stage}_rpc_timeout")

    def _rpc(self, kind):
        key = uuid4().hex
        self._send({"type": kind, "id": key})
        for frame in self._frames(kind):
            if frame.get("type") == "response" and frame.get("id") == key:
                require(frame.get("success") and frame.get("command") == kind, f"native_{kind}_rejected")
                return frame["data"]

    def _prompt(self, text, *, command=False, dialog=None):
        key = uuid4().hex
        self._send({"type": "prompt", "id": key, "message": text})
        notices = []
        accepted = finished = False
        for frame in self._frames("prompt"):
            kind = frame.get("type")
            if kind == "extension_ui_request":
                method = frame.get("method")
                if method == "notify":
                    notices.append((frame["notifyType"], frame["message"]))
                elif method in ("select", "input"):
                    require(dialog is not None, "unexpected_native_dialog")
                    value = dialog(frame)
                    answer = {"cancelled": True} if value is None else {"value": value}
                    self._send({"type": "extension_ui_response", "id": frame["id"], **answer})
            elif kind == "response" and frame.get("id") == key:
                require(frame.get("success") and frame.get("command") == "prompt", "native_prompt_rejected")
                accepted = True
                if self.kind == "pi":
                    require(frame["data"]["disposition"] == ("handled" if command else "started"),
                            "pi_prompt_disposition")
                    finished |= command
            elif self.kind == "pi" and kind == "agent_settled":
                finished = True
            elif self.kind == "omp" and kind == "prompt_result" and frame.get("id") == key:
                require(accepted and frame["status"] == "completed" and frame["agentInvoked"] is (not command),
                        "omp_prompt_failed")
                if not command and not frame.get("sessionSettled"):
                    for event in self._frames("settlement"):
                        if event.get("type") == "session_settled":
                            break
                finished = True
            if accepted and finished:
                return notices

    def call(self, action, args):
        tool = ("mayhem_topics" if action.startswith("topics.") else
                "mayhem_ops" if "." in action else "mayhem")
        call_id = self.wire.arm(self.kind, action, args, tool=tool)
        self._prompt(f"Perform fixture operation {action}.")
        result = self.wire.result(self.kind, call_id)
        if isinstance(result, dict):
            return result
        if isinstance(result, str):
            match = re.fullmatch(r"(?:Error: )?([a-z][a-z_]+)\.?", result.strip())
            if match:
                return {"code": match[1]}
        raise RuntimeError(f"{self.alias}_{action}_missing_structured_result")

    def entries(self, *, persisted_leaf=False):
        # Backlog fixtures use the linear journal directly to avoid size limits
        # on the host's separate tree RPC. They never fork the native session.
        leaf = None if persisted_leaf else self._rpc("get_entries" if self.kind == "pi" else "get_tree")["leafId"]
        with self.session_file.open("rb") as stream:
            header = json.loads(next(stream))
            if self.kind == "omp" and header["type"] == "title":
                header = json.loads(next(stream))
            require(header["type"] == "session" and header["id"] == self.session_id
                    and Path(header["cwd"]).resolve() == self.cwd, "native_journal_owner_mismatch")
            by_id = {}
            for line in stream:
                entry = json.loads(line)
                require(isinstance(entry["id"], str) and entry["id"] not in by_id, "ambiguous_native_journal")
                by_id[entry["id"]] = entry
        if persisted_leaf:
            leaf = next(reversed(by_id), None)
        branch = []
        while leaf is not None:
            require(leaf in by_id, "dangling_native_leaf")
            row = by_id.pop(leaf)
            branch.append(row)
            leaf = row["parentId"]
        branch.reverse()
        return branch

    def reconnect(self):
        notices = self._prompt("/mayhem reconnect", command=True)
        require(("info", "Mayhem: reconnected.") in notices and not any(kind == "error" for kind, _ in notices),
                "native_reconnect_rejected")

    def cancel_send(self, target, marker=None):
        dialogs = []

        def answer(frame):
            dialogs.append((frame["method"], frame["title"]))
            if len(dialogs) == 1 and frame["method"] == "select":
                [selected] = [label for label in frame["options"] if re.match(rf"^\d+\. {re.escape(target)}(?: · |$)", label)]
                return selected
            require(len(dialogs) == 2 and frame["method"] == "input"
                    and frame["title"] == f"Mayhem: message to {target}", "unexpected_native_composer")
            return None

        notices = self._prompt("/mayhem send", command=True, dialog=answer)
        require(not notices and dialogs == [("select", "Mayhem: choose a recipient"),
                ("input", f"Mayhem: message to {target}")], "native_cancel_not_observed")

    def suspend(self):
        require(self.process is not None and self.process.poll() is None and not self.suspended, "native_not_running")
        os.killpg(self.process.pid, signal.SIGSTOP)
        self.suspended = True

    def resume(self):
        require(self.suspended, "native_not_suspended")
        os.killpg(self.process.pid, signal.SIGCONT)
        self.suspended = False

    def close(self):
        try:
            if self.process is not None:
                if self.suspended:
                    self.resume()
                self.process.stdin.close()
                try:
                    self.process.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    with suppress(ProcessLookupError):
                        os.killpg(self.process.pid, signal.SIGKILL)
                    self.process.wait(timeout=4)
        finally:
            self.process = None
            self.resources.close()
