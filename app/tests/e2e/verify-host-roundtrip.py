#!/usr/bin/env python3
"""TASK-30 host fixture. Run from the Mayhem source checkout with Python 3.10+.

`preflight` checks the installed hosts and candidate artifacts without a turn.
`prepare` exercises the temporary profiles, migration and Core without Adapters.
`sample` emits synthetic evidence. Only `run` can collect host observations.

For TASK-44, `run --scenario FILE` calls the trusted test file's `configure(fixture)`
before starting Core and `observe(fixture)` after readiness. Both are Python
functions in the runner process. Use the fixture launchers for child processes
and a scripted model endpoint listening in the runner on numeric loopback.
`configure` writes Core credentials and host configuration inside `fixture.root`,
including enablement for the staged Hermes plugin. Child output and native
sessions are private and are removed on exit.
"""

import argparse
import ast
from contextlib import closing, contextmanager, nullcontext, redirect_stderr, redirect_stdout, suppress
import http.client
import json
import os
from pathlib import Path
import re
import runpy
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time


CHECKOUT = Path(__file__).resolve().parents[5]
SANDBOX = Path("/usr/bin/sandbox-exec")
DEFAULT_PORT = 3000
HOSTS = ("hermes", "omp")
INTRODUCTIONS = {
    "hermes": "I am the Mayhem fixture Hermes reviewer.",
    "omp": "I am the Mayhem fixture OMP builder.",
}
ACTION_ACTOR = {
    "send": 0, "message_received": 1, "ask": 0, "request_received": 1,
    "reply": 1, "status": 0,
}
ACTION_IDS = {
    "send": ("message_id", "delivery_id", "tool_call_id"),
    "message_received": ("message_id", "delivery_id"),
    "ask": ("request_id", "tool_call_id"),
    "request_received": ("request_id", "delivery_id"),
    "reply": ("request_id", "tool_call_id"),
    "status": ("request_id", "tool_call_id"),
}
STAGES = {"hermes": "delivered", "omp": "context_enqueued"}
PUBLIC_ERRORS = {
    "adapter_preflight_failed", "binding_id_missing", "broker_readiness_endpoint_missing",
    "broker_readiness_not_observed", "core_credentials_file_missing",
    "core_credentials_file_outside_fixture", "core_exited_before_readiness",
    "core_loopback_port_conflict", "database_not_fresh", "environment_boundary_override",
    "hermes_inbox_tool_call_missing", "hermes_installed_source_dotenv_conflict",
    "hermes_installed_source_missing", "hermes_runtime_provenance_mismatch",
    "hermes_session_outside_fixture", "host_launch_before_preflight",
    "host_profile_argument_override", "invalid_arguments_see_help", "invalid_core_port",
    "isolated_sqlite_migration_not_observed", "macos_sandbox_required", "mayhem_scope_override",
    "multiple_host_bindings", "omp_session_outside_fixture", "owned_core_health_not_observed",
    "unowned_mcp_observer",
    "provider_tools_missing", "source_revision_mismatch",
    "unexpected_action_host", "action_id_missing", "unowned_model_endpoint",
    *(f"{label}_executable_missing" for label in ("git", "hermes", "hermes_python", "omp", "core", "migration")),
    *(f"{role}_launch_failed" for role in ("hermes", "omp", "core")),
    *(f"{stage}_{suffix}" for stage in ("hermes_launcher", "hermes_version", "omp_version", "migration")
      for suffix in ("timed_out", "exited_nonzero", "unrecognized")),
}


class FixtureError(Exception):
    """Only fixed diagnostic codes cross the output boundary."""


class Interrupted(FixtureError):
    def __init__(self, signum):
        super().__init__("interrupted")
        self.signum = signum


def require(condition, code):
    if not condition:
        raise FixtureError(code)


def observe_source(checkout, revision=None):
    git = executable("git", "git")
    def run(*args):
        return subprocess.run(
            [git, "--no-optional-locks", "-C", checkout, *args],
            env={"PATH": os.defpath}, capture_output=True, text=True, timeout=5, check=True,
        ).stdout

    head = run("rev-parse", "--verify", "HEAD").strip()
    require(revision is None or revision == head, "source_revision_mismatch")
    status = run("status", "--porcelain", "--untracked-files=all", "--ignore-submodules=none")
    return {"directory": str(checkout), "revision": head,
            "worktree_state": "modified" if status else "clean"}


def object_value(value):
    return value if isinstance(value, dict) else {}


def write_private(path, data):
    with open(path, "x", encoding="utf-8", opener=private_opener) as stream:
        stream.write(data)


def private_opener(path, flags):
    return os.open(path, flags, 0o600)


def executable(value, label):
    path = shutil.which(value)
    require(path, f"{label}_executable_missing")
    # Do not dereference the Hermes venv executable: its launch path sets sys.prefix.
    return Path(path).absolute()


def owns_listener(pid, port):
    check = subprocess.run(
        ["/usr/sbin/lsof", "-nP", "-a", "-p", str(pid), f"-iTCP:{port}",
         "-sTCP:LISTEN", "-Fn"], capture_output=True, text=True, timeout=2,
    )
    return check.returncode == 0 and f"n127.0.0.1:{port}" in check.stdout.splitlines()


def _live_owned_group(proc):
    if proc.returncode is not None:
        return False  # wait()/poll() released the PID; it no longer identifies this group.
    if os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is None:
        return True
    # Keep the exited session leader unreaped while checking its descendants:
    # its PID (and thus this PGID) cannot be reassigned until our final wait().
    result = subprocess.run(["/bin/ps", "-g", str(proc.pid), "-o", "pgid=,stat="],
                            capture_output=True, text=True, timeout=2, env={"PATH": os.defpath})
    if result.returncode == 1 and not result.stdout.strip() and not result.stderr.strip():
        return False
    result.check_returncode()
    return any(group == str(proc.pid) and not status.startswith("Z")
               for group, status in (line.split() for line in result.stdout.splitlines()))


def _signal_owned_group(proc, sig):
    if _live_owned_group(proc):
        try:
            os.killpg(proc.pid, sig)
        except ProcessLookupError:
            pass
        except PermissionError:
            # Darwin can report EPERM when the last member dies during the call.
            if _live_owned_group(proc):
                raise


def hermes_bootstrap_source(code):
    """Read the exact installation path from the native machine launch command."""
    for node in ast.walk(ast.parse(code)):
        if (isinstance(node, ast.Call) and ast.unparse(node.func) == "sys.path.insert"
                and len(node.args) == 2 and isinstance(node.args[1], ast.Constant)
                and isinstance(node.args[1].value, str)):
            return Path(node.args[1].value).resolve()
    return None


class Fixture:
    """One disposable workspace. This context owns all child process groups."""

    def __init__(self, args, report):
        self.args = args
        self.report = report
        self.groups = []
        self.evidence = Evidence()
        self.interrupted = None
        self.read_policy = ""

    @contextmanager
    def isolated(self):
        require(sys.platform == "darwin" and SANDBOX.is_file(), "macos_sandbox_required")
        handlers = {sig: signal.signal(sig, self.on_signal) for sig in (signal.SIGINT, signal.SIGTERM)}
        try:
            with tempfile.TemporaryDirectory(prefix="mayhem-host-", dir="/tmp") as scratch:
                self.prepare_paths(Path(scratch).resolve())
                self.check_interruption()
                try:
                    yield
                finally:
                    self.reap()
        finally:
            for sig, previous in handlers.items():
                signal.signal(sig, previous)

    def prepare_paths(self, root):
        self.root = root
        self.work = root / "work"
        self.hermes_home = root / "profiles" / "hermes"
        self.omp_agent = root / "omp-agent"
        self.omp_sessions = root / "omp-sessions"
        self.database = root / "core.sqlite"
        self.scope = {"workspace": root.name, "profile": "roundtrip"}
        self.bearer_files = {host: root / f"{host}.bearer" for host in HOSTS}
        self.core_url = f"http://127.0.0.1:{self.args.port}"
        self.profiles = {role: root / f"{role}-home" for role in ("core", *HOSTS)}
        self.core_env = {}
        self.host_env = {host: {} for host in HOSTS}
        self.report.update(workspace=self.scope, temporary_root=str(root), database=str(self.database),
                           profiles={"hermes": str(self.hermes_home), "omp": str(self.omp_agent)})
        for path in (self.work, self.hermes_home, self.omp_agent, self.omp_sessions,
                     root / "bundled-plugins", *self.profiles.values()):
            path.mkdir(mode=0o700, parents=True)
        for path in self.bearer_files.values():
            write_private(path, secrets.token_urlsafe(32) + "\n")

    def on_signal(self, signum, _frame):
        self.interrupted = signum

    def check_interruption(self):
        if self.interrupted:
            raise Interrupted(self.interrupted)

    def environment(self, role, extra):
        home = self.profiles[role]
        env = {
            "PATH": os.defpath, "HOME": str(home), "USERPROFILE": str(home),
            "XDG_CONFIG_HOME": str(home / "config"), "XDG_CACHE_HOME": str(home / "cache"),
            "XDG_DATA_HOME": str(home / "data"), "XDG_STATE_HOME": str(home / "state"),
            "TMPDIR": str(home), "PYTHONDONTWRITEBYTECODE": "1",
        }
        if role == "hermes":
            env.update(HERMES_HOME=str(self.hermes_home), HERMES_DISABLE_LAZY_INSTALLS="1",
                       HERMES_BUNDLED_PLUGINS=str(self.root / "bundled-plugins"))
        if role == "omp":
            env["PI_CODING_AGENT_DIR"] = str(self.omp_agent)
        if role == "core":
            env["DATABASE_URL"] = f"sqlite://{self.database}?mode=rwc"
            env["MAYHEM_BIND"] = f"127.0.0.1:{self.args.port}"
        require(not env.keys() & extra.keys(), "environment_boundary_override")
        return env | extra

    def spawn(self, role, command, extra=None, ports=(), stdin=subprocess.DEVNULL, *, split_stderr=False):
        self.check_interruption()
        # A child cannot write a checkout or profile outside this fixture, even
        # when a host ignores an environment override. Do not inherit auth/proxies.
        policy = (
            "(version 1) (allow default) (deny file-write*) "
            f'(allow file-write* (subpath {json.dumps(str(self.root))}) (literal "/dev/null")) '
            '(deny network-outbound (remote ip "*:*")) '
            + " ".join(f'(allow network-outbound (remote ip "localhost:{port}"))' for port in ports)
            + self.read_policy
        )
        log = self.root / f"child-{len(self.groups) + 1}.log"
        try:
            diagnostics = (open(log.with_suffix(".stderr"), "xb", opener=private_opener)
                           if split_stderr else nullcontext(subprocess.STDOUT))
            with diagnostics as stderr, open(log, "xb", opener=private_opener) as output:
                proc = subprocess.Popen(
                    [SANDBOX, "-p", policy, *command], cwd=self.work,
                    env=self.environment(role, extra or {}), stdin=stdin, stdout=output,
                    stderr=stderr, start_new_session=True,
                )
        except OSError:
            raise FixtureError(f"{role}_launch_failed") from None
        self.groups.append(proc)
        self.check_interruption()
        return proc, log

    def finish(self, proc, role, timeout=10):
        deadline = time.monotonic() + timeout
        while proc.poll() is None:
            self.check_interruption()
            require(time.monotonic() < deadline, f"{role}_timed_out")
            time.sleep(0.025)
        self.check_interruption()
        require(proc.returncode == 0, f"{role}_exited_nonzero")

    def reap(self):
        roots = [proc for proc in reversed(self.groups) if proc.returncode is None]
        first_error = None
        for sig in (signal.SIGTERM, signal.SIGKILL):
            for proc in roots:
                try:
                    _signal_owned_group(proc, sig)
                except (OSError, subprocess.SubprocessError) as error:
                    first_error = first_error or error
            if sig == signal.SIGTERM and roots:
                time.sleep(0.5)
        for proc in reversed(self.groups):
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired as error:
                first_error = first_error or error
            finally:
                if proc.stdin:
                    proc.stdin.close()
        if first_error:
            raise first_error
        self.report["owned_process_roots_reaped"] = len(self.groups)

    def preflight(self):
        args = self.args
        self.report["source"] = observe_source(CHECKOUT, args.revision)
        hermes = executable(args.hermes, "hermes")
        omp = executable(args.omp, "omp")
        self.core = executable(args.core, "core").resolve()
        self.migration = executable(args.migration, "migration").resolve()
        source = args.hermes_source.resolve()
        python = executable(str(args.hermes_python), "hermes_python")
        adapter_hermes = args.hermes_adapter.resolve()
        adapter_omp = args.omp_adapter.resolve()
        self.adapters = {"hermes": adapter_hermes, "omp": adapter_omp}
        self.report.update(core=str(self.core), migration=str(self.migration), core_url=self.core_url,
                           core_boundary=("broker_ready_required" if args.mode == "run" else "health_only"))
        require((source / "hermes_cli" / "main.py").is_file(), "hermes_installed_source_missing")
        require(not os.path.lexists(source / ".env"), "hermes_installed_source_dotenv_conflict")
        proc, log = self.spawn("hermes", [hermes, "--print-runtime-command"])
        self.finish(proc, "hermes_launcher")
        try:
            runtime = json.loads(log.read_text(encoding="utf-8"))
            require(isinstance(runtime, list) and len(runtime) == 4 and
                    all(isinstance(arg, str) for arg in runtime) and runtime[1:3] == ["-I", "-c"]
                    and hermes_bootstrap_source(runtime[3]) == source
                    and python.resolve() == Path(runtime[0]).resolve()
                    and (python.parent.parent / "pyvenv.cfg").is_file(),
                    "hermes_runtime_provenance_mismatch")
        except (ValueError, SyntaxError):
            raise FixtureError("hermes_runtime_provenance_mismatch") from None
        self.commands = {
            "hermes": [python, "-IB", "-c", runtime[3]],
            "omp": [omp.resolve()],
        }
        versions = {
            "hermes": (r"^Hermes Agent v[0-9A-Za-z.+-]+(?: \([0-9.]+\))?"
                       r"(?: · (?:stable|beta|dev))?(?: · local [0-9a-f]{7,64})?"),
            "omp": r"^omp(?:/| v)[0-9A-Za-z.+-]+$",
        }
        self.report["hosts"] = {}
        for host, launcher in (("hermes", hermes), ("omp", omp)):
            proc, log = self.spawn(host, [*self.commands[host], "--version"])
            self.finish(proc, f"{host}_version")
            version = re.search(versions[host], log.read_text(encoding="utf-8"), re.MULTILINE)
            require(version, f"{host}_version_unrecognized")
            self.report["hosts"][host] = {
                "launcher": str(launcher), "real_launcher": str(launcher.resolve()),
                "runtime": str(self.commands[host][0]), "version": version[0],
                "adapter": str(self.adapters[host]),
            }
        self.report["hosts"]["hermes"]["runtime_source"] = str(source)
        errors = []
        for host, path, files in (
            ("hermes", adapter_hermes, (adapter_hermes / "__init__.py", adapter_hermes / "plugin.yaml")),
            ("omp", adapter_omp, (adapter_omp,)),
        ):
            if not path.is_relative_to(CHECKOUT):
                errors.append(f"{host}_adapter_outside_revision")
            elif not all(file.is_file() and file.resolve().is_relative_to(CHECKOUT)
                         and file.read_bytes().strip() for file in files):
                errors.append(f"{host}_adapter_entrypoint_missing")
        self.report["adapter_blockers"] = errors
        self.check_port()

    def check_port(self):
        with socket.socket() as listener:
            try:
                listener.bind(("127.0.0.1", self.args.port))
            except OSError:
                raise FixtureError("core_loopback_port_conflict") from None

    def start_core(self):
        require(not os.path.lexists(self.database), "database_not_fresh")
        if self.args.mode == "run":
            credential_path = self.core_env.get("MAYHEM_CREDENTIALS_FILE")
            require(credential_path, "core_credentials_file_missing")
            credentials = Path(credential_path).resolve()
            require(credentials.is_relative_to(self.root) and credentials.is_file()
                    and not credentials.stat().st_mode & 0o077, "core_credentials_file_outside_fixture")
            self.core_env["MAYHEM_CREDENTIALS_FILE"] = str(credentials)
        migration, _ = self.spawn("core", [self.migration, "up"], self.core_env)
        self.finish(migration, "migration")
        # Opening in read-only mode prevents a missing DB from appearing valid.
        try:
            with closing(sqlite3.connect(self.database.as_uri() + "?mode=ro", uri=True)) as db:
                require(db.execute("SELECT 1 FROM seaql_migrations LIMIT 1").fetchone(),
                        "isolated_sqlite_migration_not_observed")
        except sqlite3.Error:
            raise FixtureError("isolated_sqlite_migration_not_observed") from None
        self.report["sqlite_migration"] = "observed"
        self.check_port()
        core, _ = self.spawn("core", [self.core], self.core_env)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            self.check_interruption()
            require(core.poll() is None, "core_exited_before_readiness")
            if owns_listener(core.pid, self.args.port):
                connection = http.client.HTTPConnection("127.0.0.1", self.args.port, timeout=0.5)
                try:
                    connection.request("GET", "/health")
                    response = connection.getresponse()
                    if response.status == 200 and json.loads(response.read(4096)) == {"status": "ok"}:
                        require(core.poll() is None, "core_exited_before_readiness")
                        self.report["core_health"] = "observed"
                        if self.args.mode == "run":
                            connection.request("GET", "/ready")
                            ready = connection.getresponse()
                            require(ready.status in (200, 503), "broker_readiness_endpoint_missing")
                            if ready.status == 503:
                                time.sleep(0.05)
                                continue
                            self.report["broker_readiness"] = "observed"
                        return
                except (OSError, ValueError, http.client.HTTPException):
                    pass
                finally:
                    connection.close()
            time.sleep(0.05)
        raise FixtureError("broker_readiness_not_observed" if "core_health" in self.report
                           else "owned_core_health_not_observed")

    def install_hermes_adapter(self):
        # The installed Hermes loader discovers this directory in HERMES_HOME.
        # Copying admits no write path back into the source checkout.
        shutil.copytree(self.adapters["hermes"], self.hermes_home / "plugins" / "mayhem",
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))

    def launch_host(self, host, args, *, provider_port, observer_port=None, stdin=subprocess.DEVNULL):
        """Keep version/control arguments in argv; supply prompts over stdio."""
        require(self.report.get("broker_readiness") == "observed" and not self.report["adapter_blockers"],
                "host_launch_before_preflight")
        require(type(provider_port) is int and 0 < provider_port < 65536
                and owns_listener(os.getpid(), provider_port), "unowned_model_endpoint")
        if observer_port is not None:
            require(type(observer_port) is int and 0 < observer_port < 65536
                    and (observer_port == provider_port or owns_listener(os.getpid(), observer_port)),
                    "unowned_mcp_observer")
        disallowed = {
            "hermes": {"-p", "--profile", "-c", "--continue"},
            "omp": {"--profile", "--cwd", "--config", "--add-dir", "--session-dir", "--no-session",
                    "-c", "--continue", "-r", "--resume", "--restore", "--from-claude", "--from-codex",
                    "--plugin-dir", "-e", "--extension", "--hook"},
        }[host]
        require(not disallowed.intersection(str(arg).partition("=")[0] for arg in args),
                "host_profile_argument_override")
        env = {
            "MAYHEM_MCP_URL": (self.core_url if observer_port is None
                               else f"http://127.0.0.1:{observer_port}") + "/mcp",
            "MAYHEM_BEARER_TOKEN_FILE": str(self.bearer_files[host]),
            "MAYHEM_WORKSPACE": self.scope["workspace"], "MAYHEM_PROFILE": self.scope["profile"],
            "MAYHEM_INTRODUCTION": INTRODUCTIONS[host],
        }
        require(not env.keys() & self.host_env[host].keys(), "mayhem_scope_override")
        command = [*self.commands[host]]
        if host == "omp":
            command += ["--offline", "--no-extensions", "--no-skills", "--no-rules",
                        "--no-context-files", "--session-dir", self.omp_sessions,
                        "--extension", self.adapters[host]]
        self.report["host_launch_attempted"] = True
        ports = (provider_port, self.args.port) if observer_port is None else (provider_port, observer_port)
        return self.spawn(host, [*command, *args], env | self.host_env[host], ports, stdin=stdin)

    def observe_hermes_inbox(self, host_session_id, tool_call_id):
        """Record deliveries in the exact persisted explicit inbox result."""
        db_path = self.hermes_home / "state.db"
        if not db_path.exists():
            return
        require(db_path.resolve().is_relative_to(self.hermes_home), "hermes_session_outside_fixture")
        try:
            with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
                rows = db.execute(
                    "SELECT id, content FROM messages WHERE session_id=? AND role='tool' "
                    "AND tool_name='mayhem' AND tool_call_id=? LIMIT 2",
                    (host_session_id, tool_call_id),
                ).fetchall()
        except sqlite3.Error:
            return
        if len(rows) != 1:
            return
        row_id, content = rows[0]
        with suppress(ValueError, TypeError):
            value = object_value(json.loads(content))
            items = object_value(value.get("structuredContent", value)).get("items")
            if isinstance(items, list):
                for item in items:
                    delivery_id = object_value(item).get("delivery_id")
                    if isinstance(delivery_id, str) and delivery_id:
                        self.evidence.persisted("hermes", host_session_id, delivery_id, str(row_id),
                                                tool_call_id=tool_call_id)

    def observe_omp_branch(self, path, session_id, tip_id, custom_type):
        """Use the current native branch tip; replace earlier observations of that branch."""
        path = path.resolve()
        require(path.is_relative_to(self.omp_sessions), "omp_session_outside_fixture")
        self.evidence.clear_branch(session_id)
        if not path.is_file():
            return
        entries = {}
        try:
            with path.open("rb") as stream:
                first = stream.readline()
                header = object_value(json.loads(first))
                if header.get("type") == "title":
                    # OMP 19.4 reserves one 256-byte mutable title slot before
                    # the immutable session header. It cannot establish identity.
                    if (len(first) != 256 or not first.endswith(b"\n")
                            or type(header.get("v")) is not int
                            or any(not isinstance(header.get(field), str)
                                   for field in ("title", "updatedAt", "pad"))):
                        return
                    header = object_value(json.loads(stream.readline()))
                if header.get("type") != "session" or header.get("id") != session_id:
                    return
                for line in stream:
                    record = object_value(json.loads(line))
                    entry_id = record.get("id")
                    if not isinstance(entry_id, str):
                        continue
                    if entry_id in entries or "parentId" not in record:
                        return
                    parent_id = record["parentId"]
                    if parent_id is not None and not isinstance(parent_id, str):
                        return
                    delivery_id = None
                    if record.get("type") == "custom_message" and record.get("customType") == custom_type:
                        delivery_id = object_value(record.get("details")).get("deliveryId")
                    entries[entry_id] = (parent_id, delivery_id)
        except (OSError, ValueError):
            return
        branch, seen = [], set()
        current = tip_id
        while current is not None:
            if current in seen or current not in entries:
                return
            seen.add(current)
            parent_id, delivery_id = entries[current]
            if isinstance(delivery_id, str) and delivery_id:
                branch.append((delivery_id, current))
            current = parent_id
        for delivery_id, entry_id in branch:
            self.evidence.persisted("omp", session_id, delivery_id, entry_id, branch_id=tip_id)
        return frozenset(seen)


class Evidence:
    """Reduce observations to correlation metadata; host data never becomes output prose."""

    def __init__(self):
        self.bindings = {}
        self.models = {host: [] for host in HOSTS}
        self.events = {host: [] for host in HOSTS}
        self.history = {}
        self.receipts = set()

    def register(self, host, host_session_id, session_id):
        require(host not in self.bindings, "multiple_host_bindings")
        require(all(isinstance(value, str) and value for value in (host_session_id, session_id)),
                "binding_id_missing")
        require(all(other[1] != session_id for other in self.bindings.values()), "multiple_host_bindings")
        self.bindings[host] = (host_session_id, session_id)

    def model_request(self, host, host_session_id, tools):
        require(isinstance(tools, list), "provider_tools_missing")
        names = []
        for tool in tools:
            schema = object_value(tool)
            name = object_value(schema.get("function", schema)).get("name")
            if isinstance(name, str):
                names.append(name)
        self.models[host].append((host_session_id, names, host in self.bindings))

    def event(self, direction, action, host, host_session_id, **fields):
        """Feed selected native tool results or exact inbox/poll response items."""
        sender, receiver = direction, next(host for host in HOSTS if host != direction)
        require(host == (sender, receiver)[ACTION_ACTOR[action]], "unexpected_action_host")
        require(isinstance(host_session_id, str) and host_session_id, "binding_id_missing")
        ids = {key: fields.get(key) for key in ACTION_IDS[action]}
        require(all(isinstance(value, str) and value for value in ids.values()), "action_id_missing")
        if action in ("message_received", "request_received") and host == "hermes":
            require(isinstance(fields.get("tool_call_id"), str) and fields["tool_call_id"],
                    "hermes_inbox_tool_call_missing")
            ids["tool_call_id"] = fields["tool_call_id"]
        state = fields.get("status")
        state = state if state in ("accepted", "succeeded") else None
        self.events[sender].append((action, host, host_session_id, ids, state))

    def persisted(self, host, host_session_id, delivery_id, entry_id, **locator):
        self.history.setdefault((host, host_session_id, delivery_id), []).append((entry_id, locator))

    def clear_branch(self, host_session_id):
        for key in tuple(self.history):
            if key[:2] == ("omp", host_session_id):
                del self.history[key]

    def receipt(self, host, session_id, delivery_id, stage):
        if stage == STAGES[host]:
            self.receipts.add((host, session_id, delivery_id))

    def report(self, kind):
        aliases = {}

        def alias(category, value):
            replacements = aliases.setdefault(category, {})
            if value not in replacements:
                replacements[value] = f"{category}-{len(replacements) + 1}"
            return replacements[value]

        def tool(name):
            return name if name in ("mayhem", "mayhem_ops") else alias("other_tool", name)

        def persistence(host, host_session_id, ids):
            entries = self.history.get((host, host_session_id, ids["delivery_id"]), ())
            if host == "hermes":
                entries = [(entry, locator) for entry, locator in entries
                           if locator.get("tool_call_id") == ids["tool_call_id"]]
            return [
                {"source": "hermes_sqlite_messages" if host == "hermes" else "omp_session_branch",
                 "entry_id": alias(f"{host}_entry", entry),
                 **{key: alias(key, locator[key]) for key in ("tool_call_id", "branch_id")
                    if key in locator}}
                for entry, locator in entries
            ]

        hosts = {}
        for host in HOSTS:
            binding = self.bindings.get(host)
            requests = self.models[host]
            first = requests[0] if requests else None
            matched = binding and first and first[0] == binding[0] and first[2]
            hosts[host] = {
                "host_session_id": alias("host_session_id", (host, binding[0])) if binding else None,
                "session_id": alias("session_id", binding[1]) if binding else None,
                "first_provider_request": (
                    {"source": "provider_request", "tools": list(map(tool, first[1]))} if matched else None
                ),
                "mayhem_ops_loaded": (
                    any("mayhem_ops" in names for native, names, _ in requests if native == binding[0])
                    if matched else None
                ),
            }
        directions = {}
        for sender, receiver in (HOSTS, HOSTS[::-1]):
            sequence, by_action, received = [], {}, {}
            for action, host, native, ids, state in self.events[sender]:
                binding = self.bindings.get(host)
                record = {
                    "phase": action, "host": host, "host_session_id": alias("host_session_id", (host, native)),
                    **{key: alias(key, value) for key, value in ids.items()},
                }
                if state is not None:
                    record["status"] = state
                if binding and native == binding[0]:
                    record["session_id"] = alias("session_id", binding[1])
                    by_action.setdefault(action, []).append((ids, state))
                if action in ("message_received", "request_received"):
                    record["source"] = "hermes_explicit_inbox" if host == "hermes" else "omp_adapter_poll"
                    record["host_persistence"] = persistence(host, native, ids)
                    ack = binding and (host, binding[1], ids["delivery_id"]) in self.receipts
                    record["broker_receipt"] = STAGES[host] if ack else None
                    received[action] = bool(record["host_persistence"] and ack and native == binding[0])
                else:
                    record["source"] = "host_tool_result"
                sequence.append(record)
            linked = False
            if all(len(by_action.get(action, ())) == 1 for action in ACTION_IDS):
                s, m, a, r, y, t = (by_action[action][0] for action in ACTION_IDS)
                linked = (
                    all(s[0][key] == m[0][key] for key in ("message_id", "delivery_id"))
                    and len({step[0]["request_id"] for step in (a, r, y, t)}) == 1
                    and a[1] == "accepted" and y[1] == t[1] == "succeeded"
                    and [item["phase"] for item in sequence
                         if item["phase"] in ("ask", "request_received", "reply", "status")]
                    == ["ask", "request_received", "reply", "status"]
                )
            directions[f"{sender}_to_{receiver}"] = {
                "observations": sequence,
                "assessment": ("correlated" if linked and received.get("message_received") and received.get("request_received")
                               else "unconfirmed"),
            }
        return {"kind": kind, "hosts": hosts, "directions": directions}


def sample():
    evidence = Evidence()
    for host in HOSTS:
        evidence.register(host, f"{host}-native", f"{host}-session")
        evidence.model_request(host, f"{host}-native", [{"name": "mayhem"}])
    for sender, recipient in (HOSTS, HOSTS[::-1]):
        message = {"message_id": sender + "-message", "delivery_id": sender + "-message-delivery"}
        request = {"request_id": sender + "-request", "delivery_id": sender + "-request-delivery"}
        evidence.event(sender, "send", sender, sender + "-native", tool_call_id=sender + "-send", **message)
        evidence.event(sender, "ask", sender, sender + "-native", tool_call_id=sender + "-ask",
                       status="accepted", **request)
        for action, ids in (("message_received", message), ("request_received", request)):
            evidence.event(sender, action, recipient, recipient + "-native", tool_call_id=action, **ids)
            evidence.receipt(recipient, recipient + "-session", ids["delivery_id"], STAGES[recipient])
            if recipient == "hermes" or action == "message_received":
                locator = {"tool_call_id": action} if recipient == "hermes" else {"branch_id": "tip"}
                evidence.persisted(recipient, recipient + "-native", ids["delivery_id"], action, **locator)
        evidence.event(sender, "reply", recipient, recipient + "-native", tool_call_id=sender + "-reply",
                       status="succeeded", **request)
        evidence.event(sender, "status", sender, sender + "-native", tool_call_id=sender + "-status",
                       status="succeeded", **request)
    return evidence.report("synthetic_example_not_host_acceptance")


class ArgumentParser(argparse.ArgumentParser):
    def error(self, _message):
        raise FixtureError("invalid_arguments_see_help")


def parse(argv):
    parser = ArgumentParser(description=__doc__.split("\n\n", 1)[0], allow_abbrev=False)
    modes = parser.add_subparsers(dest="mode", required=True)
    modes.add_parser("sample", help="emit synthetic confirmed and unconfirmed evidence")
    for mode, description in (
        ("preflight", "check installed hosts and artifacts; never start host conversations"),
        ("prepare", "run migration and Core health in temporary profiles; never load Adapters"),
        ("run", "run a trusted TASK-44 scenario with the installed hosts"),
    ):
        sub = modes.add_parser(mode, help=description, description=description, allow_abbrev=False)
        sub.add_argument("--revision", help="expected full Git HEAD (default: discover current HEAD)")
        sub.add_argument("--hermes", default="hermes", help="installed launcher for provenance")
        sub.add_argument("--hermes-source", type=Path, required=True, help="installed Hermes source root")
        sub.add_argument("--hermes-python", type=Path, required=True,
                         help="invocation path of that installation's committed dependency interpreter")
        sub.add_argument("--omp", default="omp", help="installed OMP executable")
        sub.add_argument("--core", required=True, help="Core executable built from the current checkout")
        sub.add_argument("--migration", required=True, help="matching mayhem-migrations executable")
        sub.add_argument("--port", type=int, default=DEFAULT_PORT,
                         help="owned loopback Core port (default: 3000; others require MAYHEM_BIND support)")
        sub.add_argument("--hermes-adapter", type=Path,
                         default=CHECKOUT / "packages/mayhem-adapter-hermes/src/mayhem_interconnect_adapter_hermes")
        sub.add_argument("--omp-adapter", type=Path,
                         default=CHECKOUT / "packages/mayhem-adapter-pi-omp/src/main.ts")
        if mode == "run":
            sub.add_argument("--scenario", required=True, type=Path, help="trusted Python driver file")
    return parser.parse_args(argv)


def main(argv=None):
    report = {}
    fixture = None
    code = 0
    os.umask(0o077)
    try:
        args = parse(argv)
        if args.mode == "sample":
            print(json.dumps(sample(), indent=2))
            return 0
        require(0 < args.port < 65536, "invalid_core_port")
        report.update(kind=args.mode, command_cwd=str(Path.cwd()), host_launch_attempted=False)
        fixture = Fixture(args, report)
        with fixture.isolated():
            fixture.preflight()
            if args.mode != "prepare":
                require(not report["adapter_blockers"], "adapter_preflight_failed")
            if args.mode == "run":
                with open(fixture.root / "scenario.log", "x", encoding="utf-8", opener=private_opener) as log:
                    with redirect_stdout(log), redirect_stderr(log):
                        driver = runpy.run_path(str(args.scenario))
                        driver["configure"](fixture)
                fixture.install_hermes_adapter()
            elif args.mode == "prepare":
                # Health-only startup requires a credential file but no MCP grants.
                credentials = fixture.root / "prepare-credentials.json"
                write_private(credentials, json.dumps({"credentials": [
                    {"token": secrets.token_urlsafe(32), "principal": "health-check", "grants": []}
                ]}))
                fixture.core_env["MAYHEM_CREDENTIALS_FILE"] = str(credentials)
            if args.mode != "preflight":
                fixture.start_core()
            if args.mode == "run":
                with (fixture.root / "scenario.log").open("a", encoding="utf-8") as log:
                    with redirect_stdout(log), redirect_stderr(log):
                        driver["observe"](fixture)
                report["evidence"] = fixture.evidence.report("native_observations_for_review")
            final_source = observe_source(CHECKOUT, report["source"]["revision"])
            if final_source["worktree_state"] == "modified":
                report["source"]["worktree_state"] = "modified"
            fixture.check_interruption()
    except Interrupted as error:
        report["error"] = "interrupted"
        code = 128 + error.signum
    except FixtureError as error:
        report["error"] = str(error) if str(error) in PUBLIC_ERRORS else "fixture_boundary_failed"
        code = 1
    except Exception:
        # No child output, exception text, external data, or traceback leaves
        # the fixture. Error codes identify the boundary without echoing inputs.
        report["error"] = "fixture_boundary_failed"
        code = 1
    if fixture is not None and hasattr(fixture, "root"):
        report["temporary_state_removed"] = not fixture.root.exists()
    print(json.dumps(report, indent=2))
    return code


if __name__ == "__main__":
    sys.exit(main())
