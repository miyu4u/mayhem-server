"""Drive one installed Hermes gateway conversation in the six-host fixture."""

from contextlib import ExitStack, closing
import hashlib
import http.client
import importlib
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import sqlite3
from urllib.parse import urlsplit

from host_roundtrip_hermes import HermesHost
from host_roundtrip_provider import ModelWire


roundtrip = importlib.import_module("verify-host-roundtrip")
ADAPTER = (Path(__file__).resolve().parents[4] / "mayhem-adapter-hermes" / "src"
           / "mayhem_interconnect_adapter_hermes")


def _hermes_command(fixture, env):
    launcher = shutil.which(env.get("HERMES_LAUNCHER", "hermes"))
    if not launcher:
        raise RuntimeError("Hermes launcher missing")
    proc, log = fixture.spawn("hermes", [launcher, "--print-runtime-command"])
    fixture.finish(proc, "hermes_launcher")
    runtime = json.loads(log.read_text(encoding="utf-8"))
    if not isinstance(runtime, list) or len(runtime) != 4 or runtime[1:3] != ["-I", "-c"]:
        raise RuntimeError("unknown Hermes launcher interface")
    source = roundtrip.hermes_bootstrap_source(runtime[3])
    if not source or not (source / "hermes_cli/main.py").is_file() or os.path.lexists(source / ".env"):
        raise RuntimeError("isolated installed Hermes source required")
    supplied = env.get("MAYHEM_TEST_HERMES_PYTHON") or os.environ.get("MAYHEM_TEST_HERMES_PYTHON")
    if supplied:
        python = Path(supplied).absolute()
    else:
        key = hashlib.sha256(os.fsencode(source)).hexdigest()[:16]
        install = source.parent / "installs" / key
        facts = json.loads((install / "facts.json").read_text(encoding="utf-8"))
        venv = Path(facts["packages"]["venv"]["environment"]).resolve(strict=True)
        if not venv.is_relative_to(install):
            raise RuntimeError("Hermes dependency path outside the committed install")
        python = venv / "bin/python"
    if not (python.parent.parent / "pyvenv.cfg").is_file() or python.resolve() != Path(runtime[0]).resolve():
        raise RuntimeError("Hermes interpreter provenance mismatch")
    operator = Path(pwd.getpwuid(os.getuid()).pw_dir).resolve()
    code = (source, python.parent.parent.resolve(), python.resolve().parent.parent, Path(__file__).resolve().parent)
    if any(root in (operator, Path("/")) for root in code):
        raise RuntimeError("expected narrow installed code paths")
    fixture.read_policy = (
        f" (deny file-read-data (subpath {json.dumps(str(operator))})) "
        "(allow file-read-data " + " ".join(f"(subpath {json.dumps(str(root))})" for root in code) + ")"
        '(deny mach-lookup (global-name "com.apple.securityd") (global-name "com.apple.secd"))'
    )
    return [python, "-IB", "-c", runtime[3]]


class NativeHost:
    def __init__(self, kind, alias, cwd, home, env, *, session_source="cli", receive=False):
        self.alias = alias
        self.env = env
        self.cwd = Path(cwd).resolve(strict=True)
        self.home = Path(home).resolve()
        self.fixture = roundtrip.Fixture(None, {})
        self.wire = ModelWire()
        self.processes = ExitStack()
        self.session_id = None
        self.version = None
        self.session_source = session_source
        self.receive = receive

    def start(self):
        bearer = Path(self.env["MAYHEM_BEARER_TOKEN_FILE"]).resolve(strict=True)
        operator = Path(pwd.getpwuid(os.getuid()).pw_dir).resolve()
        if any(path == Path("/") or path.is_relative_to(operator) for path in (self.home, self.cwd, bearer)):
            raise ValueError("fixture paths must be outside the operator home")
        settings = {
            "endpoint": self.env["MAYHEM_MCP_URL"], "token_file": str(bearer),
            "workspace": self.env["MAYHEM_WORKSPACE"], "profile": self.env["MAYHEM_PROFILE"],
        }
        if "MAYHEM_INTRODUCTION" in self.env:
            settings["introduction"] = self.env["MAYHEM_INTRODUCTION"]
        if machine_name := self.env.get("MAYHEM_MACHINE_NAME"):
            settings["machine_name"] = machine_name
        core = urlsplit(settings["endpoint"])
        if core.scheme != "http" or core.hostname != "127.0.0.1" or not core.port or core.path != "/mcp":
            raise ValueError("fixture requires a loopback Core")
        with closing(http.client.HTTPConnection("127.0.0.1", core.port, timeout=3)) as connection:
            connection.request("GET", "/ready")
            if connection.getresponse().status != 200:
                raise RuntimeError("fixture Core not ready")
        f = self.fixture
        f.root, f.work = self.home, self.cwd
        f.hermes_home = self.home / "hermes"
        f.profiles = {"hermes": self.home / "user"}
        for path in (f.hermes_home, f.profiles["hermes"], self.home / "bundled-plugins"):
            path.mkdir(parents=True, mode=0o700)
        f.adapters = {"hermes": ADAPTER}
        f.install_hermes_adapter()
        f.report["broker_readiness"] = "observed"
        try:
            self.processes.enter_context(self.wire)
            self.processes.callback(f.reap)
            f.commands = {"hermes": _hermes_command(f, self.env)}
            self.host = HermesHost(f, self.wire.base_url("hermes"), self.wire.port, adapter_settings=settings,
                                   session_source=self.session_source,
                                   plugin_entry={"allow_gateway_injection": True} if self.receive else None)
            self.session_id = self.host.start().session_id
            self.version = self.host.version
            if not isinstance(self.version, str) or not re.fullmatch(r"\d+\.\d+\.\d+(?:[-+][\w.-]+)?", self.version):
                raise RuntimeError("Hermes installed version missing")
            self.wire.arm("hermes")
            self.host.prompt("Start this synthetic Mayhem conversation.")
            tools = self.wire.requests("hermes")[0]["tools"]
            names = {tool["function"]["name"] for tool in tools}
            if not {"mayhem", "mayhem_ops", "mayhem_topics"} <= names:
                raise RuntimeError("Hermes did not expose the default Mayhem tools")
            with self._transcript() as db:
                row = db.execute("SELECT cwd FROM sessions WHERE id=?", (self.session_id,)).fetchone()
            if not row or not row[0] or Path(row[0]).resolve() != self.cwd:
                raise RuntimeError("Hermes native conversation cwd mismatch")
        except BaseException:
            self.close()
            raise
        return self

    def _transcript(self):
        db_path = self.fixture.hermes_home / "state.db"
        if db_path.resolve(strict=True).parent != self.fixture.hermes_home:
            raise RuntimeError("Hermes transcript outside fixture")
        return closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True))

    def _rows(self, call_id=None):
        query = ("SELECT id,tool_call_id,tool_name,content FROM messages WHERE session_id=? "
                 "AND role='tool' AND tool_name IN ('mayhem','mayhem_ops','mayhem_topics')")
        params = [self.session_id]
        if call_id is not None:
            query += " AND tool_call_id=?"
            params.append(call_id)
        with self._transcript() as db:
            return [{"row_id": str(row), "tool_call_id": call, "tool_name": tool, "result": json.loads(content)}
                    for row, call, tool, content in db.execute(query + " ORDER BY id", params)]

    def call(self, action, args):
        tool = ("mayhem_topics" if action.startswith("topics.") else
                "mayhem_ops" if "." in action else "mayhem")
        call_id = self.wire.arm("hermes", action, args, tool=tool)
        self.host.prompt(f"Run the synthetic Mayhem operation: {action}.")
        rows = self._rows(call_id)
        if (len(rows) != 1 or rows[0]["tool_name"] != tool or not isinstance(rows[0]["result"], dict)
                or rows[0]["result"] != self.wire.result("hermes", call_id)):
            raise RuntimeError("Hermes tool output lacks matching native and provider evidence")
        result = rows[0]["result"]
        return {"code": result["error"]} if "error" in result else result

    def rows(self):
        return self._rows()

    def entries(self):
        return [row["result"] for row in self.rows()]

    def close(self):
        self.processes.close()
