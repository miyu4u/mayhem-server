"""One disposable Core and six independent native conversations per acceptance case."""

import hashlib
import http.client
import json
import os
import re
import secrets
import signal
import sqlite3
import stat
import subprocess
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from pathlib import Path

from six_broker_client import DirectClient, Wire, require
from six_broker_grants import (
    COUNTERPART,
    HOSTS,
    KINDS,
    direct_roles,
    grants,
    profile_for,
)


def private_file(path, value):
    with open(path, "x", encoding="utf8", opener=lambda p, flags: os.open(p, flags, 0o600)) as f:
        f.write(value)


def stop_core(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=3)


class Lab:
    workspace = "six-lab"
    profile = "roundtrip"
    other_profile = "other"

    def __init__(self, case_number, *, context_window=128000):
        require(type(case_number) is int and 98 <= case_number <= 115, "unknown_six_host_case")
        self.case_number = case_number
        self.context_window = context_window
        self.resources = ExitStack()
        self.ids = {}
        self.hosts = {}
        self._clients = {}

    def __enter__(self):
        try:
            if threading.current_thread() is threading.main_thread():
                # TERM must unwind the context too: the native hosts own separate
                # process groups and would otherwise survive their fixture runner.
                def terminate(signum, _frame):
                    raise SystemExit(128 + signum)
                previous = signal.signal(signal.SIGTERM, terminate)
                self.resources.callback(signal.signal, signal.SIGTERM, previous)
            self._broker()
            self._hosts()
            return self
        except BaseException:
            self.resources.close()
            raise

    def __exit__(self, *exc):
        return self.resources.__exit__(*exc)

    def _scope(self, role):
        return {"workspace": self.workspace, "profile": profile_for(self.case_number, role)}

    def _broker(self, *, poll_admission=False, legacy_inbox=False, temp_parent="/tmp"):  # noqa: S108
        bins = Path(os.environ["MAYHEM_BIN_DIR"])
        require(bins.is_absolute(), "absolute_mayhem_binary_directory_required")
        core, migration, self.stdio_bin = (bins / name for name in ("mayhem-core", "mayhem-migrations", "mayhem-adapter-stdio"))
        require(all(p.is_file() and os.access(p, os.X_OK) for p in (core, migration, self.stdio_bin)),
                "missing_lab_binary")
        self.root = Path(self.resources.enter_context(tempfile.TemporaryDirectory(prefix="six-", dir=temp_parent))).resolve()
        require(stat.S_IMODE(self.root.stat().st_mode) == 0o700, "private_lab_root_required")
        self.cwds = {label: self.root / label for label in ("A", "B")}
        for cwd in self.cwds.values():
            cwd.mkdir(mode=0o700)
        self._roles = direct_roles(self.case_number)
        self.homes, self.token_files = {}, {}
        records = []
        counterparts: dict[str, str] = {str(key): str(value) for key, value in COUNTERPART.items()}
        for role in (*HOSTS, *self._roles, "catalog"):
            directory = self.root / role
            directory.mkdir(mode=0o700)
            self.homes[role] = directory
            counterpart = counterparts.get(role, role)
            self.cwds[role] = self.cwds["A" if counterpart.endswith("1") or role == "D-worker" else "B"]
            path = self.token_files[role] = directory / "bearer"
            token = secrets.token_urlsafe(32)
            private_file(path, token + "\n")
            role_grants = grants(self.case_number, role, self._scope(role))
            if poll_admission and role == "catalog":
                role_grants[0]["invoke"].append({
                    "tool": "mayhem_core_ops", "action": "status",
                    "resource": {"kind": "core", "id": "instance"},
                })
            records.append({"principal": "six-" + role, "token": token, "grants": role_grants})
        credentials = self.root / "credentials.json"
        private_file(credentials, json.dumps({"credentials": records}))
        db_path = self.root / "core.sqlite"
        private_file(db_path, "")
        env = {"HOME": str(self.root), "TMPDIR": str(self.root), "PATH": os.defpath,
               "DATABASE_URL": f"sqlite://{db_path}", "MAYHEM_BIND": "127.0.0.1:0",
               "MAYHEM_CREDENTIALS_FILE": str(credentials)}
        flags = (["--stream-operations"] if self.case_number >= 109 else
                 ["--rpc-operations"] if self.case_number == 107 else [])
        migrated = subprocess.run([migration, "up"], env=env, cwd=self.root, stdin=subprocess.DEVNULL,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=15)
        require(migrated.returncode == 0, "lab_migration_failed")
        # Workspace bootstrap is the only fixture-side SQL write.
        with closing(sqlite3.connect(db_path.as_uri() + "?mode=rw", uri=True)) as db, db:
            require(db.execute("SELECT version FROM seaql_migrations LIMIT 1").fetchone(), "missing_migrations")
            now = time.time_ns() // 1_000_000
            db.execute("INSERT INTO workspace (_created_at,_updated_at,workspace_key) VALUES (?,?,?)",
                       (now, now, self.workspace))
        self.db = self.resources.enter_context(closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)))
        self.db.row_factory = sqlite3.Row
        log = self.root / "core.log"
        if poll_admission:
            env["MAYHEM_POLL_ADMISSION"] = "1"
        with open(log, "xb", opener=lambda p, f: os.open(p, f, 0o600)) as stderr:
            process = subprocess.Popen([core, *flags], env=env, cwd=self.root, stdin=subprocess.DEVNULL,
                                       stdout=subprocess.DEVNULL, stderr=stderr)
        self.core_process = process
        self.resources.callback(stop_core, process)
        deadline = time.monotonic() + 10
        with log.open("rb") as stream:
            while True:
                require(process.poll() is None, "lab_core_exited_before_ready")
                require(time.monotonic() < deadline, "lab_loopback_announcement_missing")
                line = stream.readline(8192)
                match = re.fullmatch(rb"MAYHEM_LISTENING 127\.0\.0\.1:([0-9]+)\r?\n", line)
                if match:
                    port = int(match[1])
                    break
                if not line:
                    time.sleep(0.025)
        self.url = f"http://127.0.0.1:{port}"
        while time.monotonic() < deadline:
            with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=1)) as conn:
                conn.request("GET", "/ready")
                with conn.getresponse() as response:
                    if response.status == 200:
                        break
                    require(response.status == 503, "lab_ready_endpoint_missing")
            time.sleep(0.025)
        else:
            raise RuntimeError("lab_core_not_ready")
        self._check_catalog(legacy_inbox)

    def _check_catalog(self, legacy_inbox):
        listed = Wire(self.url, self.token_files["catalog"], "catalog").request("tools/list", {})
        if listed is None:
            raise RuntimeError("missing_lab_action_catalog")
        catalog = listed["tools"]
        tools = {t["name"]: t["inputSchema"]["properties"]["action"]["enum"] for t in catalog}
        require(set(tools) == {"mayhem", "mayhem_ops"}, "wrong_lab_tool_catalog")
        actions = set(tools["mayhem"])
        if legacy_inbox:
            inbox = next(t for t in catalog if t["name"] == "mayhem")
            require({"list", "inbox"} <= actions
                    and {"sessions.register", "sessions.heartbeat", "messages.ack"} <= set(tools["mayhem_ops"])
                    and "wait_ms" not in json.dumps(inbox["inputSchema"]), "wrong_legacy_inbox_catalog")
        else:
            expected = 15 if self.case_number >= 109 else 12 if self.case_number == 107 else 8
            require(actions == {"list", "list-cwd", "list-machine", "send", "ask", "inbox", "reply", "status"}
                    and len(tools["mayhem_ops"]) == expected, "wrong_lab_action_catalog")

    def _hosts(self):
        from six_hermes import NativeHost as Hermes
        from six_pi_omp import NativeHost as PiOmp

        for index, alias in enumerate(HOSTS):
            kind = KINDS[alias[0]]
            scope = self._scope(alias)
            config = {"MAYHEM_MCP_URL": self.url + "/mcp", "MAYHEM_WORKSPACE": scope["workspace"],
                      "MAYHEM_PROFILE": scope["profile"], "MAYHEM_INTRODUCTION": alias,
                      "MAYHEM_BEARER_TOKEN_FILE": str(self.token_files[alias])}
            if kind in ("pi", "omp"):
                key = kind.upper()
                # Stay near the adapter's one-second default. Four receivers
                # polling on the same accelerated clock compete for admission
                # even while their conversations are idle.
                config.update({f"MAYHEM_{key}_AUTO_POLL": "1", f"MAYHEM_{key}_START_TURN": "0",
                               f"MAYHEM_{key}_POLL_MS": str(1000 + index * 100)})
                if os.getenv(key + "_BIN"):
                    config[f"MAYHEM_TEST_{key}"] = os.environ[key + "_BIN"]
            elif os.getenv("HERMES_BIN"):
                config["HERMES_LAUNCHER"] = os.environ["HERMES_BIN"]
            cls = Hermes if kind == "hermes" else PiOmp
            options = {"context_window": self.context_window} if kind in ("pi", "omp") else {}
            host = self.hosts[alias] = cls(kind, alias, self.cwds[alias], self.homes[alias], config, **options)
            self.resources.callback(host.close)
        # Core admits two active requests and two queued (mcp/mod.rs).
        # Limit orchestrated startup/discovery; reserve admission headroom for
        # the independent native receivers. Scenario concurrency is unchanged.
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(lambda alias: self.hosts[alias].start(), HOSTS))
            # Some hosts register on their first tool turn. No discovery
            # snapshot is authoritative until each authenticated turn returns.
            list(pool.map(self._list_peers, HOSTS))
            pages = dict(zip(HOSTS, pool.map(self._list_peers, HOSTS), strict=True))
        rows = self.db.execute("""
            SELECT s.session_key,s.principal,s.host_kind,s.profile,s.incarnation,s.introduction,w.workspace_key
              FROM sessions s JOIN workspace w ON w.id=s.ref_workspace_id
             WHERE s.status='ONLINE'
        """).fetchall()
        require(len(rows) == len(HOSTS), "six_independent_registrations_required")
        for row in rows:
            alias = row["introduction"]
            require(alias in HOSTS and alias not in self.ids and row["principal"] == "six-" + alias
                    and row["host_kind"].lower() == KINDS[alias[0]] and row["profile"] == self._scope(alias)["profile"]
                    and row["workspace_key"] == self.workspace and row["incarnation"] == 1, "host_registration_mismatch")
            self.ids[alias] = row["session_key"]
            self._verify_binding(alias)
        require(len({self.hosts[a].session_id for a in HOSTS}) == 6 and len(set(self.ids.values())) == 6,
                "native_or_broker_session_collision")
        for alias in HOSTS:
            expected = {self.ids[a]: a for a in HOSTS if a != alias and self._scope(a) == self._scope(alias)}
            require(pages[alias] == expected, alias + "_native_registry_mismatch")

    def _list_peers(self, alias):
        items, cursors, args = {}, set(), {}
        while True:
            page = self.call(alias, "list", args)
            if not isinstance(page.get("items"), list) or type(page.get("has_more")) is not bool:
                code = page.get("code")
                # Never copy native diagnostics, bodies or paths into the report.
                code = code if isinstance(code, str) and re.fullmatch(r"[a-z][a-z_]{0,63}", code) else "invalid_page"
                raise RuntimeError(f"{alias}_native_list_{code}")
            for item in page["items"]:
                sid = item["session_id"]
                require(sid not in items, "native_list_duplicate_peer")
                items[sid] = item["introduction"]
            if not page["has_more"]:
                return items
            cursor = page["next_cursor"]
            require(isinstance(cursor, str) and cursor and cursor not in cursors, "native_list_invalid_cursor")
            cursors.add(cursor)
            args = {"cursor": cursor}

    def _verify_binding(self, alias):
        # Verify the native session owns a durable credential at the adapter's
        # exact scoped location without reading or copying its private contents.
        host = self.hosts[alias]
        sid = host.session_id
        require(isinstance(sid, str) and sid, "native_session_missing")
        scope = self._scope(alias)
        if alias.startswith("H"):
            key = json.dumps([scope, sid], sort_keys=True, separators=(",", ":"))
            directory = host.fixture.hermes_home / "mayhem" / "bindings"
        else:
            parts = [self.url + "/mcp", self.workspace, scope["profile"], sid]
            if alias.startswith("P"):
                parts.append("pi")
            key = json.dumps(parts, separators=(",", ":"), ensure_ascii=False)
            directory = host.agent / "mayhem"
        path = directory / (hashlib.sha256(key.encode()).hexdigest() + ".json")
        meta = path.lstat()
        require(stat.S_ISREG(meta.st_mode) and stat.S_IMODE(meta.st_mode) == 0o600
                and path.resolve().is_relative_to(self.homes[alias]), "native_binding_not_private")

    def call(self, alias, action, args):
        return self.hosts[alias].call(action, args)

    def direct(self, alias):
        require(alias in self._roles, "independent_principal_not_provisioned")
        if alias not in self._clients:
            client = DirectClient(alias, self.cwds[alias], self.homes[alias], self.url,
                                  self.token_files[alias], self._scope(alias))
            self.resources.callback(client.close)
            row = self.db.execute("SELECT principal FROM sessions WHERE session_key=?", (client.session_id,)).fetchone()
            require(row and row[0] == "six-" + alias and client.session_id not in self.ids.values(),
                    "direct_participant_binding_mismatch")
            self._clients[alias] = client
        return self._clients[alias]

    def delivery_for(self, request_id):
        rows = self.db.execute("""
            SELECT d.delivery_key FROM deliveries d JOIN messages m ON m.id=d.ref_message_id
             WHERE m.request_key=? AND m.message_kind='RPC_REQUEST' AND d.stream='inbox'
               AND m.ref_target_session_id=d.ref_recipient_session_id
        """, (request_id,)).fetchall()
        require(len(rows) == 1, "rpc_request_has_no_unique_delivery")
        return rows[0][0]

    def receive(self, alias, delivery_id):
        from six_broker_receipt import receive
        return receive(self, alias, delivery_id)
