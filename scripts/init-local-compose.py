#!/usr/bin/env python3
"""Initialize private local state and migrate it without starting Core."""

import json
import os
from pathlib import Path
import secrets
import sqlite3
import stat
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parent.parent


def private_path(path, directory=False, database=False):
    info = path.lstat()
    expected = stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode)
    # BSD filesystems can inherit a parent directory's group. Access here is
    # determined by the owner's UID and the mode, not that inherited group.
    if not expected or info.st_uid != os.getuid():
        raise RuntimeError(f"wrong type or ownership: {path}")
    # SQLite commonly creates its database with 0644. Its enclosing data
    # directory is private, but group/other write permission is still unsafe.
    forbidden = 0o022 if database else 0o077
    if stat.S_IMODE(info.st_mode) & forbidden:
        raise RuntimeError(f"path must not be accessible by group or others: {path}")


def ensure_directory(path):
    try:
        path.mkdir(mode=0o700)
    except FileExistsError:
        pass
    private_path(path, directory=True)


def write_new(path, contents):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as output:
        output.write(contents)


def grant(tool, action, kind=None, relation=None):
    result = {"tool": tool, "action": action}
    if kind is not None:
        result["resource"] = {"kind": kind, "relation": relation}
    return result


def credentials(token):
    invoke = [
        grant("mayhem", "list"),
        grant("mayhem", "send", "session", "scope_recipient"),
        grant("mayhem", "ask", "session", "scope_recipient"),
        grant("mayhem", "inbox", "session", "own_session"),
        grant("mayhem", "reply", "request", "rpc_party"),
        grant("mayhem", "status", "request", "rpc_party"),
        grant("mayhem_ops", "sessions.register"),
        grant("mayhem_ops", "sessions.update_introduction", "session", "own_session"),
        grant("mayhem_ops", "sessions.heartbeat", "session", "own_session"),
        grant("mayhem_ops", "sessions.close", "session", "own_session"),
        grant("mayhem_ops", "messages.read", "session", "own_session"),
        grant("mayhem_ops", "messages.ack", "delivery", "own_delivery"),
        grant("mayhem_ops", "messages.status", "message", "sent_message"),
        grant("mayhem_ops", "rpc.lookup", "session", "rpc_requester"),
    ]
    return {"credentials": [{"principal": "local", "token": token, "grants": [{
        "scope": {"workspace": "local", "profile": "default"},
        "discover": ["mayhem", "mayhem_ops"], "invoke": invoke,
    }]}]}


def refuse_live_mounts(state):
    # Inspect all projects, not just COMPOSE_PROJECT_NAME: a different project may
    # already be using this bind-mounted state. Never stop or recreate it.
    ids = subprocess.check_output(["docker", "ps", "-q"], text=True).split()
    if not ids:
        return
    mounts = subprocess.check_output(["docker", "inspect", "--format", "{{json .Mounts}}", *ids], text=True)
    for line in mounts.splitlines():
        for mount in json.loads(line):
            if mount.get("Type") != "bind" or not mount.get("Source"):
                continue
            source = Path(mount["Source"]).resolve()
            if source == state or source in state.parents or state in source.parents:
                raise RuntimeError("a running container mounts the local state; stop it before initialization")


def main():
    if os.getuid() == 0 or os.getgid() == 0:
        raise RuntimeError("run as a non-root user with a non-root primary group")
    configured = os.environ.get("MAYHEM_LOCAL_DIR", ".mayhem-local")
    if not configured:
        raise RuntimeError("MAYHEM_LOCAL_DIR must not be empty")
    requested = Path(configured).expanduser()
    if not requested.is_absolute():
        requested = ROOT / requested
    # Do not follow a symlink at the state directory itself.
    state = requested.parent.resolve() / requested.name
    if state.is_symlink():
        raise RuntimeError(f"state directory must not be a symlink: {state}")
    compose = ROOT / "Compose.yaml"
    if not compose.is_file():
        raise RuntimeError(f"Compose file not found: {compose}")
    refuse_live_mounts(state)
    ensure_directory(state)
    config, data = state / "config", state / "data"
    ensure_directory(config)
    ensure_directory(data)
    cred, bearer, envfile = config / "credentials.json", state / "local.bearer", state / "compose.env"
    database = data / "mayhem.db"
    for path in (cred, bearer, envfile):
        if path.exists() or path.is_symlink():
            private_path(path)
    if database.exists() or database.is_symlink():
        private_path(database, database=True)
    if cred.exists() != bearer.exists():
        raise RuntimeError("partial credentials setup: both credentials.json and local.bearer must exist; inspect and recover manually")
    if not cred.exists():
        if database.exists():
            raise RuntimeError("database exists without credentials; inspect and recover manually")
        token = secrets.token_urlsafe(32)
        # Exclusive creation prevents accidental replacement; interrupted setup is
        # deliberately reported as partial rather than silently rotating tokens.
        write_new(cred, json.dumps(credentials(token), indent=2) + "\n")
        write_new(bearer, token + "\n")
    else:
        try:
            token = bearer.read_text(encoding="utf-8").strip()
            entries = json.loads(cred.read_text(encoding="utf-8"))["credentials"]
            if not token or not any(entry.get("token") == token for entry in entries):
                raise ValueError("bearer does not match credentials")
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            raise RuntimeError("existing credentials and bearer are invalid or inconsistent; inspect manually") from error
    expected_env = f"MAYHEM_UID={os.getuid()}\nMAYHEM_GID={os.getgid()}\n"
    if envfile.exists():
        if envfile.read_text(encoding="utf-8") != expected_env:
            raise RuntimeError("existing compose.env does not match the current UID/GID; inspect manually")
    else:
        write_new(envfile, expected_env)
    env = os.environ.copy()
    env["MAYHEM_LOCAL_DIR"] = str(state)
    image_options = ["--pull", "never"] if env.get("MAYHEM_IMAGE") else ["--build"]
    subprocess.run(["docker", "compose", "--env-file", str(envfile), "-f", str(compose),
                    "run", *image_options, "--rm", "--no-deps", "migrate"],
                   cwd=ROOT, env=env, check=True)
    private_path(database, database=True)
    # mode=rw prevents a typo or failed migration from creating an empty database.
    with sqlite3.connect(database.as_uri() + "?mode=rw", uri=True) as db:
        db.execute("BEGIN IMMEDIATE")
        now = time.time_ns() // 1_000_000
        db.execute("INSERT INTO workspace (_created_at, _updated_at, workspace_key) "
                   "VALUES (?, ?, ?) ON CONFLICT(workspace_key) DO NOTHING", (now, now, "local"))
    print(f"Local state initialized: {state}")
    print(f"Compose env file: {envfile}")
    print(f"Client bearer file: {bearer}")


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, sqlite3.Error, subprocess.SubprocessError) as error:
        print(f"Local initialization failed: {error}", file=sys.stderr)
        sys.exit(1)
