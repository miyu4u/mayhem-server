"""Run a single numbered acceptance case; no shared sessions or databases across runs."""

import argparse
from datetime import datetime, timezone
import hashlib
import importlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import traceback
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[5]
ROLES = {"P": "pi", "O": "omp", "H": "hermes"}


def module_name(case):
    if case < 103:
        return "six_ipc"
    if case < 109:
        return "six_rpc"
    return "six_pub" if case < 115 else "six_mixed"


def versions(lab):
    values = {}
    for alias, host in lab.hosts.items():
        kind = ROLES[alias[0]]
        version = host.version
        if not re.fullmatch(r"\d+\.\d+\.\d+(?:[-+][\w.-]+)?", version):
            raise RuntimeError(f"{kind}_version_missing")
        if values.setdefault(kind, version) != version:
            raise RuntimeError(f"{kind}_version_mismatch")
    return values


def binaries():
    directory = Path(os.environ.get("MAYHEM_BIN_DIR", ROOT / "target/debug")).resolve(strict=True)
    os.environ["MAYHEM_BIN_DIR"] = str(directory)
    result = {}
    for exe in ("mayhem-core", "mayhem-adapter-stdio", "mayhem-migrations"):
        with (directory / exe).open("rb") as file:
            result[exe] = hashlib.file_digest(file, "sha256").hexdigest()
    return result


def participants(lab):
    result = {}
    for alias, session in lab.ids.items():
        host = lab.hosts[alias]
        path = "A" if alias.endswith("1") else "B"
        row = lab.db.execute("SELECT host_kind, profile, incarnation FROM sessions WHERE session_key=?", (session,)).fetchone()
        if (row is None or row[0].lower() != ROLES[alias[0]] or not host.session_id
                or not Path(host.cwd).samefile(lab.cwds[path])):
            raise RuntimeError("native_participant_identity_mismatch")
        result[alias] = {"host": row[0].lower(), "cwd": path, "scope": "S" if row[1] == lab.profile else "T",
                         "generation": row[2], "broker_session": alias + "-broker", "native_session": alias + "-native"}
    if len({v for v in lab.ids.values()}) != len(result) or Path(lab.cwds["A"]).samefile(lab.cwds["B"]):
        raise RuntimeError("fixture_identity_collision")
    return result


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", type=int, choices=range(98, 116))
    parser.add_argument("--output", required=True, type=Path, help="new file for sanitized acceptance evidence")
    args = parser.parse_args(argv)
    if not __debug__:
        parser.error("scenario assertions require Python without -O or PYTHONOPTIMIZE")
    os.umask(0o077)
    # Fail before starting the service if the destination already exists or is unwritable.
    with args.output.open("x", encoding="utf8") as out:
        started = time.monotonic()
        report = {"case": args.case, "run": uuid4().hex, "started_utc": now(), "verdict": "BLOCKED"}
        phase = "environment"
        try:
            report["binary_sha256"] = binaries()
            report["product_base"] = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
            from six_lab import Lab
            scenario = getattr(importlib.import_module(module_name(args.case)), f"case_{args.case}")
            phase = "host_start"
            with Lab(args.case) as lab:
                fixture_root = Path(lab.root)
                report["versions"] = versions(lab)
                report["participants"] = participants(lab)
                phase = "scenario"
                report["evidence"] = scenario(lab)
                if not isinstance(report["evidence"], dict) or not report["evidence"]:
                    raise AssertionError("no_observations")
                phase = "cleanup"
            if fixture_root.exists():
                raise RuntimeError("fixture_root_still_exists")
            report.update(verdict="PASS", cleanup="removed")
        except Exception as exc:
            report["phase"] = phase
            report["error_type"] = type(exc).__name__
            report["verdict"] = "FAIL" if phase in ("scenario", "cleanup") else "BLOCKED"
            if hasattr(exc, "evidence"):
                report["partial"] = exc.evidence
            # Publish source locations, never arbitrary host messages, command lines or profiles.
            report["frames"] = [f"{Path(frame.filename).name}:{frame.lineno}" for frame in traceback.extract_tb(exc.__traceback__)
                                if Path(frame.filename).is_relative_to(ROOT)]
            detail = getattr(exc, "phase", None) or str(exc)
            if re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_.]{1,80}", detail):
                report["diagnostic"] = detail
            traceback.print_exc(file=sys.stderr)
        finally:
            report.update(finished_utc=now(), elapsed_seconds=round(time.monotonic() - started, 2))
            json.dump(report, out, ensure_ascii=False, indent=2, allow_nan=False)
            out.write("\n")
        print(f"TASK-{args.case} {report['verdict']} ({report['elapsed_seconds']} s)", flush=True)
        return int(report["verdict"] != "PASS")


if __name__ == "__main__":
    sys.exit(main())
