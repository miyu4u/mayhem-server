#!/usr/bin/env python3
"""Check the source, host observations and matching roundtrips in a TASK-44 report."""
import argparse
import json
from pathlib import Path
import re
import sys

HOSTS = ("hermes", "omp")
VERSIONS = {
    "hermes": r"Hermes Agent v[0-9A-Za-z.+-]+(?: \([0-9.]+\))?(?: · (?:stable|beta|dev))?(?: · local [0-9a-f]{7,64})?",
    "omp": r"omp(?:/| v)[0-9A-Za-z.+-]+",
}


class InvalidReport(Exception):
    pass


def require(condition):
    if not condition:
        raise InvalidReport


def validate(report, revision, core):
    require(isinstance(report, dict))
    require(isinstance(revision, str) and re.fullmatch(r"[0-9a-f]{40}", revision) is not None)
    require(isinstance(core, str) and Path(core).is_absolute())
    require(report.get("kind") == "run" and "error" not in report)
    require(isinstance(report.get("source"), dict) and report["source"].get("revision") == revision)
    state = report["source"].get("worktree_state")
    require(state in ("clean", "modified"))
    reported_core = report.get("core")
    require(isinstance(reported_core, str) and Path(reported_core).is_absolute()
            and reported_core == str(Path(core).resolve()))
    require(report.get("core_boundary") == "broker_ready_required"
            and report.get("core_health") == "observed"
            and report.get("broker_readiness") == "observed"
            and report.get("sqlite_migration") == "observed"
            and report.get("temporary_state_removed") is True
            and report.get("host_launch_attempted") is True
            and report.get("adapter_blockers") == [])
    versions = report.get("schema_versions")
    require(isinstance(versions, list) and bool(versions)
            and all(isinstance(v, str) and re.fullmatch(r"m[0-9]{8}_[0-9]{6}_[a-z0-9_]+", v) for v in versions)
            and versions == sorted(set(versions)))
    hosts = report.get("hosts")
    require(isinstance(hosts, dict))
    installed = {}
    for host in HOSTS:
        info = hosts.get(host)
        require(isinstance(info, dict))
        version = info.get("version")
        require(isinstance(version, str) and re.fullmatch(VERSIONS[host], version) is not None)
        installed[host] = version
    scenario = report.get("scenario")
    require(isinstance(scenario, dict) and scenario.get("mode") == "actual_core_two_host_driver"
            and scenario.get("phase") == "completed" and scenario.get("acceptance") == "correlated"
            and "diagnostic" not in scenario and scenario.get("directions") == dict.fromkeys(HOSTS, "correlated")
            and scenario.get("first_model_tool_actions") == [
                "ask", "inbox", "list", "list-cwd", "list-machine", "reply", "send", "status"])
    evidence = report.get("evidence")
    require(isinstance(evidence, dict) and evidence.get("kind") == "native_observations_for_review")
    directions = evidence.get("directions")
    require(isinstance(directions, dict))
    for sender, receiver in (HOSTS, HOSTS[::-1]):
        direction = directions.get(f"{sender}_to_{receiver}")
        require(isinstance(direction, dict) and direction.get("assessment") == "correlated"
                and isinstance(direction.get("observations"), list) and bool(direction["observations"]))
    return {"base_revision": revision, "worktree_state": state,
            "installed_versions": installed, "sqlite_migrations": versions,
            "host_roundtrip": "correlated"}


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise InvalidReport


def unique_object(pairs):
    obj = {}
    for key, value in pairs:
        require(key not in obj)
        obj[key] = value
    return obj


def main(argv=None):
    try:
        parser = Parser(add_help=False, allow_abbrev=False)
        for option in ("report", "revision", "core"):
            parser.add_argument("--" + option, required=True)
        args = parser.parse_args(argv)
        with open(args.report, encoding="utf-8") as stream:
            report = json.load(stream, object_pairs_hook=unique_object)
        result = validate(report, args.revision, args.core)
    except (InvalidReport, OSError, ValueError, UnicodeError, RecursionError):
        print("invalid host report or arguments", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
