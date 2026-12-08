import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import check_final_host_report as checker

REVISION = "a" * 40
CORE = str(Path("/tmp/mayhem-core").resolve())


def example():
    return {
        "kind": "run", "source": {"revision": REVISION, "directory": "/private/source",
                                   "worktree_state": "clean"}, "core": CORE,
        "core_boundary": "broker_ready_required", "core_health": "observed", "broker_readiness": "observed",
        "sqlite_migration": "observed", "schema_versions": ["m20240101_000001_create_table"],
        "temporary_state_removed": True, "host_launch_attempted": True, "adapter_blockers": [],
        "hosts": {"hermes": {"version": "Hermes Agent v1.2.3 · stable"}, "omp": {"version": "omp/1.2.3"}},
        "scenario": {"mode": "actual_core_two_host_driver", "phase": "completed", "acceptance": "correlated",
                     "directions": {"hermes": "correlated", "omp": "correlated"},
                     "first_model_tool_actions": ["ask", "inbox", "list", "list-cwd", "list-machine",
                                                  "reply", "send", "status"]},
        "evidence": {"kind": "native_observations_for_review", "directions": {
            "hermes_to_omp": {"assessment": "correlated", "observations": [{"phase": "send"}]},
            "omp_to_hermes": {"assessment": "correlated", "observations": [{"phase": "send"}]},
        }},
    }


class ReportTests(unittest.TestCase):
    def test_positive_and_sanitized(self):
        result = checker.validate(example(), REVISION, CORE)
        self.assertNotIn("/private", json.dumps(result))
        self.assertEqual(result["host_roundtrip"], "correlated")
        self.assertEqual(result["base_revision"], REVISION)
        self.assertEqual(result["worktree_state"], "clean")
        report = example()
        report["source"]["worktree_state"] = "modified"
        self.assertEqual(checker.validate(report, REVISION, CORE)["worktree_state"], "modified")

    def test_reject_partial_and_mismatches(self):
        mutations = [
            lambda r: r.update(kind="prepare"),
            lambda r: r.update(kind="synthetic_example_not_host_acceptance"),
            lambda r: r.update(error="secret"),
            lambda r: r.update(temporary_state_removed=False),
            lambda r: r.update(broker_readiness="missing"),
            lambda r: r["scenario"].update(phase="initialize_hosts"),
            lambda r: r["scenario"]["first_model_tool_actions"].remove("list-cwd"),
            lambda r: r["source"].update(revision="b" * 40),
            lambda r: r["source"].pop("worktree_state"),
            lambda r: r["source"].update(worktree_state="unknown"),
            lambda r: r.update(core="/tmp/other"),
            lambda r: r.update(schema_versions=[]),
            lambda r: r.update(schema_versions=["m20240102_000001_b", "m20240101_000001_a"]),
            lambda r: r.update(schema_versions=["private text"]),
            lambda r: r["hosts"]["omp"].update(version="omp/1.0 private text"),
            lambda r: r["evidence"]["directions"]["hermes_to_omp"].update(assessment="unconfirmed"),
            lambda r: r["evidence"]["directions"].pop("omp_to_hermes"),
            lambda r: r["evidence"]["directions"]["omp_to_hermes"].update(observations=[]),
        ]
        for mutate in mutations:
            report = copy.deepcopy(example())
            mutate(report)
            with self.subTest(mutation=mutate), self.assertRaises(checker.InvalidReport):
                checker.validate(report, REVISION, CORE)

    def test_cli_redacts_input_and_errors(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "private-report.json"
            report = example()
            report["private_log"] = "SECRET_LOG /private/path"
            path.write_text(json.dumps(report), encoding="utf-8")
            command = [sys.executable, "-B", checker.__file__, "--report", str(path), "--revision", REVISION, "--core", CORE]
            result = subprocess.run(command, capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 0)
            self.assertNotIn("SECRET_LOG", result.stdout + result.stderr)
            self.assertNotIn("/private", result.stdout + result.stderr)
            report["error"] = "SECRET_LOG /private/path"
            path.write_text(json.dumps(report), encoding="utf-8")
            result = subprocess.run(command, capture_output=True, text=True, check=False)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
            self.assertNotIn("SECRET_LOG", result.stderr)
            self.assertNotIn("/private", result.stderr)


if __name__ == "__main__":
    unittest.main()
