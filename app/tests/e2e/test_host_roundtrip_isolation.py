"""Diagnostic tests for the real host fixture, without host conversations.

Opt in on macOS by setting MAYHEM_TEST_HERMES, MAYHEM_TEST_HERMES_SOURCE,
MAYHEM_TEST_HERMES_PYTHON, MAYHEM_TEST_OMP, MAYHEM_TEST_CORE and
MAYHEM_TEST_MIGRATION to installed inputs. MAYHEM_TEST_REVISION may pin HEAD;
otherwise the checkout's current HEAD is used. No personal profile is used.
Run with: python3 -m unittest discover -s packages/mayhem-server/app/tests/e2e -p test_host_roundtrip_isolation.py
"""

import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import uuid


HERE = Path(__file__).resolve().parent
CLI = HERE / "verify-host-roundtrip.py"
CHECKOUT = HERE.parents[3]
INPUTS = ("HERMES", "HERMES_SOURCE", "HERMES_PYTHON", "OMP", "CORE", "MIGRATION")


class HostRoundtripIsolation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if sys.platform != "darwin" or not Path("/usr/bin/sandbox-exec").is_file():
            raise unittest.SkipTest("requires macOS sandbox-exec")
        missing = [name for name in INPUTS if not os.environ.get("MAYHEM_TEST_" + name)]
        if missing:
            raise unittest.SkipTest("explicit installed inputs missing: " + ", ".join(missing))
        cls.inputs = {name: os.environ["MAYHEM_TEST_" + name] for name in INPUTS}
        cls.revision = os.environ.get("MAYHEM_TEST_REVISION") or subprocess.check_output(
            ["git", "-C", str(CHECKOUT), "rev-parse", "HEAD"], text=True, timeout=3
        ).strip()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="mayhem-test-sentinel-")
        self.addCleanup(self.temp.cleanup)
        base = Path(self.temp.name)
        self.profile = base / "profile"
        self.profile.mkdir()
        self.sentinel = "PRIVATE_SENTINEL_" + uuid.uuid4().hex
        self.private_values = [self.sentinel + label for label in ("body", "bearer", "resume", "proof")]
        self.private_values.append(hashlib.sha256(self.private_values[-1].encode()).hexdigest())
        (self.profile / "config").write_text(self.sentinel)
        self.database = base / "personal.sqlite"
        self.database.write_bytes(self.sentinel.encode())
        self.env = os.environ.copy()
        self.env.update(HOME=str(self.profile), USERPROFILE=str(self.profile),
                        HERMES_HOME=str(self.profile), PI_CODING_AGENT_DIR=str(self.profile),
                        DATABASE_URL="sqlite://" + str(self.database))

    def assert_sentinel(self):
        self.assertEqual((self.profile / "config").read_text(), self.sentinel)
        self.assertEqual(self.database.read_bytes(), self.sentinel.encode())

    def port(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            return sock.getsockname()[1]

    def command(self, mode, port, **overrides):
        values = self.inputs | overrides
        return [sys.executable, str(CLI), mode, "--revision", self.revision,
                "--hermes", values["HERMES"], "--hermes-source", values["HERMES_SOURCE"],
                "--hermes-python", values["HERMES_PYTHON"], "--omp", values["OMP"],
                "--core", values["CORE"], "--migration", values["MIGRATION"],
                "--port", str(port)]

    def result(self, completed):
        # Logs and the outside sentinel must not escape even on failure.
        for private in [self.sentinel, *self.private_values]:
            self.assertNotIn(private, completed.stdout + completed.stderr)
        self.assertEqual(completed.stderr, "")
        report = json.loads(completed.stdout)
        self.assertFalse(report["host_launch_attempted"])
        self.assertTrue(report["temporary_state_removed"])
        self.assertFalse(Path(report["temporary_root"]).exists())
        self.assert_sentinel()
        return report

    def invoke(self, mode, port=None, **overrides):
        return subprocess.run(self.command(mode, port or self.port(), **overrides),
                              env=self.env, text=True, capture_output=True, timeout=20)

    def wrapper(self, source):
        path = Path(self.temp.name) / ("migration-" + uuid.uuid4().hex)
        path.write_text("#!" + sys.executable + "\n" + source)
        path.chmod(0o700)
        return str(path)

    def test_prepare_twice_with_real_core_and_migration(self):
        layouts = []
        migration = self.wrapper(
            "import os, pathlib, sys\n"
            "from urllib.parse import urlsplit\n"
            "root = pathlib.Path(urlsplit(os.environ['DATABASE_URL']).path).parent\n"
            "paths = [root / (host + '.bearer') for host in ('hermes', 'omp')]\n"
            "assert all(path.stat().st_mode & 0o777 == 0o600 for path in paths)\n"
            "assert paths[0].read_bytes() != paths[1].read_bytes()\n"
            "print(*" + repr(self.private_values) + ", flush=True)\n"
            "os.execv(" + repr(self.inputs["MIGRATION"]) + ", [sys.argv[0], *sys.argv[1:]])\n"
        )
        for _ in range(2):
            completed = self.invoke("prepare", 3000, MIGRATION=migration)
            report = self.result(completed)
            self.assertEqual(completed.returncode, 0, report)
            self.assertEqual(report["sqlite_migration"], "observed")
            self.assertEqual(report["core_health"], "observed")
            self.assertGreaterEqual(report["owned_process_roots_reaped"], 4)
            layouts.append((report["temporary_root"], report["database"], *report["profiles"].values()))
            self.assertNotEqual(Path(report["database"]), self.database)
        self.assertTrue(set(layouts[0]).isdisjoint(layouts[1]))

    def test_strict_preflight_refuses_missing_adapters(self):
        cmd = self.command("preflight", self.port()) + [
            "--hermes-adapter", str(HERE / "absent-hermes"),
            "--omp-adapter", str(HERE / "absent-omp.ts"),
        ]
        completed = subprocess.run(cmd, env=self.env, text=True, capture_output=True, timeout=20)
        report = self.result(completed)
        self.assertEqual(completed.returncode, 1, report)
        self.assertEqual(report["error"], "adapter_preflight_failed")
        self.assertIn("hermes_adapter_entrypoint_missing", report["adapter_blockers"])
        self.assertIn("omp_adapter_entrypoint_missing", report["adapter_blockers"])
        self.assertNotIn("sqlite_migration", report)

    def test_missing_executable(self):
        completed = self.invoke("prepare", CORE=str(Path(self.temp.name) / "absent-core"))
        report = self.result(completed)
        self.assertEqual(completed.returncode, 1, report)
        self.assertEqual(report["error"], "core_executable_missing")
        self.assertNotIn("sqlite_migration", report)

    def test_loopback_port_conflict(self):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            completed = self.invoke("prepare", listener.getsockname()[1])
            listener.setblocking(False)
            with self.assertRaises(BlockingIOError):
                listener.accept()
        report = self.result(completed)
        self.assertEqual(completed.returncode, 1, report)
        self.assertEqual(report["error"], "core_loopback_port_conflict")
        self.assertNotIn("sqlite_migration", report)

    def test_failure_log_is_redacted(self):
        migration = self.wrapper("import sys\nprint(*" + repr(self.private_values) + ")\nsys.exit(9)\n")
        completed = self.invoke("prepare", MIGRATION=migration)
        report = self.result(completed)
        self.assertEqual(completed.returncode, 1, report)
        self.assertEqual(report["error"], "migration_exited_nonzero")
        self.assertNotIn("sqlite_migration", report)

    def test_interrupted_migration_reaps_process_group(self):
        marker = "marker-" + uuid.uuid4().hex
        migration = self.wrapper(
            "import os, pathlib, subprocess, sys, time\n"
            "from urllib.parse import urlsplit\n"
            "root = pathlib.Path(urlsplit(os.environ['DATABASE_URL']).path).parent\n"
            "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
            "(root / " + repr(marker) + ").write_text(str(os.getpid()) + ' ' + str(child.pid))\n"
            "time.sleep(60)\n"
        )
        before = set(Path('/tmp').resolve().glob('mayhem-host-*'))
        proc = subprocess.Popen(self.command("prepare", self.port(), MIGRATION=migration),
                                env=self.env, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        pids = []
        try:
            deadline = time.monotonic() + 10
            marker_path = None
            while time.monotonic() < deadline and proc.poll() is None:
                for root in set(Path('/tmp').resolve().glob('mayhem-host-*')) - before:
                    candidate = root / marker
                    if candidate.is_file():
                        marker_path = candidate
                        break
                if marker_path:
                    break
                time.sleep(0.025)
            self.assertIsNotNone(marker_path, "migration wrapper did not reach its hold")
            pids = [int(pid) for pid in marker_path.read_text().split()]
            self.assertEqual(len(pids), 2)
            self.assertEqual(os.getpgid(pids[0]), os.getpgid(pids[1]))
            for pid in pids:
                os.kill(pid, 0)
            proc.send_signal(signal.SIGTERM)
            stdout, stderr = proc.communicate(timeout=5)
            completed = subprocess.CompletedProcess(proc.args, proc.returncode, stdout, stderr)
            report = self.result(completed)
            self.assertEqual(completed.returncode, 128 + signal.SIGTERM, report)
            self.assertEqual(report['error'], 'interrupted')
            self.assertNotIn('sqlite_migration', report)
            deadline = time.monotonic() + 2
            for pid in pids:
                while time.monotonic() < deadline:
                    try:
                        os.kill(pid, 0)
                    except ProcessLookupError:
                        break
                    time.sleep(0.025)
                else:
                    self.fail(f"owned process {pid} survived interruption")
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.communicate(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.communicate()
            # Only the uniquely identified wrapper's own group may be signalled.
            if pids:
                try:
                    if os.getpgid(pids[0]) == pids[0]:
                        os.killpg(pids[0], signal.SIGKILL)
                except ProcessLookupError:
                    pass


if __name__ == '__main__':
    unittest.main()
