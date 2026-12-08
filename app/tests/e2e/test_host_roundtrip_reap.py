"""Process groups are owned only while the fixture holds their leader's PID."""

import importlib
import os
import select
import signal
import subprocess
import sys
import unittest
from unittest.mock import patch


fixture_module = importlib.import_module("verify-host-roundtrip")


@unittest.skipUnless(sys.platform == "darwin", "Darwin host fixture")
class GroupCleanup(unittest.TestCase):
    def test_reaped_leader_is_never_signalled(self):
        fixture = fixture_module.Fixture(None, {})
        proc = subprocess.Popen(["/usr/bin/true"], start_new_session=True)
        fixture.groups.append(proc)
        proc.wait()
        with patch("os.killpg", side_effect=AssertionError("reaped PID used as signal target")):
            fixture.reap()

    def test_resistant_descendant_outlives_graceful_leader(self):
        rd, wr = os.pipe()
        child = ("import os, signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                 f"os.write({wr}, b'R'); time.sleep(8)")
        parent = ("import os, signal, subprocess, sys; "
                  f"subprocess.Popen([sys.executable, '-c', {child!r}], pass_fds=({wr},)); "
                  f"os.close({wr}); signal.pause()")
        proc = subprocess.Popen([sys.executable, "-c", parent], pass_fds=(wr,), start_new_session=True)
        os.close(wr)
        fixture = fixture_module.Fixture(None, {})
        fixture.groups.append(proc)
        try:
            self.assertTrue(select.select([rd], [], [], 3)[0])
            self.assertEqual(os.read(rd, 1), b"R")
            fixture.reap()
            self.assertEqual(proc.returncode, -signal.SIGTERM)
            self.assertTrue(select.select([rd], [], [], 3)[0], "descendant survived group cleanup")
            self.assertEqual(os.read(rd, 1), b"")
        finally:
            if proc.returncode is None:
                fixture.reap()
            os.close(rd)

    def test_live_permission_error_reported_after_cleanup(self):
        fixture = fixture_module.Fixture(None, {})
        proc = subprocess.Popen(["/bin/sleep", "8"], start_new_session=True)
        fixture.groups.append(proc)
        send = os.killpg

        def deny_term(pgid, sig):
            if sig == signal.SIGTERM:
                raise PermissionError("fixture denial")
            send(pgid, sig)

        try:
            with patch("os.killpg", side_effect=deny_term), self.assertRaises(PermissionError):
                fixture.reap()
            self.assertEqual(proc.returncode, -signal.SIGKILL)
        finally:
            if proc.returncode is None:
                fixture.reap()
