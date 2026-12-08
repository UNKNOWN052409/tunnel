import datetime as dt
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import recover_cohort as recovery


class RecoveryProperties(unittest.TestCase):
    def test_restart_preserves_original_wall_budget(self):
        now = dt.datetime(2026, 12, 7, 18, tzinfo=dt.timezone.utc)
        self.assertEqual(recovery.remaining_seconds("2026-12-07T17:00:00Z", 10800, now), 7200)
        for started in ("2026-12-07T14:00:00Z", "2026-12-07T19:00:00Z", "2026-12-07T17:00:00"):
            with self.assertRaises(ValueError):
                recovery.remaining_seconds(started, 10800, now)

    def test_failed_attempts_are_recorded_not_eligible_for_rerun(self):
        report = dict(results=[dict(task_id="passed", passed=True), dict(task_id="failed", passed=False)])
        self.assertEqual(recovery.recorded_task_ids(report), {"passed", "failed"})
        self.assertEqual(report["results"][1]["passed"], False)

    def test_origin_reselection_cannot_change_host_or_peer(self):
        expected = [dict(worker_key="one", host_identity_sha256="host", ssh_control_peer=dict(ip="100.64.0.1", port=2222))]
        worker = dict(key="one")
        probe = dict(ssh_control_peer=dict(ip="100.64.0.1", port=2222))
        with mock.patch.object(recovery.network, "host_identity", return_value="host"):
            self.assertEqual(recovery.frozen_origins([(worker, probe)], expected), [worker])
            for candidates in ([], [(dict(key="other"), probe)], [(worker, dict(ssh_control_peer=None))]):
                with self.assertRaises(ValueError):
                    recovery.frozen_origins(candidates, expected)
        with mock.patch.object(recovery.network, "host_identity", return_value="replacement-host"):
            with self.assertRaises(ValueError):
                recovery.frozen_origins([(worker, probe)], expected)

    def test_lock_blocks_second_process_and_releases_after_owner_closes(self):
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            fd = recovery.lock_file(out)
            code = "import pathlib,recover_cohort as r,sys; r.lock_file(pathlib.Path(sys.argv[1]))"
            env = dict(os.environ, PYTHONPATH=str(Path(recovery.__file__).parent))
            command = [sys.executable, "-c", code, str(out)]
            try:
                result = subprocess.run(command, env=env, capture_output=True, timeout=10)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(b"another recovery runner", result.stderr)
            finally:
                os.close(fd)
            self.assertEqual(subprocess.run(command, env=env, capture_output=True, timeout=10).returncode, 0)


if __name__ == "__main__":
    unittest.main()
