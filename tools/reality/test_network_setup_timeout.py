"""Guard discovery/data timeout separation without SSH or measurements."""

from pathlib import Path
import tempfile
import unittest

import network


class NetworkSetupTimeoutTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def client_command(self, control, normal_timeout=15, chunk_timeout=15):
        spec = {"kind": "client", "data_transport": "direct", "hypothesis": "H2", "workload": "full",
                "name": "timeout-guard", "endpoints": [{"ip": "100.64.0.11", "port": 24000},
                {"ip": "100.64.0.12", "port": 24001}], "dataset_sha256": "a" * 64,
                "seed": network.DATASET_SEED, "run_timeout_seconds": 180,
                **network.client_timeout_spec(control, normal_timeout, chunk_timeout)}
        return network.lab_command(self.root, spec)

    def flag(self, argv, name):
        self.assertEqual(argv.count(name), 1)
        return argv[argv.index(name) + 1]

    def test_timeout_control_separates_discovery_and_data(self):
        for normal_timeout in (1, 15, 120):
            with self.subTest(normal_timeout=normal_timeout):
                argv = self.client_command("timeout", normal_timeout)
                self.assertEqual(self.flag(argv, "--chunk-timeout"), "15s")
                self.assertEqual(self.flag(argv, "--setup-timeout"), "15s")
                self.assertEqual(self.flag(argv, "--request-timeout"), "1s")
                self.assertEqual(self.flag(argv, "--run-timeout"), "180s")
                self.assertEqual(self.flag(argv, "--attempts"), "3")
                self.assertEqual(self.flag(argv, "--concurrency"), "4")

    def test_other_controls_preserve_legacy_discovery_defaults(self):
        for control in (None, "drop", "checkpoint", "resume"):
            with self.subTest(control=control):
                argv = self.client_command(control)
                self.assertEqual(self.flag(argv, "--chunk-timeout"), "15s")
                self.assertNotIn("--setup-timeout", argv)
                self.assertEqual(self.flag(argv, "--request-timeout"), "15s")
                self.assertEqual(self.flag(argv, "--run-timeout"), "180s")
                self.assertEqual(self.flag(argv, "--attempts"), "3")

    def test_explicit_chunk_config_reaches_every_control_without_changing_phase_timeouts(self):
        self.assertEqual(network.parser().parse_args([]).chunk_timeout_seconds, 15)
        for control in (None, "drop", "timeout", "checkpoint", "resume"):
            with self.subTest(control=control):
                argv = self.client_command(control, chunk_timeout=7)
                self.assertEqual(self.flag(argv, "--chunk-timeout"), "7s")
                self.assertEqual(self.flag(argv, "--request-timeout"), "1s" if control == "timeout" else "15s")
        for invalid in (0, -1, 601, True, "15", 1.5):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                network.client_timeout_spec(None, 15, invalid)

    def test_timeout_origin_delay_is_still_three_seconds(self):
        argv = network.lab_command(self.root, {"kind": "server", "bind": "100.64.0.11", "port": 24000,
                                              "faults": {"delay": "3s"}})
        self.assertEqual(self.flag(argv, "--fault-delay-before-body"), "3s")
        self.assertNotIn("--setup-timeout", argv)


if __name__ == "__main__":
    unittest.main()
