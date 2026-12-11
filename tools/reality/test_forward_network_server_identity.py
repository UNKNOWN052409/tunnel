"""Server-identity control boundaries; no SSH, helper, CLI, or external socket execution."""
from __future__ import annotations

import copy
from pathlib import Path
import ssl
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import forward_network as f


class ServerIdentityControl(unittest.TestCase):
    def setUp(self):
        for name in ("Popen", "run"):
            patch = mock.patch.object(f.subprocess, name, side_effect=AssertionError("no subprocesses in this suite"))
            patch.start()
            self.addCleanup(patch.stop)
        patch = mock.patch.object(f.socket, "create_connection", side_effect=AssertionError("no real sockets in this suite"))
        self.connect = patch.start()
        self.addCleanup(patch.stop)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.good = {"role": "client", "listen": "127.0.0.1:0", "server": "127.0.0.1:41002",
                     "server_name": "100.93.134.71"}
        self.wrong = "100.93.134.70"
        self.probe = {"status": "rejected", "error_code": "server_identity_mismatch",
                      "error_type": "SSLCertVerificationError", "verify_code": 64}
        self.attempt = {"status": "failed", "attempts": 1, "received_bytes": 0,
                        "error_code": "ConnectionResetError", "eof_observed": False}

    @staticmethod
    def stats(**changes):
        stats = {key: 0 for key in f.COUNTERS}
        stats.update(listen="127.0.0.1:41001", target="127.0.0.1:41002")
        stats.update(changes)
        return stats

    def epoch(self, stats=None, *, stopped=False, name="e001"):
        stats = self.stats() if stats is None else stats
        rows = [{"event": "ready", "stats": self.stats()}]
        rows.append({"event": "stopped" if stopped else "snapshot", "stats": stats})
        return {"identity": {"pid": 101 if name == "e001" else 102, "start_ticks": 99}, "name": name,
                "alive": not stopped, "returncode": 0 if stopped else None,
                "telemetry": {"issues": [], "partial_line_bytes": 0, "snapshots": rows}}

    def negative_epoch(self):
        return self.epoch(self.stats(dial_attempts=1, dial_failures=1, accepted_streams=1, failed_streams=1), stopped=True)

    def origin(self):
        return {"final": False, "error_code": None, "epochs": [self.epoch()],
                "echo": {"active_connections": 0, "connections": []}}

    def positive(self):
        return {"epochs": [self.negative_epoch(), self.epoch(self.stats(authenticated_sessions=1,
                bytes_to_upstream=1024, bytes_from_upstream=1024), name="e002")]}

    @staticmethod
    def successful_transfer(data):
        sha = f.digest(data)
        return {"status": "ok", "sent_bytes": len(data), "received_bytes": len(data), "expected_bytes": len(data),
                "sent_sha256": sha, "received_sha256": sha, "expected_sha256": sha,
                "eof_observed": True, "roundtrip_seconds": .01, "attempts": 1}

    def bare_run(self):
        run = object.__new__(f.Run)
        run.args = SimpleNamespace(seed=20261208, request_timeout=30)
        run.root = self.root
        run.deadline = time.monotonic() + 60
        run.forward_address = ("127.0.0.1", 41001)
        run.direct_address = ("127.0.0.1", 41000)
        run.report = {"controls": {}, "ready_telemetry": {}, "samples": [], "planned_samples": f.plan(run.args.seed)}
        run.save = mock.Mock()
        run.authorized = mock.Mock()
        return run

    def test_name_mismatch_changes_only_verified_name(self):
        negative, positive = f.server_identity_specs(self.good, self.wrong)
        negative_argv = f.cli_argv(self.root, negative)
        positive_argv = f.cli_argv(self.root, positive)
        changed = [i for i, pair in enumerate(zip(negative_argv, positive_argv)) if pair[0] != pair[1]]
        self.assertEqual(changed, [positive_argv.index("--server-name") + 1])
        self.assertEqual(negative["server"], positive["server"])
        self.assertEqual(self.good["server_name"], "100.93.134.71")
        for flag in ("--ca", "--cert", "--key", "--secret-file", "--max-streams", "--dial-timeout", "--stream-timeout"):
            self.assertEqual(negative_argv[negative_argv.index(flag) + 1], positive_argv[positive_argv.index(flag) + 1])

    def test_invalid_or_unchanged_names_cannot_arm_control(self):
        for wrong in (self.good["server_name"], "127.0.0.1", "example.invalid", "", "100.93.134.70\n"):
            with self.subTest(wrong=wrong), self.assertRaises(f.Failure):
                f.server_identity_specs(self.good, wrong)

    def test_replacement_reaps_first_epoch_and_reuses_endpoints(self):
        negative, _ = f.server_identity_specs(self.good, self.wrong)
        arm = {"cli": negative, "correct_server_name": self.good["server_name"]}
        current = {"child": mock.Mock(), "returncode": None}
        current["child"].poll.return_value = None
        trace = []
        def stop(item):
            trace.append("stop_and_reap")
            item["returncode"] = 0
            item["child"].poll.return_value = 0
        def start(spec):
            self.assertIsNotNone(current["child"].poll())
            self.assertEqual(spec["listen"], "127.0.0.1:41001")
            self.assertEqual(spec["server"], negative["server"])
            self.assertEqual(spec["server_name"], self.good["server_name"])
            self.assertEqual(set(spec), set(negative))
            trace.append("start_correct_name")
        with mock.patch.object(f, "process_record", return_value=self.epoch()), mock.patch.object(f, "stop_process", side_effect=stop):
            f.replace_identity_client(self.root, arm, current, [current], start)
        self.assertEqual(trace, ["stop_and_reap", "start_correct_name"])
        with self.assertRaises(f.Failure):
            f.replace_identity_client(self.root, arm, current, [current, {}], mock.Mock())
        with self.assertRaises(f.Failure):
            f.corrected_identity_spec(arm, {"listen": "127.0.0.1:41001", "target": "127.0.0.1:49999"})

    def test_failed_reap_never_starts_second_client(self):
        negative, _ = f.server_identity_specs(self.good, self.wrong)
        current = {"child": mock.Mock(), "returncode": None}
        current["child"].poll.return_value = None
        start = mock.Mock()
        def failed_stop(item):
            item["returncode"] = -9
        with mock.patch.object(f, "process_record", return_value=self.epoch()), mock.patch.object(f, "stop_process", side_effect=failed_stop):
            with self.assertRaises(f.Failure):
                f.replace_identity_client(self.root, {"cli": negative, "correct_server_name": self.good["server_name"]}, current, [current], start)
        start.assert_not_called()

    def test_tls_diagnostic_requires_explicit_identity_verification_error(self):
        cases = [("ip_mismatch", 64, "rejected"), ("dns_mismatch", 62, "rejected"),
                 ("unknown_ca", 20, "failed"), ("expired", 10, "failed"), ("unattributed_certificate_error", None, "failed"),
                 ("timeout", TimeoutError(), "failed"), ("eof", ssl.SSLEOFError(), "failed"),
                 ("refused", ConnectionRefusedError(), "failed"), ("unexpected_success", "success", "failed")]
        for name, failure, expected in cases:
            with self.subTest(name=name):
                context = mock.Mock()
                if isinstance(failure, int) or failure is None:
                    error = ssl.SSLCertVerificationError(1, "private fixture diagnostic must not be exported")
                    if failure is not None:
                        error.verify_code = failure
                    context.wrap_socket.side_effect = error
                elif failure != "success":
                    context.wrap_socket.side_effect = failure
                else:
                    context.wrap_socket.return_value = mock.MagicMock()
                raw = mock.Mock()
                raw.getsockname.return_value = ("127.0.0.1", 41999)
                raw.getpeername.return_value = ("127.0.0.1", 41002)
                self.connect.side_effect = None
                self.connect.return_value = mock.MagicMock()
                self.connect.return_value.__enter__.return_value = raw
                with mock.patch.object(f.ssl, "create_default_context", return_value=context):
                    result = f.server_identity_probe(self.root, ("127.0.0.1", 41002), self.wrong, 5)
                self.assertEqual(result["status"], expected)
                self.assertEqual(result["attempts"], 1)
                self.assertEqual(result["application_bytes_sent"], 0)
                self.assertNotIn("private fixture", str(result))
                self.assertIs(context.check_hostname, True)
                self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
                context.load_cert_chain.assert_called_once_with(str(self.root / "client.pem"), str(self.root / "client.key"))
                context.wrap_socket.assert_called_once_with(raw, server_hostname=self.wrong)
                self.assertLessEqual(raw.settimeout.call_args.args[0], 5)

    def test_zero_admission_and_upstream_evidence_is_required(self):
        epoch, before, after = self.negative_epoch(), self.origin(), self.origin()
        f.validate_server_identity_rejection(self.probe, self.attempt, epoch, before, after)
        for key in ("authenticated_sessions", "active_sessions", "bytes_to_upstream", "bytes_from_upstream",
                    "active_streams", "completed_streams", "dial_attempts", "dial_failures"):
            with self.subTest(client_counter=key):
                bad = copy.deepcopy(epoch)
                bad["telemetry"]["snapshots"][-1]["stats"][key] += 1
                with self.assertRaises(f.Failure):
                    f.validate_server_identity_rejection(self.probe, self.attempt, bad, before, after)
        for key in ("authenticated_sessions", "active_sessions", "accepted_streams", "active_streams",
                    "dial_attempts", "bytes_to_upstream", "bytes_from_upstream"):
            with self.subTest(origin_counter=key):
                bad = copy.deepcopy(after)
                bad["epochs"][0]["telemetry"]["snapshots"][-1]["stats"][key] = 1
                with self.assertRaises(f.Failure):
                    f.validate_server_identity_rejection(self.probe, self.attempt, epoch, before, bad)
        for edit in (lambda s: s["echo"]["connections"].append({"listener": "upstream", "sent_bytes": 0, "received_bytes": 0}),
                     lambda s: s["echo"].update(active_connections=1),
                     lambda s: s["epochs"][0]["identity"].update(pid=999),
                     lambda s: s["epochs"][0]["telemetry"].update(snapshots=[])):
            bad = copy.deepcopy(after)
            edit(bad)
            with self.assertRaises(f.Failure):
                f.validate_server_identity_rejection(self.probe, self.attempt, epoch, before, bad)

    def test_timeout_eof_and_missing_attribution_never_pass_control(self):
        for edit in (lambda p: p.update(status="failed", error_type="TimeoutError"),
                     lambda p: p.update(error_type="SSLEOFError"), lambda p: p.update(verify_code=20),
                     lambda p: p.pop("verify_code")):
            bad = dict(self.probe)
            edit(bad)
            with self.assertRaises(f.Failure):
                f.validate_server_identity_rejection(bad, self.attempt, self.negative_epoch(), self.origin(), self.origin())
        for error in ("TimeoutError", "ConnectionRefusedError", "SSLEOFError"):
            with self.subTest(stream_error=error), self.assertRaises(f.Failure):
                f.validate_server_identity_rejection(self.probe, {**self.attempt, "error_code": error},
                                                    self.negative_epoch(), self.origin(), self.origin())

    def test_correct_name_warmup_requires_authentication_and_hash_integrity(self):
        warmup = self.successful_transfer(b"x" * 1024)
        f.validate_server_identity_warmup(warmup, self.positive())
        for changes in ({"received_sha256": "a" * 64}, {"eof_observed": False}, {"received_bytes": 1023},
                        {"expected_bytes": 0}, {"expected_sha256": None}):
            with self.subTest(changes=changes), self.assertRaises(f.Failure):
                f.validate_server_identity_warmup({**warmup, **changes}, self.positive())
        for key in ("authenticated_sessions", "bytes_to_upstream", "bytes_from_upstream"):
            bad = self.positive()
            bad["epochs"][-1]["telemetry"]["snapshots"][-1]["stats"][key] = 0
            with self.subTest(counter=key), self.assertRaises(f.Failure):
                f.validate_server_identity_warmup(warmup, bad)
        with self.assertRaises(f.Failure):
            f.validate_server_identity_warmup(warmup, {"epochs": [self.positive()["epochs"][-1]]})

    def test_control_uses_fresh_origin_snapshot_and_existing_two_epochs(self):
        run = self.bare_run()
        negative, _ = f.server_identity_specs(self.good, self.wrong)
        arm = {"cli": negative, "correct_server_name": self.good["server_name"], "ssh": {"fixed": "unchanged"}}
        original_arm = copy.deepcopy(arm)
        before, after, positive = self.origin(), self.origin(), self.positive()
        after["epochs"][0]["telemetry"]["snapshots"].append(copy.deepcopy(after["epochs"][0]["telemetry"]["snapshots"][-1]))
        waiting = iter([before, {"epochs": [self.negative_epoch()]}, positive, after])
        def wait(local, predicate, seconds=20):
            status = next(waiting)
            self.assertTrue(predicate(status))
            return status
        run.wait = mock.Mock(side_effect=wait)
        run.rpc = mock.Mock(return_value=before)
        run.command = mock.Mock(return_value=positive)
        with mock.patch.object(f, "server_identity_probe", return_value=self.probe) as probe, mock.patch.object(f, "exchange", return_value=self.attempt) as exchange:
            run.server_identity_control(arm, ("127.0.0.1", 41002), {"epochs": [self.epoch()]})
        self.assertEqual(arm, original_arm)
        self.assertEqual(probe.call_count, 1)
        self.assertEqual(probe.call_args.args[1:3], (("127.0.0.1", 41002), self.wrong))
        self.assertEqual(exchange.call_count, 1)
        run.command.assert_called_once_with(True, "correct-server-name")
        self.assertEqual(run.report["controls"]["wrong_server_identity"]["status"], "rejected_pending_correct_name_warmup")
        self.assertEqual(run.report["samples"], [])
        self.assertEqual(len(run.report["ready_telemetry"]["client"]["epochs"]), 2)
        self.assertFalse(run.wait.call_args_list[-1].args[1](before))

    def test_twenty_samples_and_aggregation_exclude_negative_control(self):
        run = self.bare_run()
        run.report["controls"]["wrong_server_identity"] = {"status": "rejected_pending_correct_name_warmup"}
        run.wait = mock.Mock(return_value=self.positive())
        run.rpc = mock.Mock(return_value=self.origin())
        with mock.patch.object(f, "exchange", side_effect=lambda address, data, timeout: self.successful_transfer(data)) as exchange:
            run.transfers()
        self.assertEqual(exchange.call_count, 21)  # Exactly one existing warmup and the unchanged twenty samples.
        self.assertEqual(len(run.report["samples"]), 20)
        self.assertEqual(run.report["controls"]["wrong_server_identity"]["status"], "verified")
        for row in f.aggregate(run.report["samples"]):
            self.assertEqual((row["expected_samples"], row["attempted_samples"], row["failed_samples"], row["n"]), (5, 5, 0, 5))


if __name__ == "__main__":
    unittest.main()
