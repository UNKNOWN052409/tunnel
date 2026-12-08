"""Boundary and falsification controls; run on HEAD, never starts SSH/Go/helper processes."""
from __future__ import annotations

import copy
import importlib.util
import json
import math
import os
from pathlib import Path
import socket
import sys
import tempfile
import threading
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import forward_network as f


class Boundaries(unittest.TestCase):
    def setUp(self):
        # Any accidental helper/SSH/CLI launch makes the boundary suite fail.
        self.patches = [mock.patch.object(f.subprocess, name, side_effect=AssertionError("process execution forbidden in boundary tests"))
                        for name in ("Popen", "run")]
        for patch in self.patches:
            patch.start()
            self.addCleanup(patch.stop)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    @staticmethod
    def event(**changes):
        stats = {k: 0 for k in f.COUNTERS}
        stats.update(schema_version=1, timestamp="2026-12-07T00:00:00Z", started_at="2026-12-07T00:00:00Z",
                     provenance="fabric.forward/actual-writes-and-lifecycle", role="client",
                     listen="127.0.0.1:41001", target="100.93.134.71:41002")
        stats.update(changes)
        return {"event": "snapshot", "stats": stats}

    def capture(self, rows, tail=b""):
        file = self.root / "stdout"
        file.write_bytes(b"".join(json.dumps(row).encode() + b"\n" for row in rows) + tail)
        return f.telemetry(file, "client")

    def manifest(self):
        return {"owner": "a" * 32,
                "config": {"role": "server", "lifetime_seconds": 1200, "data_transport": "ssh-forward", "bind_ip": "127.0.0.1"},
                "files": [{"name": name, "size": 64, "sha256": "b" * 64} for name in
                          ("agent.py", "network.py", "fabric", "pki", "ca.pem", "server.pem", "server.key", "secret")]}

    def ssh_spec(self):
        return {"ssh": "/usr/bin/ssh", "known_hosts": "/tmp/known-hosts", "worker":
                {"host": "authorized.ts.net", "user": "worker", "port": 2222, "local": False},
                "expected_ssh_peer": {"ip": "100.93.134.71", "port": 2222},
                "forwards": [{"local": ["127.0.0.1", 41001], "remote": ["127.0.0.1", 42001]},
                             {"local": ["127.0.0.1", 41002], "remote": ["127.0.0.1", 42002]}]}

    def test_combined_child_cpu_cannot_claim_separate_fabric_ssh_attribution(self):
        for transport in ("ssh-forward", "tailscale"):
            args = f.parser().parse_args([])
            args.out = self.root
            args.ssh = "/usr/bin/ssh"
            args.data_transport = transport
            interpretation = f.Run(args).report["interpretation"]
            self.assertIs(interpretation["ssh_and_supervisor_processes_counted_separately_from_fabric"], False)
            self.assertIsNone(interpretation["per_task_ssh_cpu_attribution"])
            self.assertIn("combined lifetime", interpretation["head_child_cpu_scope"])

    def test_pki_client_auth_is_explicit_and_only_for_head(self):
        request = f.pki_request("100.93.134.71", "100.93.134.70")
        self.assertEqual(request["version"], 1)
        self.assertEqual(request["valid_for_seconds"], 1800)
        hosts = {row["id"]: row for row in request["hosts"]}
        self.assertIs(hosts["head"]["client_auth"], True)
        self.assertIs(hosts["origin"]["client_auth"], False)
        self.assertEqual(hosts["head"]["ip_addresses"], ["100.93.134.70"])
        self.assertEqual(hosts["origin"]["ip_addresses"], ["100.93.134.71"])
        for ip in ("127.0.0.1", "0.0.0.0", "example.com"):
            with self.assertRaises(f.Failure):
                f.pki_request(ip, "100.93.134.70")

    def test_verified_build_pins_detect_stale_binary_and_source(self):
        channel = self.root / "pkg/runtime/tunnel/channel.go"
        channel.parent.mkdir(parents=True)
        channel.write_bytes(b"repaired channel fixture")
        fabric, helper = self.root / "fabric", self.root / "fabric-pki"
        fabric.write_bytes(b"fresh fabric fixture")
        helper.write_bytes(b"fresh helper fixture")
        pins = {"fabric_sha256": f.hubble.file_sha(fabric), "pki_sha256": f.hubble.file_sha(helper),
                "channel_sha256": f.hubble.file_sha(channel)}
        result = f.verify_build_pins(self.root, fabric, helper, **pins)
        self.assertEqual(len(result["matched_sha256"]), 3)
        for changes in ({"fabric_sha256": None}, {"fabric_sha256": "bad"}, {"pki_sha256": "bad"},
                        {"channel_sha256": "bad"}, {"fabric_sha256": "a" * 64}, {"pki_sha256": "a" * 64}):
            with self.assertRaises(f.Failure):
                f.verify_build_pins(self.root, fabric, helper, **{**pins, **changes})
        channel.write_bytes(b"stale source fixture")
        with self.assertRaises(f.Failure):
            f.verify_build_pins(self.root, fabric, helper, **pins)
        channel.write_bytes(b"repaired channel fixture")
        fabric.write_bytes(b"old fabric fixture")
        with self.assertRaises(f.Failure):
            f.verify_build_pins(self.root, fabric, helper, **pins)

    def test_plan_has_five_paired_replicates_per_route_and_size(self):
        rows = f.plan(47)
        self.assertEqual(len(rows), 20)
        self.assertEqual(rows, f.plan(47))
        self.assertNotEqual(rows, f.plan(48))
        self.assertEqual(len({row["id"] for row in rows}), 20)
        for size in (1024, 1048576):
            for route in ("direct", "forward"):
                self.assertEqual([row["replicate"] for row in rows if row["payload_bytes"] == size and row["route"] == route], list(range(1, 6)))
            for replicate in range(1, 6):
                pair = [r for r in rows if r["payload_bytes"] == size and r["replicate"] == replicate]
                self.assertEqual(pair[0]["payload_seed"], pair[1]["payload_seed"])
                self.assertNotEqual(pair[0]["route"], pair[1]["route"])

    def test_nearest_rank_does_not_invent_tail_samples(self):
        result = f.summary([5, 1, 3, 2, 4])
        self.assertEqual((result["n"], result["p50_seconds"], result["p95_seconds"], result["p99_seconds"]), (5, 3, 5, 5))
        self.assertFalse(result["population_tail_estimate"])
        self.assertIsNone(f.summary([])["p99_seconds"])
        for invalid in (float("nan"), float("inf"), -1):
            with self.assertRaises(f.Failure):
                f.summary([invalid])

    def test_aggregation_exposes_failed_and_missing_samples(self):
        row = {"payload_bytes": 1024, "route": "forward", "status": "failed", "sent_bytes": 1024,
               "received_bytes": 1023, "roundtrip_seconds": .1}
        result = next(r for r in f.aggregate([row]) if r["route"] == "forward" and r["payload_bytes"] == 1024)
        self.assertEqual((result["expected_samples"], result["attempted_samples"], result["failed_samples"], result["n"]), (5, 1, 1, 0))
        self.assertEqual(result["received_bytes"], 1023)

    def test_payload_bounds_and_reproducibility(self):
        self.assertEqual(f.payload(1024, 1), f.payload(1024, 1))
        self.assertNotEqual(f.payload(1024, 1), f.payload(1024, 2))
        for n in (0, -1, (1 << 20) + 1, True):
            with self.assertRaises(f.Failure):
                f.payload(n, 1)

    def test_integrity_negative_controls(self):
        sha = f.digest(b"abc")
        self.assertTrue(f.integrity(3, 3, 3, sha, sha, sha, True))
        for args in ((3, 2, 3, sha, sha, sha, True), (3, 4, 3, sha, sha, sha, True),
                     (3, 3, 3, sha, f.digest(b"abd"), sha, True), (3, 3, 3, sha, sha, sha, False)):
            self.assertFalse(f.integrity(*args))

    def test_endpoint_boundaries(self):
        self.assertEqual(f.split_endpoint(f.endpoint("fd7a:115c:a1e0::1", 65535)), ("fd7a:115c:a1e0::1", 65535))
        self.assertEqual(f.endpoint("127.0.0.1", 0, zero=True), "127.0.0.1:0")
        for ip, port in (("127.0.0.1", 0), ("127.0.0.1", 65536), ("127.0.0.1", True),
                         ("0.0.0.0", 40000), ("224.0.0.1", 40000)):
            with self.assertRaises(f.Failure):
                f.endpoint(ip, port)
        for value in ("localhost:22", "127.0.0.1:0", "127.0.0.1:+22", "127.0.0.1:22;id"):
            with self.assertRaises((f.Failure, ValueError)):
                f.split_endpoint(value)

    def test_stager_rejects_path_injection_duplicates_and_oversize(self):
        self.assertEqual(len(f.validate_manifest(self.manifest())), 8)
        for edit in (lambda m: m["files"][0].update(name="../agent.py"),
                     lambda m: m["files"][0].update(name="network.py"),
                     lambda m: m["files"][0].update(size=True),
                     lambda m: m["files"][0].update(size=262145),
                     lambda m: m["files"][0].update(sha256="not-a-digest"),
                     lambda m: m["config"].update(lifetime_seconds=1201),
                     lambda m: m["config"].update(bind_ip="0.0.0.0")):
            value = self.manifest()
            edit(value)
            with self.assertRaises(ValueError):
                f.validate_manifest(value)

    def test_tailscale_bind_requires_observed_address_class(self):
        value = self.manifest()
        value["config"].update(data_transport="tailscale", bind_ip="100.93.134.71")
        self.assertEqual(len(f.validate_manifest(value)), 8)
        value["config"]["bind_ip"] = "127.0.0.1"
        with self.assertRaises(ValueError):
            f.validate_manifest(value)

    def test_ssh_has_exact_fixed_loopback_forwards_and_strict_trust(self):
        argv = f.ssh_argv(self.ssh_spec())
        self.assertIn("-oStrictHostKeyChecking=yes", argv)
        self.assertIn("-oProxyCommand=none", argv)
        self.assertIn("-oProxyJump=none", argv)
        self.assertIn("-oExitOnForwardFailure=yes", argv)
        self.assertIn("-oClearAllForwardings=no", argv)
        self.assertNotIn("-oClearAllForwardings=yes", argv)
        self.assertEqual(argv.count("-L"), 2)
        self.assertIn("127.0.0.1:41001:127.0.0.1:42001", argv)
        self.assertIn("/dev/null", argv)
        self.assertIn("-oHostname=100.93.134.71", argv)
        self.assertIn("-oHostKeyAlias=[authorized.ts.net]:2222", argv)
        self.assertNotIn("-R", argv)
        self.assertNotIn("-D", argv)
        spec = self.ssh_spec()
        self.assertEqual(argv[-1], spec["worker"]["user"] + "@" + spec["worker"]["host"])

    def test_ssh_rejects_arbitrary_destinations_and_alias_injection(self):
        for edit in (lambda s: s["forwards"][0]["remote"].__setitem__(0, "example.com"),
                     lambda s: s["forwards"][0]["local"].__setitem__(0, "0.0.0.0"),
                     lambda s: s["worker"].update(host="-oProxyCommand=evil"),
                     lambda s: s["worker"].update(port=22),
                     lambda s: s["forwards"].pop()):
            value = self.ssh_spec()
            edit(value)
            with self.assertRaises((f.Failure, ValueError)):
                f.ssh_argv(value)

    def test_cli_uses_verified_name_and_secret_file_only(self):
        spec = {"role": "client", "listen": "127.0.0.1:0", "server": "127.0.0.1:41002", "server_name": "100.93.134.71"}
        argv = f.cli_argv(self.root, spec)
        self.assertIn("--secret-file", argv)
        self.assertIn("--server-name", argv)
        self.assertNotIn("--insecure", argv)
        self.assertNotIn("--secret", argv)
        spec["listen"] = "0.0.0.0:0"
        with self.assertRaises(f.Failure):
            f.cli_argv(self.root, spec)
        server = {"role": "server", "bind_ip": "127.0.0.1", "listen": "127.0.0.1:0", "upstream": "100.93.134.71:22"}
        with self.assertRaises(f.Failure):
            f.cli_argv(self.root, server)

    def test_snapshot_privacy_and_schema(self):
        row = self.event(timestamp="2026-12-07T00:00:00.123456789Z")
        row["stats"]["secret"] = "PRIVATE_SENTINEL"
        row["raw_stderr"] = "PRIVATE_SENTINEL"
        capture = self.capture([row])
        self.assertFalse(capture["issues"])
        self.assertEqual(len(capture["snapshots"]), 1)
        self.assertNotIn("PRIVATE_SENTINEL", json.dumps(capture))
        row["event"] = "PRIVATE_SENTINEL"
        capture = self.capture([row])
        self.assertTrue(capture["issues"])
        self.assertNotIn("PRIVATE_SENTINEL", json.dumps(capture))

    def test_snapshot_counter_negative_controls(self):
        for changes in ({"accepted_streams": 1}, {"active_streams": 3, "accepted_streams": 3},
                        {"bytes_to_upstream": -1}, {"bytes_to_upstream": 1 << 64}, {"dial_failures": 1}, {"completed_streams": True},
                        {"provenance": "invented"}, {"role": "server"}):
            self.assertTrue(self.capture([self.event(**changes)])["issues"])
        first = self.event(bytes_to_upstream=4)
        self.assertTrue(self.capture([first, self.event(bytes_to_upstream=3)])["issues"])
        first = self.event(active_streams=1, accepted_streams=1, active_sessions=1)
        second = self.event(accepted_streams=1, completed_streams=1)
        self.assertFalse(self.capture([first, second])["issues"])

    def test_live_partial_line_is_not_a_fabricated_snapshot(self):
        capture = self.capture([self.event()], b'{"event":"snap')
        self.assertFalse(capture["issues"])
        self.assertEqual(len(capture["snapshots"]), 1)
        self.assertGreater(capture["partial_line_bytes"], 0)

    def test_restarted_epoch_cannot_reuse_old_ready_record(self):
        old = {"telemetry": {"snapshots": [{"event": "ready", "stats": {"listen": "127.0.0.1:41000"}}]}}
        self.assertIsNotNone(f.ready_snapshot({"epochs": [old]}))
        self.assertIsNone(f.ready_snapshot({"epochs": [old, {"telemetry": {"snapshots": []}}]}))

    def test_remote_container_without_tail_interface_only_eligible_via_ssh(self):
        head = {"host_identity_sha256": f.digest(b"head"), "tailscale_ips": ["100.93.134.70"]}
        remote = {"reachable": True, "system": "Linux", "machine": "x86_64", "host_identity_sha256": f.digest(b"remote"),
                  "tailscale_ips": [], "effective_cpu_limit": 2, "memory_available_bytes": 512 << 20,
                  "pids_available": 20, "ssh_control_peer_is_tailscale": True,
                  "ssh_control_peer": {"ip": "100.93.134.71", "port": 2222}}
        self.assertTrue(f.remote_eligible(remote, head, "x86_64", "ssh-forward"))
        self.assertFalse(f.remote_eligible(remote, head, "x86_64", "tailscale"))
        for changes in ({"host_identity_sha256": "head"}, {"ssh_control_peer_is_tailscale": False},
                        {"effective_cpu_limit": .1}, {"memory_available_bytes": 128 << 20}):
            value = {**remote, **changes}
            self.assertFalse(f.remote_eligible(value, head, "x86_64", "ssh-forward"))

    def controlled_reply(self, transform):
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.settimeout(3)
        address = listener.getsockname()
        errors = []
        def serve():
            try:
                with listener:
                    with listener.accept()[0] as sock:
                        sock.settimeout(3)
                        data = bytearray()
                        while True:
                            chunk = sock.recv(4096)
                            if not chunk:
                                break
                            data.extend(chunk)
                        reply = transform(bytes(data))
                        sock.sendall(reply)
                        sock.shutdown(socket.SHUT_WR)
            except BaseException as exc:
                errors.append(type(exc).__name__)
        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        result = f.exchange(address, f.payload(1024, 71), 3, threading.Event())
        thread.join(timeout=4)
        self.assertFalse(thread.is_alive())
        self.assertFalse(errors)
        return result

    def test_real_loopback_full_eof_and_half_close(self):
        result = self.controlled_reply(lambda data: data)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["sent_bytes"], 1024)
        self.assertEqual(result["received_bytes"], 1024)
        self.assertTrue(result["eof_observed"] and result["write_half_closed"])
        self.assertEqual(result["attempts"], 1)

    def test_real_truncated_reply_falsifies_success(self):
        result = self.controlled_reply(lambda data: data[:-1])
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["received_bytes"], 1023)
        self.assertTrue(result["eof_observed"])

    def test_real_extra_reply_falsifies_success(self):
        result = self.controlled_reply(lambda data: data + b"x")
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["error_code"], "extra_reply_bytes")
        self.assertEqual(result["received_bytes"], 1025)

    def test_cancelled_exchange_never_opens_connection(self):
        cancelled = threading.Event()
        cancelled.set()
        with mock.patch.object(f.socket, "create_connection", side_effect=AssertionError("unexpected connection")):
            result = f.exchange(("127.0.0.1", 1), b"x", 1, cancelled)
        self.assertEqual(result["error_code"], "cancelled")
        self.assertEqual((result["sent_bytes"], result["received_bytes"]), (0, 0))

    def test_echo_counters_survive_listener_close(self):
        echo = f.Echo("127.0.0.1")
        try:
            for label in ("direct", "upstream"):
                address = f.split_endpoint(echo.snapshot()["listeners"][label])
                result = f.exchange(address, f.payload(32768, 7), 4, threading.Event())
                self.assertEqual(result["status"], "ok")
        finally:
            echo.close()
        final = echo.snapshot()
        self.assertEqual(final["active_connections"], 0)
        for label in ("direct", "upstream"):
            for key in ("received_bytes", "sent_bytes"):
                self.assertEqual(sum(row[key] for row in final["connections"] if row["listener"] == label), 32768)
        self.assertLessEqual(final["peak_active_connections"], 2)
        self.assertTrue(all(row["peak_buffer_bytes"] <= 65536 for row in final["connections"]))


    def test_echo_admission_rejects_third_held_stream(self):
        echo = f.Echo("127.0.0.1")
        held = []
        try:
            address = f.split_endpoint(echo.snapshot()["listeners"]["direct"])
            for _ in range(2):
                sock, _ = f.prefix_stream(address, b"held", 3)
                held.append(sock)
            with socket.create_connection(address, timeout=3) as excess:
                excess.settimeout(3)
                self.assertTrue(f.terminated_stream(excess, 3)["terminated"])
            current = echo.snapshot()
            self.assertEqual(current["active_connections"], 2)
            self.assertEqual(current["peak_active_connections"], 2)
            self.assertEqual(current["rejected_connections"], 1)
        finally:
            for sock in held:
                sock.close()
            echo.close()


if __name__ == "__main__":
    unittest.main()
