"""Pure fixtures: no inference, network, subprocess execution, or resource probes.

Native HEAD validation: python3 -m unittest discover -s tools/reality
-p test_ablation_campaign.py. All process commands below are inspected as arrays;
they are never executed by these tests.
"""

import argparse
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


SPEC = importlib.util.spec_from_file_location("ablation_campaign", Path(__file__).with_name("ablation_campaign.py"))
C = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(C)


def plan():
    # Deliberately nonalphabetic order: the controller must never reshuffle it.
    cells = [("C", 2), ("A", 3), ("B", 1), ("A", 1), ("C", 3),
             ("B", 3), ("C", 1), ("B", 2), ("A", 2)]
    return {"schema": 2, "adapter_sha256": C.ADAPTER_SHA,
            "models": {"worker": "registered-worker", "judge": "registered-judge", "effort": "high"},
            "runs": [{"id": "%024x" % (i + 1), "condition": cell, "replicate": replicate}
                     for i, (cell, replicate) in enumerate(cells)],
            "native_tools_policy": {"name": "none"}, "upstream": "cli-auth-route"}


def capability(amendment="a" * 64):
    return {"schema": 1, "status": "capability_passed", "amendment_sha256": amendment,
            "provider_dispatch_attempts": 2, "completed_model_responses": 2,
            "worker_evaluations": 0, "credential_file_reads_by_controller": 0,
            "executables": {"fixture": "pinned-only-not-executed"},
            "served_models": {"worker": "served-worker", "judge": "served-judge"},
            "roles": {role: {"status": "validated", "served_model": "served-" + role,
                              "provider_dispatch_attempts": 1, "completed_model_responses": 1,
                              "status_codes": []} for role in C.ROLES},
            "receipts": [{"problem": None, "dispatched_inferences": 1,
                          "status_code": None,
                          "provider": {"served_model": "served-" + role}} for role in C.ROLES]}


def blocked_capability11(amendment="6d65cc7028a5f5459cdcdbd60533b3f07fdfcf65f489a5a779f3617cfea8f96a"):
    # Safe fields from actual capability.json SHA256
    # 743e02ca9283acb9ed2fa3ceed265ead7329bdd1287d60a21591ae3f6f281bb7.
    # This fixture is not a substitute capability or a replay of either dispatch.
    return {"schema": 1, "status": "blocked", "amendment_sha256": amendment,
            "worker_evaluations": 0, "provider_dispatch_attempts": 2,
            "completed_model_responses": 0, "credential_file_reads_by_controller": 0,
            "executables": {"fixture": "pinned-only-not-executed"},
            "blocker": "one or more capability roles failed validation",
            "roles": {role: {"status": "blocked", "provider_dispatch_attempts": 1,
                              "completed_model_responses": 0, "status_codes": [401],
                              "blocker": "CLI inference did not satisfy request/response boundary"}
                      for role in C.ROLES},
            "receipts": [{"dispatched_inferences": 1, "problem": "HTTPError",
                          "status_code": 401, "provider": None} for _ in C.ROLES]}


def sample():
    return {"sampled_at": 1000, "accounting": "affinity+cgroup_ancestors+MemAvailable",
            "ancestors": [{"path": "/fixture/parent", "current_bytes": C.MIB,
                           "limit": 8 * C.MIB, "events": {"oom": 0, "oom_kill": 0, "max": 0}}],
            "cpu": 8, "affinity": list(range(8)), "memory_bytes": 8 * 1024 * C.MIB,
            "memory_pressure": 0, "pids_available": 200}


def active(cpus=(0, 1), rss=256 * C.MIB, reservation=1024 * C.MIB):
    return {"cpus": list(cpus), "rss_bytes": rss, "reservation_bytes": reservation}


def measured(role):
    return {"role": role, "status": C.SUCCESS[role], "memory_samples": 3,
            "peak_tree_rss_bytes": 512 * C.MIB, "ancestor_memory_measured": True,
            "pressure": None, "timed_out": False}


class ContractTests(unittest.TestCase):
    def test_preserves_all_nine_ids_and_registered_order(self):
        value = plan()
        self.assertIs(C.validate_plan(value, C.ADAPTER_SHA), value["runs"])
        self.assertEqual(value["runs"][0]["condition"], "C")

    def test_rejects_changed_source_models_effort_or_cells(self):
        mutations = [lambda p: p.update(adapter_sha256="b" * 64),
                     lambda p: p["models"].update(judge=p["models"]["worker"]),
                     lambda p: p["models"].update(effort="low"),
                     lambda p: p["runs"].pop(),
                     lambda p: p["runs"][1].update(id=p["runs"][0]["id"]),
                     lambda p: p["runs"][0].update(id="../../other"),
                     lambda p: p["runs"][0].update(extra="unregistered"),
                     lambda p: p["runs"][0].update(replicate=True),
                     lambda p: p["runs"][1].update(condition="C", replicate=2)]
        for mutate in mutations:
            with self.subTest(mutation=mutate):
                value = plan()
                mutate(value)
                with self.assertRaises(C.Blocked):
                    C.validate_plan(value, C.ADAPTER_SHA)

    def test_fresh_capability_requires_both_paid_boundaries(self):
        C.validate_capability(capability(), {"started": 999, "amendment_sha256": "a" * 64},
                              "a" * 64, 1000, 60)

    def test_actual_capability10_block_never_launches_or_retries(self):
        value = capability()
        value.update(status="blocked", provider_dispatch_attempts=1, completed_model_responses=0,
                     blocker="CLI inference did not satisfy request/response boundary")
        with patch.object(C.subprocess, "Popen", side_effect=AssertionError("must never execute")):
            with self.assertRaisesRegex(C.Blocked, "no automatic paid retry"):
                C.validate_capability(value, {"started": 999, "amendment_sha256": "a" * 64},
                                      "a" * 64, 1000, 60)

    def test_capability_rejects_cross_amendment_stale_future_same_served_and_incomplete(self):
        fixtures = []
        for start in (0, 1001, float("nan")):
            fixtures.append((capability(), {"started": start, "amendment_sha256": "a" * 64}))
        fixtures.append((capability("b" * 64), {"started": 999, "amendment_sha256": "a" * 64}))
        for mutate in (lambda c: c["served_models"].update(judge="served-worker"),
                       lambda c: c["receipts"][1].update(provider=None),
                       lambda c: c["receipts"][0].update(problem="HTTPError"),
                       lambda c: c["receipts"][0].update(status_code=401),
                       lambda c: c.pop("roles"),
                       lambda c: c["roles"].pop("judge"),
                       lambda c: c["roles"]["worker"].update(status="blocked"),
                       lambda c: c["roles"]["judge"].update(completed_model_responses=0),
                       lambda c: c["roles"]["worker"].update(provider_dispatch_attempts=True),
                       lambda c: c["roles"]["judge"].update(served_model="served-worker"),
                       lambda c: c["roles"]["worker"].update(status_codes=[401]),
                       lambda c: c["roles"]["judge"].update(status_codes=[True]),
                       lambda c: c.update(completed_model_responses=1),
                       lambda c: c.update(worker_evaluations=1),
                       lambda c: c.update(credential_file_reads_by_controller=1)):
            value = capability()
            mutate(value)
            fixtures.append((value, {"started": 999, "amendment_sha256": "a" * 64}))
        for cap, attempt in fixtures:
            with self.subTest(cap=cap, attempt=attempt), self.assertRaises(C.Blocked):
                C.validate_capability(cap, attempt, "a" * 64, 1000, 60)

    def test_actual_capability11_both_401_cannot_be_promoted_by_top_level_status(self):
        value = blocked_capability11()
        amendment = value["amendment_sha256"]
        attempt = {"started": 999, "amendment_sha256": amendment}
        for promote in (False, True):
            if promote:
                value.update(status="capability_passed", completed_model_responses=2,
                             served_models={"worker": "served-worker", "judge": "served-judge"})
            with self.subTest(promote=promote), self.assertRaises(C.Blocked):
                C.validate_capability(value, attempt, amendment, 1000, 60)

    def test_explicit_allow_required_before_read_or_process(self):
        args = argparse.Namespace(allow_inference=False)
        with patch.object(C, "read_json", side_effect=AssertionError("no reads")):
            with self.assertRaisesRegex(C.Blocked, "allow-inference"):
                C.bindings(args)

    def test_real_positional_adapter_contract_and_no_capability_invocation(self):
        defaults = C.parser().parse_args(["--state", "/fixture/state", "--out", "/fixture/out",
                                         "--amendment-sha", "a" * 64, "--capability-sha", "b" * 64])
        self.assertEqual(defaults.adapter_sha,
                         "6e3907e295696680439d577c3d30421476a635914534d79611d9a2b167ba2c19")
        args = argparse.Namespace(adapter=Path("/fixture/ablation_cli.py"), root=Path("/fixture/root"),
                                  state=Path("/fixture/state"), amendment_sha="a" * 64,
                                  capability_sha="b" * 64, codex="/usr/local/bin/codex",
                                  go="/fixture/go", auth_home=Path("/fixture/auth-readonly"), cli_root=None)
        value = plan()
        for role in C.ROLES:
            argv = C.role_command(args, value, value["runs"][0]["id"], role)
            self.assertEqual(argv[2], role)
            self.assertEqual(argv[argv.index("--capability-sha") + 1], "b" * 64)
            self.assertEqual(argv[argv.index("--worker-model") + 1], value["models"]["worker"])
            self.assertEqual(argv[argv.index("--judge-model") + 1], value["models"]["judge"])
            self.assertIn("--allow-inference", argv)
            self.assertNotIn("capability", argv)
        with self.assertRaises(C.Blocked):
            C.role_command(args, value, "not-registered", "worker")


class DependencyTests(unittest.TestCase):
    def setUp(self):
        self.runs = plan()["runs"]
        self.states = {(row["id"], role): {"status": "pending"} for row in self.runs for role in C.ROLES}

    def test_all_workers_follow_registered_order_and_judges_wait(self):
        expected = []
        for row in self.runs:
            key = C.next_role(self.runs, self.states)
            expected.append(key)
            self.states[key] = {"status": "active"}
        self.assertEqual(expected, [(r["id"], "worker") for r in self.runs])
        self.assertIsNone(C.next_role(self.runs, self.states))

    def test_judge_depends_on_same_opaque_id_only(self):
        first, second = self.runs[:2]
        self.states[(first["id"], "worker")] = {"status": "active"}
        self.states[(second["id"], "worker")] = {"status": "candidate_ready"}
        self.assertEqual(C.next_role(self.runs, self.states), (second["id"], "judge"))

    def test_invalid_one_id_continues_other_id_without_judge_or_retry(self):
        first, second = self.runs[:2]
        for status in ("invalid", "prior_attempt", "supervision_timeout"):
            self.states[(first["id"], "worker")] = {"status": status}
            self.assertEqual(C.next_role(self.runs, self.states), (second["id"], "worker"))

    def test_failed_judge_does_not_block_independent_worker(self):
        first, second = self.runs[:2]
        self.states[(first["id"], "worker")] = {"status": "candidate_ready"}
        self.states[(first["id"], "judge")] = {"status": "invalid"}
        self.assertEqual(C.next_role(self.runs, self.states), (second["id"], "worker"))

    def test_only_actual_success_counts_and_no_winner(self):
        self.states[(self.runs[0]["id"], "worker")] = {"status": "candidate_ready"}
        self.states[(self.runs[0]["id"], "judge")] = {"status": "invalid"}
        value = C.summary(self.runs, self.states, [], None, 2, "c" * 64, {})
        self.assertEqual(value["workers_candidate_ready"], 1)
        self.assertEqual(value["judges_completed"], 0)
        self.assertFalse(value["all_nine_valid"])
        self.assertFalse(value["winner_selected"])


class AdmissionTests(unittest.TestCase):
    def test_default_two_active_and_two_cpus_each(self):
        allowed, _, _ = C.admission(sample(), [active()], [], now=1000)
        self.assertTrue(allowed)
        allowed, why, _ = C.admission(sample(), [active(), active((2, 3))], [], now=1000)
        self.assertFalse(allowed)
        self.assertEqual(why, "active_limit_or_measurements")

    def test_raise_requires_completed_measured_worker_and_judge(self):
        running = [active(), active((2, 3))]
        self.assertFalse(C.admission(sample(), running, [], maximum=4, now=1000)[0])
        self.assertFalse(C.admission(sample(), running, [measured("worker")], maximum=4, now=1000)[0])
        evidence = [measured(role) for role in C.ROLES]
        self.assertTrue(C.admission(sample(), running, evidence, maximum=4, now=1000)[0])
        for field, value in (("memory_samples", 2), ("ancestor_memory_measured", False),
                             ("status", "invalid"), ("pressure", "oom"), ("timed_out", True)):
            evidence = [measured(role) for role in C.ROLES]
            evidence[1][field] = value
            self.assertFalse(C.admission(sample(), running, evidence, maximum=4, now=1000)[0])

    def test_fail_closed_for_low_cpu_memory_pids_stale_unknown_and_psi(self):
        mutations = [lambda s: s.update(cpu=1.99), lambda s: s.update(affinity=[0]),
                     lambda s: s.update(memory_bytes=100 * C.MIB),
                     lambda s: s.update(pids_available=31), lambda s: s.update(sampled_at=900),
                     lambda s: s.update(sampled_at=1001), lambda s: s.update(ancestors=[]),
                     lambda s: s.update(accounting="CPU utilization"),
                     lambda s: s.update(memory_pressure=10), lambda s: s.update(error=True)]
        for mutate in mutations:
            value = sample()
            mutate(value)
            self.assertFalse(C.admission(value, [], [], now=1000)[0])

    def test_current_cgroup_usage_not_double_counted_but_growth_reserved(self):
        value = sample()
        value["memory_bytes"] = 2304 * C.MIB
        self.assertTrue(C.admission(value, [active(rss=1024 * C.MIB)], [], now=1000)[0])
        value["memory_bytes"] = 1500 * C.MIB
        self.assertFalse(C.admission(value, [active(rss=256 * C.MIB)], [], now=1000)[0])

    def test_measurement_can_increase_reservation_beyond_initial_estimate(self):
        evidence = measured("worker")
        evidence["peak_tree_rss_bytes"] = 2 * 1024 * C.MIB
        value = sample()
        value["memory_bytes"] = 3 * 1024 * C.MIB
        allowed, reason, estimate = C.admission(value, [], [evidence], now=1000)
        self.assertFalse(allowed)
        self.assertEqual(reason, "ancestor_memory_headroom")
        self.assertEqual(estimate, 4 * 1024 * C.MIB)

    def test_oom_limit_or_ancestor_change_stops_admission(self):
        baseline = C.memory_events(sample())
        self.assertIsNone(C.memory_event_increase(baseline, sample()))
        for field in ("oom", "oom_kill", "max"):
            value = sample()
            value["ancestors"][0]["events"][field] = 1
            self.assertEqual(C.memory_event_increase(baseline, value), "ancestor_oom_or_memory_limit_event")
        value = sample()
        value["ancestors"][0]["path"] = "/different/parent"
        self.assertEqual(C.memory_event_increase(baseline, value), "ancestor_memory_accounting_changed")

    def test_provider_ambiguity_stops_without_claiming_429(self):
        result = {"status": "invalid", "blocker": "CLI inference did not satisfy request/response boundary"}
        self.assertEqual(C.pressure_reason(result, 2), "provider_boundary_pressure_unknown_http_status")
        self.assertEqual(C.pressure_reason({"provider_dispatch_attempts": 1,
                                           "completed_model_responses": 0}, 2),
                         "dispatched_without_validated_response")
        self.assertIsNone(C.pressure_reason({"status": "invalid", "blocker": "critical authentication probe failed or did not execute"}, 2))
        self.assertEqual(C.pressure_reason({}, -9), "possible_oom_or_external_kill")


class CheckpointTests(unittest.TestCase):
    def test_hash_bound_receipts_and_adapter_are_rechecked(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            adapter = root / "fixture_adapter.py"
            adapter.write_bytes(b"# fixture only; never executed\n")
            adapter_sha = C.file_hash(adapter)
            value = plan()
            value["adapter_sha256"] = adapter_sha
            state = root / "state"
            amendment_sha = C.publish(state / "amendment.json", value, exclusive=True)
            cap = capability(amendment_sha)
            cap_sha = C.publish(state / "capability.json", cap, exclusive=True)
            C.publish(state / "capability.attempt.json", {"started": 999, "amendment_sha256": amendment_sha}, exclusive=True)
            args = argparse.Namespace(allow_inference=True, state=state, adapter=adapter,
                                      adapter_sha=adapter_sha, amendment_sha=amendment_sha,
                                      capability_sha=cap_sha, capability_max_age=60)
            actual, pins = C.bindings(args, now=1000)
            self.assertEqual(actual["runs"], value["runs"])
            self.assertEqual(pins["capability_sha256"], cap_sha)
            cap["served_models"]["worker"] = "changed"
            C.publish(state / "capability.json", cap)
            with self.assertRaisesRegex(C.Blocked, "receipt hash differs"):
                C.bindings(args, now=1000)
            C.publish(state / "capability.json", capability(amendment_sha))
            adapter.write_bytes(b"# changed source\n")
            with self.assertRaisesRegex(C.Blocked, "adapter source hash differs"):
                C.bindings(args, now=1000)

    def test_exclusive_start_cannot_be_overwritten(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "start.json"
            first = {"id": "opaque", "attempt": 1}
            C.publish(path, first, exclusive=True)
            with self.assertRaises(FileExistsError):
                C.publish(path, {"attempt": 2}, exclusive=True)
            self.assertEqual(C.read_json(path)[0], first)

    def test_prior_adapter_tombstones_consume_both_roles_without_reads(self):
        with tempfile.TemporaryDirectory() as temporary:
            state = Path(temporary) / "state"
            run_id = plan()["runs"][0]["id"]
            folder = state / "runs" / run_id
            folder.mkdir(parents=True)
            for role in C.ROLES:
                (folder / (role + ".attempt.json")).write_bytes(b"malformed remains a tombstone")
                self.assertTrue(C.attempt_exists(state, run_id, role))
            with patch.object(C.subprocess, "Popen", side_effect=AssertionError("never launch")):
                states, completed = C.restore(Path(temporary) / "controller", state, plan()["runs"], {"fixture": True})
            self.assertEqual(states[(run_id, "worker")]["status"], "prior_attempt")
            self.assertEqual(states[(run_id, "judge")]["status"], "prior_attempt")
            self.assertEqual(completed, [])

    def test_interrupted_start_blocks_resume_without_replay(self):
        with tempfile.TemporaryDirectory() as temporary:
            out, state = Path(temporary) / "controller", Path(temporary) / "state"
            run_id = plan()["runs"][0]["id"]
            C.publish(C.role_paths(out, run_id, "worker")["start.json"], {"fixture": True}, exclusive=True)
            with patch.object(C.subprocess, "Popen", side_effect=AssertionError("never launch")):
                with self.assertRaisesRegex(C.Blocked, "unfinished O_EXCL start"):
                    C.restore(out, state, plan()["runs"], {"fixture": True})

    def test_small_summary_verifies_large_journal_hash_without_loading_json(self):
        with tempfile.TemporaryDirectory() as temporary:
            state, run_id = Path(temporary), plan()["runs"][0]["id"]
            journal = state / "runs" / run_id / "worker.json"
            sha = C.publish(journal, {"status": "candidate_ready", "retained_transcript": "x" * 10000})
            raw = json.dumps({"id": run_id, "status": "candidate_ready", "receipt_sha256": sha}).encode()
            with patch.object(C, "read_json", side_effect=AssertionError("do not parse transcript")):
                result = C.checked_result(raw, 0, state, run_id, "worker")
            self.assertEqual(result["raw_receipt"]["sha256"], sha)
            with self.assertRaises(C.Blocked):
                C.checked_result(raw, 2, state, run_id, "worker")
            with self.assertRaises(C.Blocked):
                C.checked_result(raw, 0, state, "f" * 24, "worker")
            journal.write_bytes(b"changed after publication")
            with self.assertRaises(C.Blocked):
                C.checked_result(raw, 0, state, run_id, "worker")

    def test_pin_change_before_call_never_creates_start_or_launches(self):
        args = argparse.Namespace(out=Path("/unused"), state=Path("/unused/state"))
        with patch.object(C, "bindings", return_value=(plan(), {"changed": True})), \
                patch.object(C.subprocess, "Popen", side_effect=AssertionError("never launch")), \
                patch.object(C, "publish", side_effect=AssertionError("never checkpoint")):
            with self.assertRaisesRegex(C.Blocked, "pins changed"):
                C.launch(args, plan(), {"original": True}, (plan()["runs"][0]["id"], "worker"), [0, 1], C.MIB, sample())

    def test_only_known_owned_pid_identity_can_be_signalled(self):
        identity = {"pid": 123456789, "start_ticks": 1, "boot_id": "fixture"}
        with patch.object(C, "pid_identity", return_value={**identity, "start_ticks": 2}), \
                patch.object(C.os, "kill") as kill:
            C.kill_owned([identity])
            kill.assert_not_called()

    def test_run_never_probes_or_spawns_after_blocked_binding(self):
        with patch.object(C.sys, "platform", "linux"), \
                patch.object(C, "bindings", side_effect=C.Blocked("blocked capability")), \
                patch.object(C, "memory_sample", side_effect=AssertionError("no probes")), \
                patch.object(C.subprocess, "Popen", side_effect=AssertionError("no launch")):
            with self.assertRaisesRegex(C.Blocked, "blocked capability"):
                C.run(argparse.Namespace())

    def test_actual_capability11_block_stops_real_binding_before_any_campaign_side_effect(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            adapter = root / "fixture_adapter.py"
            adapter.write_bytes(b"# never executed\n")
            adapter_sha = C.file_hash(adapter)
            value = plan()
            value["adapter_sha256"] = adapter_sha
            state, out = root / "state", root / "never-created-controller"
            amendment_sha = C.publish(state / "amendment.json", value, exclusive=True)
            cap_sha = C.publish(state / "capability.json", blocked_capability11(amendment_sha), exclusive=True)
            attempt_path = state / "capability.attempt.json"
            attempt_sha = C.publish(attempt_path, {"started": 999, "amendment_sha256": amendment_sha}, exclusive=True)
            args = C.parser().parse_args(["--root", str(root), "--state", str(state), "--out", str(out),
                                          "--adapter", str(adapter), "--adapter-sha", adapter_sha,
                                          "--amendment-sha", amendment_sha, "--capability-sha", cap_sha,
                                          "--allow-inference"])
            with patch.object(C.sys, "platform", "linux"), patch.object(C.time, "time", return_value=1000), \
                    patch.object(C, "load_elastic", side_effect=AssertionError("no resource helper")), \
                    patch.object(C, "memory_sample", side_effect=AssertionError("no probes")), \
                    patch.object(C, "publish", side_effect=AssertionError("no campaign checkpoint")), \
                    patch.object(C.subprocess, "Popen", side_effect=AssertionError("no dispatch or retry")):
                with self.assertRaisesRegex(C.Blocked, "no automatic paid retry"):
                    C.run(args)
            self.assertFalse(out.exists())
            self.assertEqual(C.file_hash(attempt_path), attempt_sha)
            self.assertEqual(C.file_hash(state / "capability.json"), cap_sha)
            self.assertFalse((state / "runs").exists())

    def test_outer_deadline_is_independent_of_memory_probe_and_one_shot(self):
        child = unittest.mock.Mock(pid=12345)
        child.poll.return_value = None
        entry = {"child": child, "timed_out": False, "monotonic_started": 0,
                 "role": "worker", "paths": {"pid.json": Path("/fixture/pid.json")}}
        identities = [{"pid": 12345, "start_ticks": 1, "boot_id": "fixture"}]
        with patch.object(C, "owned_tree", return_value=identities), \
                patch.object(C, "publish") as publish, patch.object(C, "kill_owned") as kill:
            self.assertTrue(C.supervise_deadline(entry, now=1201))
            self.assertFalse(C.supervise_deadline(entry, now=1202))
            self.assertTrue(publish.call_args.kwargs["exclusive"])
            kill.assert_called_once_with(identities)

    def test_fixture_campaign_completes_independent_ids_after_one_worker_failure(self):
        """Exercise scheduling/checkpoint/log plumbing with Python objects, no exec."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            value, pins, calls = plan(), {"fixture": "registered"}, []
            state, out = root / "state", root / "controller"
            args = C.parser().parse_args(["--state", str(state), "--out", str(out),
                                          "--root", str(root), "--amendment-sha", "a" * 64,
                                          "--capability-sha", "b" * 64, "--allow-inference"])
            first_id = value["runs"][0]["id"]
            class FixtureProcess:
                def __init__(self, output):
                    self.pid, self.checks, self.returncode = 123456789, 0, None
                    self.stdout, self.stderr = io.BytesIO(output), io.BytesIO(b"")
                def poll(self):
                    self.checks += 1
                    if self.checks >= 8:
                        self.returncode = 0
                    return self.returncode
            def fixture_popen(argv, **kwargs):
                self.assertEqual(argv[2], "_role")
                start, _ = C.read_json(argv[3])
                self.assertEqual(len(start["cpus"]), 2)
                self.assertEqual(start["pins"], pins)
                run_id, role = start["id"], start["role"]
                C.publish(start["pid_path"], {"cpus": start["cpus"],
                                              "identity": {"pid": 123456789, "start_ticks": 1,
                                                           "boot_id": "fixture"}}, exclusive=True)
                calls.append((run_id, role))
                status = "invalid" if run_id == first_id and role == "worker" else C.SUCCESS[role]
                folder = state / "runs" / run_id
                C.publish(folder / (role + ".attempt.json"), {"fixture": True}, exclusive=True)
                sha = C.publish(folder / (role + ".json"), {"status": status}, exclusive=True)
                result = {"id": run_id, "status": status, "receipt_sha256": sha,
                          "provider_dispatch_attempts": 0, "completed_model_responses": 0}
                return FixtureProcess(json.dumps(result).encode())
            elastic = unittest.mock.Mock()
            elastic.process_rss.return_value = 128 * C.MIB
            with patch.object(C.sys, "platform", "linux"), \
                    patch.object(C, "bindings", return_value=(value, pins)), \
                    patch.object(C, "load_elastic", return_value=elastic), \
                    patch.object(C, "memory_sample", side_effect=lambda _: sample()), \
                    patch.object(C, "pid_identity", return_value={"fixture": True}), \
                    patch.object(C.signal, "signal"), patch.object(C.time, "time", return_value=1000), \
                    patch.object(C.time, "monotonic", return_value=0), patch.object(C.time, "sleep"), \
                    patch.object(C.subprocess, "Popen", side_effect=fixture_popen):
                result = C.run(args)
            self.assertIsNone(result["admission_stop_reason"])
            self.assertEqual(result["workers_candidate_ready"], 8)
            self.assertEqual(result["judges_completed"], 8)
            self.assertFalse(result["all_nine_valid"])
            self.assertNotIn((first_id, "judge"), calls)
            self.assertEqual([run_id for run_id, role in calls if role == "worker"],
                             [row["id"] for row in value["runs"]])
            self.assertEqual(len(calls), 17)
            self.assertEqual(len(set(calls)), 17)
            self.assertLessEqual(result["measured_max_simultaneous_live_role_processes"], 2)


if __name__ == "__main__":
    unittest.main()
