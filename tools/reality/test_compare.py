"""Offline comparator contract tests; every artifact here is a unit-test fixture.

These constructed counters/timings are NEVER experimental evidence. They are
written only below TemporaryDirectory and test parser/decision boundaries. No
network.py import, subprocess, networking, benchmark, or real sample generation.
Run on the cluster with: python3 -m unittest discover -s tools/reality -p test_compare.py -v
"""
from __future__ import annotations

import contextlib
import copy
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import compare as c


T0 = "2026-12-07T00:00:00Z"
T1 = "2026-12-07T00:00:01Z"
T2 = "2026-12-07T00:00:02Z"
T3 = "2026-12-07T00:00:03Z"
T4 = "2026-12-07T00:00:04Z"
T5 = "2026-12-07T00:00:05Z"


def pid(number):
    return {"pid": number, "start_ticks": 100, "uid": 1000,
            "boot_id": "01234567-0123-4567-89ab-0123456789ab",
            "command_sha256": c.digest(("test-process-%d" % number).encode()),
            "cpu_seconds": .01}


class Fixture:
    """Structurally complete evidence for tests, not a claim of execution."""

    def __init__(self, directory, mode="ssh-forward"):
        self.root = Path(directory)
        (self.root / "tasks").mkdir()
        self.mode = mode
        self.report_path = self.root / "report.json"
        self.security_path = self.root / "security.json"
        self.build_path = self.root / "build.json"
        self.prereg_path = self.root / "preregistered.json"
        self.expected = copy.deepcopy(c.oracle())
        self.tasks = c.planned_tasks(["network", "baseline", "recovery"])
        self.records = {}
        self.prereg = {"schema": 1, "replicates": 5,
                       "conditions": [{"id": h} for h in ("H1", "H2", "H3")],
                       "workloads": [{"id": w, "bytes": c.SIZE} for w in ("full", "query")],
                       "order": "seeded random permutation for each replicate; no dropping slow successful samples",
                       "prune_rule": copy.deepcopy(c.RULES)}
        files = [{"path": name, "bytes": 100, "sha256": c.digest(name.encode())} for name in
                 ("go.mod", "cmd/fabric-lab/main.go", "tools/reality/network.py", "tools/reality/pki.go",
                  "internal/realitylab/run.go", "internal/realitylab/security.go",
                  "internal/realitylab/realitylab_test.go")]
        self.inputs = {"dataset_sha256": self.expected["sha256"],
                       "source_sha256": c.digest(c.canonical(files)),
                       "executable_sha256": c.digest(b"test executable"),
                       "pki_helper_sha256": c.digest(b"test helper"), "reps": 5,
                       "phases": ["network", "baseline", "recovery"], "seed": c.SEED,
                       "data_transport": mode}
        self.report = {"version": 1, "mode": c.MODE, "status": "complete", "data_transport": mode,
                       "started_at": T0, "ended_at": T5, "errors": [], "failed_attempts": [],
                       "missing_completed_task_ids": [], "all_preregistered_tasks_passed": True,
                       "complete_comparison_cohorts": True, "cleanup_complete_for_current_stages": True,
                       "inputs": self.inputs, "source": {"files": files, "sha256": self.inputs["source_sha256"]},
                       "executable": {"sha256": self.inputs["executable_sha256"],
                                      "source_correspondence": "unknown; companion receipt required"},
                       "head_probe": {"host_identity_sha256": "a" * 64, "tailscale_ips": ["100.64.0.1"]},
                       "dataset": {"bytes": c.SIZE, "seed": c.SEED, "sha256": self.expected["sha256"],
                                   "manifest": self.expected["manifest"], "query_oracle": self.expected["query"]},
                       "topologies": [], "results": []}
        self.plan = {"version": 1, "registered_at": T1,
                     "input_fingerprint": c.digest(c.canonical(self.inputs)),
                     "replicates_per_condition": 5, "seed": c.SEED, "data_transport": mode,
                     "tasks": self.tasks}
        self.security = {"hostname": "unit-test-node", "started_at": T0,
                         "command": ["/toolchain/go", "test", "-race", "-count=1", "./internal/realitylab"],
                         "source_receipt": {f["path"]: f["sha256"] for f in files},
                         "result": {"code": 0, "stdout": "ok  example/internal/realitylab  1.000s\n", "stderr": ""}}
        self.build = {"schema": 1, "kind": "fabric-reality-build", "hostname": "unit-test-node",
                      "started_at": T0, "ended_at": T1, "command": ["python3", "build-receipt-producer.py"],
                      "result": {"code": 0}, **{k: self.inputs[k] for k in
                      ("source_sha256", "executable_sha256", "pki_helper_sha256")}}
        topologies = {phase: self.topology(phase) for phase in ("network", "baseline")}
        recoveries = {control: self.topology("recovery", control) for control in ("drop", "timeout", "resume")}
        self.report["topologies"] = list(topologies.values()) + list(recoveries.values())
        for task in self.tasks + c.recovery_tasks():
            control = task.get("control")
            topology = topologies[task["phase"]] if not control else recoveries["resume" if control == "checkpoint" else control]
            self.records[task["id"]] = self.record(task, topology, len(self.records) + 1)
        self.save()

    def topology(self, phase, control=None):
        local = phase == "baseline"
        faults = {"drop_bytes": 32768, "drop_first": 128} if control == "drop" else {"delay": "3s"} if control == "timeout" else {}
        servers, placement = [], []
        for i in range(2):
            identity = ("a" if local else "b" if i == 0 else "c") * 64
            worker = {"key": "HEAD" if local else "remote-%d" % i, "local": local}
            ip = "127.0.0.1" if self.mode == "ssh-forward" else "100.64.0.%d" % (1 if local else i + 2)
            port = 24000 + i
            ssh_peer = None if local else {"ip": "100.64.0.%d" % (i + 2), "port": 2222}
            tls_name = "100.64.0.1" if local else ssh_peer["ip"]
            server_faults = faults if i == 0 else {}
            server = {"worker": worker, "ip": ip, "port": port, "remote_bind": ip,
                      "remote_port": 25000 + i, "origin_host_identity_sha256": identity,
                      "ssh_control_peer": ssh_peer, "tls_server_name": tls_name, "spec": {"faults": server_faults},
                      "readiness": {"endpoint": {"ip": ip, "port": port, "server_name": tls_name}, "status": 200,
                                    "certificate_verified": True, "tls_version": "TLSv1.3",
                                    "tls_server_name": tls_name,
                                    "certificate_der_sha256": "d" * 64, "ended_at": T1},
                      "remote_process_identity": pid(100 + i), "remote_process_live_at_readiness": True}
            if self.mode == "ssh-forward" and not local:
                server["forward"] = {"name": "forward-%s-%d" % (control or phase, i),
                                     "origin_host_identity_sha256": identity, "pid_identity": pid(200 + i),
                                     "observed": {"authenticated": True, "strict_host_key_checking": True,
                                                  "ssh_control_peer": ssh_peer, "expected_remote_host_identity_sha256": identity,
                                                  "local_bind": "127.0.0.1:%d" % port,
                                                  "remote_target": "127.0.0.1:%d" % (25000 + i),
                                                  "pid_identity": pid(200 + i)}}
            servers.append(server)
            placement.append({"worker_key": worker["key"], "ip": ip, "tls_server_name": tls_name, "faults": server_faults,
                              "origin_host_identity_sha256": identity, "ssh_control_peer": ssh_peer})
        topology_id = c.digest(c.canonical({"phase": phase, "placement": placement,
                                           "data_transport": self.mode,
                                           "executable_sha256": self.inputs["executable_sha256"]}))[:24]
        return {"id": topology_id, "phase": phase, "data_transport": self.mode,
                "same_host": local, "physical_path_independence": None, "servers": servers,
                "client": {"host_identity_sha256": "a" * 64},
                "distinct_origin_host_identities": 1 if local else 2, "controlled_faults": faults}

    def request(self, endpoint, operation, down, *, chunk=None, attempt=1, error=None):
        result = {"endpoint": "https://" + endpoint, "remote_address": endpoint,
                  "operation": operation, "attempt": attempt, "status": 200,
                  "certificate_verified": True, "tls_version": 772,
                  "started_at": T2, "ended_at": T3, "elapsed_ns": 100,
                  "request_body_bytes_read_by_transport": 128 if operation in ("query", "query-full") else 0,
                  "response_body_bytes_read": down, "connection_acquisitions": 1,
                  "server_declared_controlled_faults": "{}"}
        if chunk is not None:
            result["chunk"] = chunk
        if error:
            result["error"] = error
        return result

    def record(self, task, topology, index):
        h, w, control = task["hypothesis"], task["workload"], task.get("control")
        checkpoint, resume = control == "checkpoint", control == "resume"
        endpoints = [{"ip": s["ip"], "port": s["port"], "server_name": s["tls_server_name"]} for s in topology["servers"]]
        addresses = [c.endpoint(e, self.mode) for e in endpoints]
        requests = [self.request(a, "manifest", 5000) for a in addresses]
        if h == "H2":
            indices = range(8) if checkpoint else range(8, 128) if resume else range(128)
            if control in ("drop", "timeout"):
                requests.append(self.request(addresses[0], "chunk", 32768 if control == "drop" else 0,
                                             chunk=0, error="partial body read" if control == "drop" else "context deadline exceeded"))
            requests.extend(self.request(addresses[i % 2], "chunk", c.CHUNK, chunk=i,
                                         attempt=2 if i == 0 and control in ("drop", "timeout") else 1) for i in indices)
        else:
            operation = "query" if h == "H3" and w == "query" else "query-full" if h == "H3" else "object"
            requests.append(self.request(addresses[0], operation, 500 if operation == "query" else c.SIZE))
        down = sum(r["response_body_bytes_read"] for r in requests)
        up = sum(r["request_body_bytes_read_by_transport"] for r in requests)
        data_bytes = sum(r["response_body_bytes_read"] for r in requests if r["operation"] in ("object", "chunk", "query-full"))
        result = {"mode": "prototype", "hypothesis": h, "workload": w, "correct": not checkpoint,
                  "started_at": T2, "ended_at": T3, "elapsed_ns": 8_000_000_000 if h in ("H2", "H3") else 10_000_000_000,
                  "manifest": self.expected["manifest"], "data_sha256": self.expected["sha256"],
                  "endpoints": [{"endpoint": "https://" + a, "eligible": True} for a in addresses],
                   "requests": requests, "bytes": {"provenance": c.BODY_PROVENANCE,
                                                 "response_body_bytes_read": down, "request_body_bytes_read_by_transport": up},
                  "data_response_body_bytes": data_bytes, "retries": 1 if control in ("drop", "timeout") else 0,
                  "http_transport_connection_reacquisitions": 0, "resumed_chunks": 8 if resume else 0,
                  "newly_verified_chunks": 8 if checkpoint else 120 if resume else 128 if h == "H2" else 0,
                  "peak_concurrent_chunk_requests": 4 if h == "H2" else 0,
                  "chunk_buffer_budget_bytes": 4 * (c.CHUNK + 65536) if h == "H2" else 0}
        if w == "query":
            result["query"] = copy.deepcopy(self.expected["query"])
        if checkpoint:
            result["error"] = "prototype stopped at a verified chunk checkpoint"
        reference = {"event": "independent_local_reference", "object_sha256": self.expected["sha256"],
                     "query": copy.deepcopy(self.expected["query"]) if w == "query" else None,
                     "elapsed_ns": 100, "included_in_hypothesis_timing": False}
        events = [reference, {"event": "run", "mode": "prototype", "pid": 1000 + index,
                              "seed": task["seed"], "replicate": 1, "ordinal": 1,
                              "randomized_order": [h], "result": result}]
        if checkpoint:
            events.append({"event": "fatal", "mode": "prototype", "error": c.CHECKPOINT_FATAL})
        stdout = "\n".join(json.dumps(event, separators=(",", ":")) for event in events) + "\n"
        attempt = "%016x" % index
        cache = {"completed_chunks": 8 if checkpoint else 128, "writer_lock_exists": False,
                 "object_sha256": self.expected["sha256"], "resume_manifest_sha256": "e" * 64} if h == "H2" else None
        record = {"version": 1, "task": copy.deepcopy(task), "attempt_id": attempt,
                  "process_name": "client-" + attempt, "topology_id": topology["id"],
                  "data_transport": self.mode, "passed": True, "validation_errors": [],
                  "orchestrator_started_at": T4 if resume else T2, "orchestrator_ended_at": T5 if resume else T3,
                  "expected_checkpoint_exit": checkpoint, "endpoints": endpoints,
                  "tls_server_names": [e["server_name"] for e in endpoints],
                  "cache_name": "shared-checkpoint" if checkpoint or resume else "client-" + attempt + "-cache",
                  "events": events, "result": result,
                  "raw": {"name": "client-" + attempt, "pid": pid(1000 + index),
                          "stdout": stdout, "stderr": "", "watchdog.log": "",
                          "raw_streams": {}, "exit": {"returncode": 1 if checkpoint else 0,
                                                       "termination_reason": None, "started_at": T2, "ended_at": T3,
                                                       "pid_identity": pid(1000 + index), "cache": cache,
                                                       "full_artifact": {"bytes": c.SIZE, "sha256": self.expected["sha256"]}
                                                       if w == "full" and not checkpoint else None}},
                  "data_path_observations_before_timed_run": []}
        for server in topology["servers"]:
            if server.get("forward"):
                record["data_path_observations_before_timed_run"].append({
                    "observed_at": T1, "forward_name": server["forward"]["name"],
                    "pid_identity": server["forward"]["pid_identity"],
                    "ssh_control_peer": server["ssh_control_peer"],
                    "origin_host_identity_sha256": server["origin_host_identity_sha256"],
                    "remote_server_process_identity": server["remote_process_identity"]})
        self.refresh_raw(record)
        return record

    @staticmethod
    def refresh_raw(record):
        record["events"][1]["result"] = record["result"]
        record["raw"]["stdout"] = "\n".join(json.dumps(event, separators=(",", ":")) for event in record["events"]) + "\n"
        for key in ("stdout", "stderr", "watchdog.log"):
            encoded = record["raw"][key].encode()
            record["raw"]["raw_streams"][key] = {"captured_bytes": len(encoded), "captured_sha256": c.digest(encoded), "truncated": False}

    def write(self, file, value):
        data = c.canonical(value) + b"\n"
        file.write_bytes(data)
        return c.digest(data)

    def save(self):
        self.report["preregistration_sha256"] = self.write(self.root / "plan.json", self.plan)
        self.report["results"] = []
        for task_id, record in self.records.items():
            relative = "tasks/" + task_id + "-" + record["attempt_id"] + ".json"
            checksum = self.write(self.root / relative, record)
            self.report["results"].append({"task_id": task_id, "file": relative, "sha256": checksum,
                                           "passed": record["passed"], "attempt_id": record["attempt_id"],
                                           "topology_id": record["topology_id"]})
        self.write(self.report_path, self.report)
        self.write(self.prereg_path, self.prereg)
        self.write(self.security_path, self.security)
        self.write(self.build_path, self.build)

    def compare(self, **kwargs):
        return c.compare(self.report_path, self.prereg_path,
                         security_report=kwargs.get("security_report", self.security_path),
                         build_receipt=kwargs.get("build_receipt", self.build_path))


class ComparisonTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.f = Fixture(self.temp.name)

    def blocked(self, result):
        self.assertEqual(result["status"], "blocked", result.get("errors"))
        self.assertEqual(result["selected"], {"full": "H1", "query": "H1"})
        self.assertEqual(result["winners"], [])
        self.assertTrue(result["preserve_H1"])
        self.assertFalse(result["H1_verified"])

    def test_complete_contract_and_scope_are_deterministic_without_changing_inputs(self):
        before = {p: p.read_bytes() for p in self.f.root.rglob("*") if p.is_file()}
        first, second = self.f.compare(), self.f.compare()
        self.assertEqual(first, second)
        self.assertEqual(first["status"], "eligible", first["errors"])
        self.assertTrue(all(first["gates"].values()), first["errors"])
        self.assertEqual(first["winners"], ["H2", "H3"])
        self.assertEqual(len(first["cohorts"]), 12)
        self.assertEqual({d["phase"]: d["scope"] for d in first["decisions"]},
                         {"network": "remote-ssh-forward", "baseline": "local-single-host"})
        self.assertEqual(before, {p: p.read_bytes() for p in self.f.root.rglob("*") if p.is_file()})

    def test_exact_integer_threshold_boundaries_without_float_rounding(self):
        sample = lambda ns, body: [{"replicate": r, "elapsed_ns": ns, "response_body_bytes": body} for r in range(1, 6)]
        args = [sample(100, 1000), sample(87, 1100), sample(200, 2000), sample(200, 200)]
        result = c.threshold_decision(*args)
        self.assertTrue(result["H2"]["thresholds_pass"])
        self.assertTrue(result["H3"]["thresholds_pass"])
        for index, field, change in ((1, "elapsed_ns", 1), (1, "response_body_bytes", 1),
                                     (3, "elapsed_ns", 1), (3, "response_body_bytes", 1)):
            changed = copy.deepcopy(args)
            for row in changed[index]:
                row[field] += change
            self.assertFalse(c.threshold_decision(*changed)["H2" if index == 1 else "H3"]["thresholds_pass"])

    def test_all_five_samples_retained_including_slow_success(self):
        target = self.f.records["network-full-r05-H2"]
        target["result"]["elapsed_ns"] = 100_000_000_000
        self.f.refresh_raw(target); self.f.save()
        result = self.f.compare()
        cohort = next(row for row in result["cohorts"] if row["phase"] == "network" and row["workload"] == "full" and row["hypothesis"] == "H2")
        self.assertEqual(len(cohort["samples"]), 5)
        self.assertEqual(cohort["samples"][-1]["elapsed_ns"], 100_000_000_000)
        self.assertEqual(result["status"], "eligible", result["errors"])

    def test_body_limit_cannot_hide_one_outlier_behind_median(self):
        rows = lambda body: [{"replicate": r, "elapsed_ns": 100, "response_body_bytes": body} for r in range(1, 6)]
        h1, h2, h3 = rows(1000), rows(1000), rows(100)
        h2[-1]["response_body_bytes"] = 1101
        result = c.threshold_decision(h1, h2, h1, h3)
        self.assertFalse(result["H2"]["body_pass"])

    def test_no_winner_retains_H1_with_verified_complete_evidence(self):
        for record in self.f.records.values():
            if record["task"]["phase"] == "network" and record["task"]["hypothesis"] in ("H2", "H3"):
                record["result"]["elapsed_ns"] = 20_000_000_000
                self.f.refresh_raw(record)
        self.f.save()
        result = self.f.compare()
        self.assertEqual(result["status"], "no_winner", result["errors"])
        self.assertEqual(result["winners"], [])
        self.assertTrue(result["H1_verified"])
        self.assertEqual(result["selected"], {"full": "H1", "query": "H1"})

    def test_local_control_cannot_replace_slower_remote_pipeline(self):
        for record in self.f.records.values():
            if record["task"]["phase"] == "baseline":
                record["result"]["elapsed_ns"] = 1
                self.f.refresh_raw(record)
        self.f.save()
        result = self.f.compare()
        network = next(d for d in result["decisions"] if d["phase"] == "network")
        self.assertEqual(network["hypotheses"]["H3"]["local_pipeline_median_elapsed_ns"], 10_000_000_000)
        self.assertIn("H3", result["winners"])

    def test_preregistration_cannot_relax_threshold_or_replication(self):
        original = copy.deepcopy(self.f.prereg)
        for edit in (lambda v: v.update(replicates=4), lambda v: v["prune_rule"].update(H2=c.RULES["H2"].replace("0.87", "0.99")),
                     lambda v: v["workloads"][0].update(bytes=1)):
            value = copy.deepcopy(original); edit(value)
            self.f.write(self.f.prereg_path, value)
            self.blocked(self.f.compare())

    def test_missing_malformed_duplicate_keys_nonfinite_and_synthetic_reports(self):
        original = self.f.report_path.read_bytes()
        for data in (b"{}", b"[]", b"not json", b'{"a":1,"a":2}', b'{"a":NaN}', b'{"fake":true}', b'{"mode":"synthetic benchmark"}'):
            self.f.report_path.write_bytes(data)
            self.blocked(self.f.compare())
        self.f.report_path.write_bytes(original)
        self.f.report_path.unlink()
        self.blocked(self.f.compare())

    def test_missing_and_failed_security_or_unknown_build_provenance_block_winners(self):
        self.blocked(self.f.compare(security_report=None))
        self.blocked(self.f.compare(build_receipt=None))
        for edit in (lambda f: f.security["result"].update(code=1),
                     lambda f: f.security["command"].extend(["-run", "TestTLS"]),
                     lambda f: f.security["command"].extend(["-args", "-test.run=TestTLS"]),
                     lambda f: f.security["command"].extend(["-exec=/bin/true"]),
                     lambda f: f.security["source_receipt"].pop("internal/realitylab/security.go"),
                     lambda f: f.security["result"].update(stdout="ok example/internal/realitylab (cached)\n"),
                     lambda f: f.build.update(executable_sha256="f" * 64)):
            original_security, original_build = copy.deepcopy(self.f.security), copy.deepcopy(self.f.build)
            edit(self.f); self.f.save(); self.blocked(self.f.compare())
            self.f.security, self.f.build = original_security, original_build

    def test_missing_replication_or_any_recovery_control_is_not_filled_in(self):
        for task_id in ("network-query-r05-H3", "baseline-full-r02-H3", "recovery-drop-H2", "recovery-checkpoint-H2"):
            record = self.f.records.pop(task_id)
            self.f.save()
            result = self.f.compare()
            self.blocked(result)
            self.assertTrue(any(task_id in e["reason"] for e in result["errors"]))
            self.f.records[task_id] = record

    def test_corrupt_raw_checksum_cannot_be_overridden_by_summary(self):
        self.f.report["scorecard"] = [{"complete_five_replicates": True, "median": .001}]
        self.f.save()
        raw = self.f.root / self.f.report["results"][0]["file"]
        raw.write_bytes(raw.read_bytes() + b" ")
        self.blocked(self.f.compare())

    def test_duplicate_attempt_and_unindexed_task_are_failed_not_selected_away(self):
        self.f.report["results"].append(copy.deepcopy(self.f.report["results"][0]))
        self.f.write(self.f.report_path, self.f.report)
        self.blocked(self.f.compare())
        self.f.save()
        self.f.write(self.f.root / "tasks/hidden-retry.json", next(iter(self.f.records.values())))
        self.blocked(self.f.compare())

    def test_natural_chunk_retry_or_failed_tls_or_wrong_workload_blocks(self):
        task_id = "network-full-r01-H2"
        original = copy.deepcopy(self.f.records[task_id])
        for edit in (lambda r: r["result"].update(retries=1),
                     lambda r: r["result"]["requests"][-1].update(attempt=2),
                     lambda r: r["result"]["requests"][-1].update(certificate_verified=False),
                     lambda r: r["result"].update(workload="query"),
                     lambda r: r["result"]["requests"][-1].update(operation="query"),
                     lambda r: r["result"]["requests"][-1].update(server_declared_controlled_faults='{"corrupt_chunk":0}'),
                     lambda r: r["result"]["bytes"].update(response_body_bytes_read=0),
                     lambda r: r["result"].update(elapsed_ns=True),
                     lambda r: r["raw"]["exit"].update(returncode=1)):
            record = copy.deepcopy(original); edit(record); self.f.refresh_raw(record)
            self.f.records[task_id] = record; self.f.save(); self.blocked(self.f.compare())
        self.f.records[task_id] = original

    def test_full_transfer_cannot_masquerade_as_query_savings(self):
        record = self.f.records["network-query-r01-H3"]
        record["result"]["requests"][-1]["operation"] = "query-full"
        record["result"]["data_response_body_bytes"] = 500
        self.f.refresh_raw(record); self.f.save()
        self.blocked(self.f.compare())

    def test_exact_query_oracle_tampering_and_raw_copy_mismatch_fail(self):
        record = self.f.records["network-query-r01-H3"]
        record["result"]["query"]["value"]["sum"] += 1
        self.f.refresh_raw(record); self.f.save()
        self.blocked(self.f.compare())
        record["result"]["query"] = copy.deepcopy(self.f.expected["query"])
        self.f.refresh_raw(record)
        record["result"]["elapsed_ns"] += 1
        self.f.save()
        self.blocked(self.f.compare())

    def test_forward_loopback_does_not_prove_remote_origin_by_itself(self):
        topology = self.f.report["topologies"][0]
        topology["servers"][0]["origin_host_identity_sha256"] = "a" * 64
        self.f.save()
        self.blocked(self.f.compare())

    def test_explicit_synthetic_fixture_anywhere_never_becomes_measured_evidence(self):
        self.f.report["synthetic"] = True
        self.f.save()
        self.blocked(self.f.compare())
        self.f.report.pop("synthetic")
        record = self.f.records["network-full-r01-H1"]
        record["raw"]["fixture"] = "fabricated counters"
        self.f.save()
        self.blocked(self.f.compare())

    def test_recovery_retry_and_checkpoint_are_required_separately_from_natural_samples(self):
        record = self.f.records["recovery-drop-H2"]
        record["result"]["retries"] = 0
        self.f.refresh_raw(record); self.f.save()
        self.blocked(self.f.compare())

    def test_checkpoint_fatal_is_required_and_normal_fatal_is_rejected(self):
        checkpoint = self.f.records["recovery-checkpoint-H2"]
        fatal = checkpoint["events"].pop()
        self.f.refresh_raw(checkpoint); self.f.save()
        self.blocked(self.f.compare())
        checkpoint["events"].append(fatal)
        self.f.refresh_raw(checkpoint)
        natural = self.f.records["network-full-r01-H1"]
        natural["events"].append(copy.deepcopy(fatal))
        self.f.refresh_raw(natural); self.f.save()
        self.blocked(self.f.compare())

    def test_run_process_seed_order_and_application_provenance_must_match(self):
        task_id = "network-query-r01-H3"
        original = copy.deepcopy(self.f.records[task_id])
        for edit in (lambda r: r["events"][1].update(pid=1),
                     lambda r: r["events"][1].update(seed=0),
                     lambda r: r["events"][1].update(randomized_order=["H1"]),
                     lambda r: r["result"]["bytes"].update(provenance="synthetic fake application counts"),
                     lambda r: r["result"]["bytes"].update(tls_wire_bytes=1),
                     lambda r: r["endpoints"][0].update(server_name="127.0.0.1")):
            record = copy.deepcopy(original); edit(record)
            self.f.refresh_raw(record); self.f.records[task_id] = record; self.f.save()
            self.blocked(self.f.compare())

    def test_process_cpu_growth_is_not_a_process_identity_change(self):
        record = self.f.records["network-full-r01-H1"]
        record["raw"]["exit"]["pid_identity"]["cpu_seconds"] = 2.5
        record["data_path_observations_before_timed_run"][0]["pid_identity"] = copy.deepcopy(
            record["data_path_observations_before_timed_run"][0]["pid_identity"])
        record["data_path_observations_before_timed_run"][0]["pid_identity"]["cpu_seconds"] = 3.5
        self.f.save()
        result = self.f.compare()
        self.assertEqual(result["status"], "eligible", result["errors"])

    def test_malformed_nested_data_fails_closed_without_inventing_samples(self):
        for key in ("topologies", "results", "source", "dataset", "inputs"):
            original = self.f.report[key]
            self.f.report[key] = None
            self.f.write(self.f.report_path, self.f.report)
            self.blocked(self.f.compare())
            self.f.report[key] = original

    def test_raw_path_traversal_and_truncated_stream_fail_closed(self):
        original = copy.deepcopy(self.f.report["results"][0])
        self.f.report["results"][0]["file"] = "tasks/../report.json"
        self.f.write(self.f.report_path, self.f.report)
        self.blocked(self.f.compare())
        self.f.report["results"][0] = original
        record = next(iter(self.f.records.values()))
        record["raw"]["raw_streams"]["stdout"]["truncated"] = True
        self.f.save()
        self.blocked(self.f.compare())

    def test_cli_missing_input_emits_blocked_JSON_and_nonzero_without_samples(self):
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            status = c.main([str(self.f.root / "missing.json"), "--preregistered", str(self.f.prereg_path)])
        self.assertEqual(status, 1)
        result = json.loads(stdout.getvalue())
        self.blocked(result)
        self.assertEqual(result["cohorts"], [])


class DirectTransportTests(unittest.TestCase):
    def test_direct_remote_and_local_baseline_are_separate_scopes(self):
        with tempfile.TemporaryDirectory() as temporary:
            fixture = Fixture(temporary, "direct")
            result = fixture.compare()
            self.assertEqual(result["status"], "eligible", result["errors"])
            self.assertEqual({d["phase"]: d["scope"] for d in result["decisions"]},
                             {"network": "remote-tailscale-tls", "baseline": "local-single-host"})



class TimingAmendmentTests(unittest.TestCase):
    """Versioned timing registration fixtures, never experimental evidence."""
    def setUp(self):
        self.source_files = [{"path": p, "bytes": 100, "sha256": c.digest(p.encode())} for p in
            ("go.mod", "cmd/fabric-lab/main.go", "tools/reality/network.py", "tools/reality/pki.go", "internal/realitylab/client.go")]
        self.source = {"files": self.source_files, "sha256": c.digest(c.canonical(self.source_files))}
        self.hashes = {f["path"]: f["sha256"] for f in self.source_files}
        for name in c.CURRENT_SNAPSHOT_EXTRA:
            self.hashes.setdefault(name, c.digest(name.encode()))
        self.base, self.build, self.race = self.hashes["reality/preregistered-architectures.json"], "b" * 64, "c" * 64
        compiled = sorted((f for f in self.source_files if f["path"] not in ("go.mod", "tools/reality/network.py")), key=lambda f: f["path"])
        files = sorted(({"path": name, "bytes": 100, "sha256": checksum} for name, checksum in self.hashes.items()), key=lambda f: f["path"])
        self.defaults = {"RequestTimeout": {"seconds": 15}, "BodyTimeout": {"seconds": 180},
            "ChunkTimeout": {"seconds": 15}, "ChunkTimeoutCLI": {"seconds": 15},
            "SetupTimeout": {"configured_zero_seconds": 0, "inherits": "RequestTimeout", "effective_default_seconds": 15}}
        self.value = {"schema_version": 1, "kind": "fabric-architecture-timing-amendment",
            "amendment_id": c.CURRENT_AMENDMENT_ID, "registered_at": T0, "base_preregistration_sha256": self.base,
            "decision_rules": copy.deepcopy(c.RULES),
            "cohort": {"phases": ["network", "baseline", "recovery"], "natural_and_baseline_tasks": 60, "recovery_tasks": 4,
                       "replicates_per_condition": 5, "dataset_bytes": c.SIZE, "seed": c.SEED},
            "timing": copy.deepcopy(c.CURRENT_TIMING), "compiled_client_defaults": copy.deepcopy(self.defaults),
            "snapshot": {"path": "/unit-test-snapshot", "files": files, "sha256": c.digest(c.canonical(files))},
            "network_scope": copy.deepcopy(c.CURRENT_NETWORK_SCOPE), "previous_failed_cohort": {"mutable": False, "reused": False},
            "security": {"race_receipt_sha256": self.race, "command": ["go", "test", "-race", "-p", "2", "-count=1", "./internal/realitylab", "./cmd/fabric-lab"],
                         "required_result": "uncached unfiltered Go race run; internal/realitylab including deadline properties passed"},
            "pins": {"base_preregistration_sha256": self.base, "source_inventory_sha256": self.source["sha256"],
                "binary_source_files": compiled, "binary_source_sha256": c.digest(c.canonical(compiled)),
                "executable_sha256": "d" * 64, "pki_helper_sha256": "e" * 64,
                "build_receipt_sha256": self.build, "security_receipt_sha256": self.race,
                "driver_sha256": self.hashes["tools/reality/network.py"], "comparator_sha256": self.hashes["tools/reality/compare.py"],
                "cohort_driver_sha256": self.hashes["tools/reality/cohort.py"], "current_cohort_driver_sha256": self.hashes["tools/reality/cohort_current.py"],
                "decision_rules_sha256": c.digest(c.canonical(c.RULES)), "snapshot_sha256": c.digest(c.canonical(files))}}
        self.report = {"started_at": T1, "data_transport": "ssh-forward", "source": self.source,
            "inputs": {"request_timeout_seconds": 15, "chunk_timeout_seconds": 15, "run_timeout_seconds": 180, "executable_sha256": "d" * 64, "pki_helper_sha256": "e" * 64}}
        self.plan = {"registered_at": T2}
        self.addCleanup(mock.patch.stopall)
        mock.patch.object(c, "_safe_source_file_sha", side_effect=lambda name: self.hashes[name]).start()
        mock.patch.object(c, "compiled_client_timeout_defaults", side_effect=lambda source, **kw:
            {k: v for k, v in self.defaults.items() if kw.get("include_chunk", True) or k not in ("ChunkTimeout", "ChunkTimeoutCLI")}).start()

    def validate(self, value=None):
        value = self.value if value is None else value
        checksum = c.digest(c.canonical(value))
        self.report["timing_amendment_sha256"] = checksum
        self.report["inputs"].update(timing_amendment_sha256=checksum, timing_policy=copy.deepcopy(value["timing"]))
        c.timing_amendment_ok(value, checksum, self.report, self.plan, self.base, self.build, self.race)

    def legacy(self):
        value = copy.deepcopy(self.value)
        value["amendment_id"], value["timing"] = "wave09-deadline-split", copy.deepcopy(c.WAVE09_TIMING)
        for key in ("compiled_client_defaults", "snapshot"):
            value.pop(key)
        for key in ("current_cohort_driver_sha256", "decision_rules_sha256", "snapshot_sha256"):
            value["pins"].pop(key)
        return value

    def test_historical09_exact_contract_still_accepted(self):
        self.validate(self.legacy())

    def test_current_chunk15_preserves_setup15_request1_body180(self):
        self.assertEqual(self.value["timing"]["recovery_setup_timeout_seconds"], 15)
        self.assertEqual(self.value["timing"]["recovery_request_timeout_seconds"], 1)
        self.assertEqual(self.value["timing"]["recovery_body_timeout_seconds"], 180)
        self.validate()

    def wave11(self):
        value = copy.deepcopy(self.value)
        value["amendment_id"], value["timing"] = c.WAVE11_AMENDMENT_ID, copy.deepcopy(c.WAVE11_TIMING)
        for key in ("ChunkTimeout", "ChunkTimeoutCLI"):
            value["compiled_client_defaults"].pop(key)
        files = [f for f in value["snapshot"]["files"] if f["path"] != "tools/reality/test_network_setup_timeout.py"]
        value["snapshot"].update(files=files, sha256=c.digest(c.canonical(files)))
        value["pins"]["snapshot_sha256"] = value["snapshot"]["sha256"]
        return value

    def test_historical_wave11_without_chunk_budget_remains_accepted(self):
        self.report["inputs"].pop("chunk_timeout_seconds")
        self.validate(self.wave11())

    def test_current_budget_must_be_present_in_input_fingerprint(self):
        for invalid in (None, True, 14, 180):
            self.report["inputs"]["chunk_timeout_seconds"] = invalid
            with self.subTest(invalid=invalid), self.assertRaises(c.Invalid):
                self.validate()

    def test_wave11_cannot_be_relabelled_as_explicit_chunk_budget(self):
        value = self.wave11()
        value["amendment_id"] = c.CURRENT_AMENDMENT_ID
        with self.assertRaises(c.Invalid):
            self.validate(value)

    def test_cross_version_timing_cannot_be_relabelled(self):
        for value in (self.legacy(), copy.deepcopy(self.value)):
            value["amendment_id"] = c.CURRENT_AMENDMENT_ID if value["amendment_id"] == "wave09-deadline-split" else "wave09-deadline-split"
            with self.assertRaises(c.Invalid):
                self.validate(value)

    def test_late_registration_or_reversed_plan_is_rejected(self):
        self.value["registered_at"] = T3
        with self.assertRaises(c.Invalid):
            self.validate()
        self.value["registered_at"] = T0
        self.plan["registered_at"] = T0
        with self.assertRaises(c.Invalid):
            self.validate()

    def test_unknown_wave11_fields_fail_at_each_typed_boundary(self):
        for key in (None, "timing", "cohort", "pins", "snapshot", "security", "network_scope", "compiled_client_defaults"):
            value = copy.deepcopy(self.value)
            (value if key is None else value[key])["unknown"] = True
            with self.subTest(key=key), self.assertRaises(c.Invalid):
                self.validate(value)

    def test_budget_defaults_source_receipt_and_winner_rule_changes_fail(self):
        for edit in (lambda v: v["timing"].update(experiment_wall_deadline_seconds=10801),
                     lambda v: v["timing"].update(recovery_request_timeout_seconds=15),
                     lambda v: v["timing"].update(recovery_body_timeout_seconds=1),
                     lambda v: v["timing"].update(chunk_attempt_timeout_seconds=180),
                     lambda v: v["compiled_client_defaults"]["ChunkTimeout"].update(seconds=180),
                     lambda v: v["compiled_client_defaults"]["ChunkTimeoutCLI"].update(seconds=180),
                     lambda v: v["compiled_client_defaults"]["RequestTimeout"].update(seconds=180),
                     lambda v: v["compiled_client_defaults"]["SetupTimeout"].update(configured_zero_seconds=15),
                     lambda v: v["pins"].update(security_receipt_sha256="f" * 64),
                     lambda v: v["pins"].update(current_cohort_driver_sha256="f" * 64),
                     lambda v: v["pins"].update(binary_source_files=v["pins"]["binary_source_files"][:-1]),
                     lambda v: v["cohort"].update(recovery_tasks=3),
                     lambda v: v["decision_rules"].update(H2="accept any speed")):
            value = copy.deepcopy(self.value)
            edit(value)
            with self.assertRaises(c.Invalid):
                self.validate(value)


class ChunkCommandContractTests(unittest.TestCase):
    """Receipt fixtures exercise enforcement only; no transport or cohort runs."""
    def fixture(self, control=None, hypothesis="H2", workload="full"):
        task = {"control": control, "hypothesis": hypothesis, "workload": workload, "seed": 20261207}
        timing = {"request_timeout": "1s" if control == "timeout" else "15s", "chunk_timeout": "15s"}
        if control == "timeout":
            timing["setup_timeout"] = "15s"
        argv = ["/owned/fabric-lab", "run", "--chunk-timeout", "15s", "--request-timeout", timing["request_timeout"],
                "--run-timeout", "180s", "--attempts", "3", "--concurrency", "4",
                "--hypothesis", hypothesis, "--workload", workload, "--seed", str(task["seed"])]
        if control == "timeout":
            argv += ["--setup-timeout", "15s"]
        record = {"client_timeout_spec": timing, "client_timeout_sha256": c.digest(c.canonical(timing)),
                  "raw": {"spec": copy.deepcopy(timing), "command": {"argv": argv}, "pid": {}}}
        self.rehash(record)
        return record, task

    def rehash(self, record):
        checksum = c.digest(b"\0".join(a.encode() for a in record["raw"]["command"]["argv"]) + b"\0")
        record["raw"]["command"]["sha256"] = checksum
        record["raw"]["pid"]["command_sha256"] = checksum

    def test_all_natural_and_recovery_commands_keep_explicit_chunk15(self):
        for control in (None, "drop", "timeout", "checkpoint", "resume"):
            for hypothesis in ("H1", "H2", "H3") if control is None else ("H2",):
                for workload in ("full", "query") if control is None else ("full",):
                    with self.subTest(control=control, hypothesis=hypothesis, workload=workload):
                        record, task = self.fixture(control, hypothesis, workload)
                        c.check_chunk_command(record, task, 15)

    def test_omitted_changed_duplicate_or_equals_budget_rejected_even_with_fresh_hashes(self):
        for control in (None, "timeout"):
            for replacement in ([], ["--chunk-timeout", "180s"], ["--chunk-timeout", "15s", "--chunk-timeout", "15s"],
                                ["--chunk-timeout=15s"], ["--chunk-timeout", "15s", "--chunk-timeout=180s"]):
                record, task = self.fixture(control)
                record["raw"]["command"]["argv"][2:4] = replacement
                self.rehash(record)
                with self.subTest(control=control, replacement=replacement), self.assertRaises(c.Invalid):
                    c.check_chunk_command(record, task, 15)

    def test_phase_budget_or_task_fingerprint_or_observed_command_drift_is_rejected(self):
        for edit in (lambda r: r["client_timeout_spec"].update(chunk_timeout="180s"),
                     lambda r: r.update(client_timeout_sha256="0" * 64),
                     lambda r: r["raw"]["spec"].update(chunk_timeout="180s"),
                     lambda r: r["raw"]["spec"].update(setup_timeout="1s"),
                     lambda r: r["raw"]["pid"].update(command_sha256="0" * 64),
                     lambda r: r["raw"]["command"].update(sha256="0" * 64)):
            record, task = self.fixture("timeout")
            edit(record)
            with self.assertRaises(c.Invalid):
                c.check_chunk_command(record, task, 15)
        for flag, wrong in (("--request-timeout", "15s"), ("--setup-timeout", "1s"), ("--run-timeout", "15s")):
            record, task = self.fixture("timeout")
            argv = record["raw"]["command"]["argv"]
            argv[argv.index(flag) + 1] = wrong
            self.rehash(record)
            with self.subTest(flag=flag), self.assertRaises(c.Invalid):
                c.check_chunk_command(record, task, 15)


if __name__ == "__main__":
    unittest.main()
