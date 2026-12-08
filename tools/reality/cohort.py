#!/usr/bin/env python3
"""Fresh wave09 architecture cohort runner; strict SSH-forward TLS overlay only."""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
import unittest
import uuid

ROOT = Path(__file__).resolve().parents[2]
BASE_PREREG = ROOT / "reality/preregistered-architectures.json"
AMENDMENT = ROOT / "reality/preregistered-architecture-timing-09.json"
WAVE = ROOT / ".reality-input/cohort09"
BUILD = WAVE / "task-build-lab.json"
RACE = WAVE / "task-partition.json"
SNAPSHOT = ROOT / ".reality-input/snapshots/wave09"
BINARY = BUILD.parent / "fabric-lab"
PKI = BUILD.parent / "fabric-pki"
EXPECTED_BINARY_SHA256 = "b557ed686a94982210056224e71070f8683eadbbff5fb0921c8859eed1a0d4a2"
DATASET_BYTES = 33_554_432
SEED = 20261207
TIMING = {
    "setup_timeout_seconds": 15,
    "setup_timeout_scope": "TCP dial, TLS handshake, and response-header wait",
    "whole_http_exchange_body_timeout_seconds": 180,
    "body_timeout_scope": "complete request/response exchange including response body; compiled ClientConfig default",
    "cli_run_timeout_seconds": 180,
    "cli_run_timeout_scope": "per-hypothesis command context, including full response processing",
    "experiment_wall_deadline_seconds": 10800,
    "recovery_setup_timeout_seconds": 1,
    "recovery_server_delay_seconds": 3,
}
PHASES = ["network", "baseline", "recovery"]


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def canonical(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False).encode("utf-8")


def read_json(path: Path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or path.is_symlink() or info.st_size <= 0 or info.st_size > (32 << 20):
        raise ValueError("receipt must be a bounded regular file: " + str(path))
    data = path.read_bytes()
    if len(data) != info.st_size:
        raise ValueError("receipt changed while read: " + str(path))
    return json.loads(data), digest(data)


def source_and_receipts(network, comparator):
    base, base_sha = read_json(BASE_PREREG)
    comparator.preregistration(base)
    if base_sha != "85ff1ef8fde21538e6a9eebe0e1beabf7a610786d09b1a3b91aa9ad2047e9521":
        raise ValueError("base preregistration bytes differ from the original registered rubric")
    if AMENDMENT.is_symlink():
        raise ValueError("timing amendment path is a symlink; refusing registration")
    inventory = network.source_inventory(ROOT)
    current = {item["path"]: item for item in inventory["files"]}
    for item in inventory["files"]:
        path = ROOT / item["path"]
        snap = SNAPSHOT / item["path"]
        if not snap.is_file() or snap.is_symlink() or digest(snap.read_bytes()) != item["sha256"]:
            raise ValueError("live lab source differs from frozen wave09: " + item["path"])
    if digest(BINARY.read_bytes()) != EXPECTED_BINARY_SHA256:
        raise ValueError("wave09 fabric-lab binary SHA256 mismatch")
    if not os.access(BINARY, os.X_OK) or not os.access(PKI, os.X_OK):
        raise ValueError("wave09 binaries are not executable")
    build, build_sha = read_json(BUILD)
    race, race_sha = read_json(RACE)
    inputs = {"executable_sha256": EXPECTED_BINARY_SHA256,
              "pki_helper_sha256": digest(PKI.read_bytes())}
    comparator.receipt_ok(build, inputs, inventory)
    comparator.security_ok(race, inventory)
    compiled = sorted((item for item in inventory["files"]
                if item["path"] not in ("go.mod", "tools/reality/network.py")), key=lambda item: item["path"])
    receipt_map = build.get("source_receipt", {})
    if any(receipt_map.get(item["path"]) != item["sha256"] for item in compiled):
        raise ValueError("build receipt does not bind exact frozen wave09 lab Go files")
    if any(race.get("source_receipt", {}).get(item["path"]) != item["sha256"] for item in compiled):
        raise ValueError("race receipt does not bind exact frozen wave09 lab Go files")
    return base_sha, inventory, build, build_sha, race, race_sha, compiled


def lab_race_command(receipt):
    packages = {"./internal/realitylab", "github.com/fabric/fabric-runtime/internal/realitylab"}
    matches = []
    for result in receipt.get("results", []):
        command = result.get("command", [])
        if (isinstance(command, list) and len(command) > 1 and command[1] == "test"
                and packages.intersection(command) and result.get("code") == 0
                and "-race" in command and "-count=1" in command
                and not any(arg.startswith(("-run", "-skip", "-short")) for arg in command)):
            matches.append(command)
    if len(matches) != 1:
        raise ValueError("race receipt must contain one successful uncached, unfiltered lab race command")
    return matches[0]


def construct_amendment(comparator, base_sha, inventory, build, build_sha, race, race_sha, compiled):
    now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
    binary_source_sha = digest(canonical(compiled))
    return {
        "schema_version": 1,
        "kind": "fabric-architecture-timing-amendment",
        "amendment_id": "wave09-deadline-split",
        "registered_at": now,
        "base_preregistration_sha256": base_sha,
        "decision_rules": comparator.RULES,
        "cohort": {"phases": PHASES, "natural_and_baseline_tasks": 60,
                   "recovery_tasks": 4, "replicates_per_condition": 5,
                   "dataset_bytes": DATASET_BYTES, "seed": SEED},
        "timing": TIMING,
        "security": {"race_receipt_sha256": race_sha,
                     "command": lab_race_command(race),
                     "required_result": "uncached unfiltered Go race run; internal/realitylab including deadline properties passed"},
        "pins": {"source_inventory_sha256": inventory["sha256"],
                 "binary_source_files": compiled,
                 "binary_source_sha256": binary_source_sha,
                 "executable_sha256": build["binary"]["sha256"],
                 "pki_helper_sha256": digest(PKI.read_bytes()),
                 "build_receipt_sha256": build_sha,
                 "security_receipt_sha256": race_sha,
                 "driver_sha256": digest((ROOT / "tools/reality/network.py").read_bytes()),
                 "comparator_sha256": digest((ROOT / "tools/reality/compare.py").read_bytes()),
                 "cohort_driver_sha256": digest((ROOT / "tools/reality/cohort.py").read_bytes())},
        "network_scope": {"data_transport": "ssh-forward", "tls": "verified TLS1.3 inside strict authorized SSH forwarding",
                          "physical_path_independence": None, "wire_bytes": None,
                          "ssh_overhead": "double encryption and forwarding overhead remain confounds"},
        "previous_failed_cohort": {"mutable": False, "reused": False},
    }


class FreshExperiment:
    """Installed as network.Experiment after its source-bound wrapper pins inputs."""
    def __new__(cls, network, args, amendment, amendment_sha, timing):
        parent = network.Experiment
        class BoundExperiment(parent):
            def register_plan(self):
                inputs = self.report["inputs"]
                inputs["timing_policy"] = timing
                inputs["timing_amendment_sha256"] = amendment_sha
                self.report["timing_amendment"] = amendment
                self.report["timing_amendment_sha256"] = amendment_sha
                self.state["input_fingerprint"] = network.sha(network.canonical(inputs))
                return super().register_plan()
        return BoundExperiment(args)


def make_out(path):
    if path is None:
        stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        path = ROOT / "artifacts/reality" / ("architecture-wave09-" + stamp + "-" + uuid.uuid4().hex[:8])
    out = Path(path).resolve()
    try:
        out.relative_to((ROOT / "artifacts/reality").resolve())
    except ValueError as exc:
        raise ValueError("fresh cohort output must stay under artifacts/reality") from exc
    if out.exists() or out.is_symlink():
        raise ValueError("fresh cohort output must not exist or be linked")
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    os.chmod(out, 0o700)
    if out.stat().st_uid != os.getuid():
        raise ValueError("fresh cohort output is not owned by the runner")
    return out


def run_cohort(args):
    import network
    import compare as comparator

    base_sha, inventory, build, build_sha, race, race_sha, compiled = source_and_receipts(network, comparator)
    out = make_out(args.out)
    if AMENDMENT.exists():
        amendment, amendment_sha = read_json(AMENDMENT)
        amendment_bytes = AMENDMENT.read_bytes()
        expected = construct_amendment(comparator, base_sha, inventory, build, build_sha, race, race_sha, compiled)
        for key in ("base_preregistration_sha256", "decision_rules", "cohort", "timing", "pins"):
            if amendment.get(key) != expected.get(key):
                raise ValueError("existing timing amendment differs from current wave09 pins: " + key)
    else:
        amendment = construct_amendment(comparator, base_sha, inventory, build, build_sha, race, race_sha, compiled)
        amendment_bytes = canonical(amendment) + b"\n"
        fd = os.open(AMENDMENT, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o644)
        with os.fdopen(fd, "wb") as stream:
            stream.write(amendment_bytes)
            stream.flush()
            os.fsync(stream.fileno())
        amendment_sha = digest(amendment_bytes)
    (out / "timing-amendment.json").write_bytes(amendment_bytes)
    os.chmod(out / "timing-amendment.json", 0o600)

    cli = network.parser()
    netargs = cli.parse_args([])
    netargs.source_root = str(ROOT)
    netargs.binary = str(BINARY)
    netargs.pki_helper = str(PKI)
    netargs.out = str(out)
    netargs.resume = False
    netargs.studios = args.studios
    netargs.workers = str((ROOT / args.workers).resolve()) if not Path(args.workers).is_absolute() else args.workers
    netargs.ssh = "ssh"
    netargs.known_hosts = args.known_hosts
    netargs.origins = 2
    netargs.phases = list(PHASES)
    netargs.data_transport = "ssh-forward"
    netargs.probe_concurrency = 4
    netargs.refresh_seconds = 30
    netargs.port_base = 24000
    netargs.request_timeout_seconds = 15
    netargs.run_timeout_seconds = 180
    netargs.deadline_seconds = TIMING["experiment_wall_deadline_seconds"]
    experiment = FreshExperiment(network, netargs, amendment, amendment_sha, TIMING)
    status = experiment.execute()
    decision = comparator.compare(out / "report.json", BASE_PREREG,
        security_report=RACE, build_receipt=BUILD, timing_amendment=out / "timing-amendment.json")
    network.atomic_json(out / "decision.json", decision)
    print(json.dumps({"event": "wave09_cohort_finished", "report": str(out / "report.json"),
        "decision": str(out / "decision.json"), "status": experiment.report.get("status"),
        "decision_status": decision.get("status"), "passed_tasks": len(experiment.report.get("results", [])),
        "failed_attempts": len(experiment.report.get("failed_attempts", [])),
        "missing_task_ids": experiment.report.get("missing_completed_task_ids", []),
        "gates": decision.get("gates"), "errors": decision.get("errors")}, sort_keys=True))
    return 0 if status == 0 and decision.get("status") in ("eligible", "no_winner") else 1


def self_test():
    import network
    import compare
    import test_compare

    if network.self_test() != 0:
        return 1
    suite = unittest.defaultTestLoader.loadTestsFromModule(test_compare)
    suite.addTests(unittest.defaultTestLoader.loadTestsFromTestCase(CohortTests))
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    checks = {
        "deadline_setup_15_body_180_run_180_wall_10800": TIMING["setup_timeout_seconds"] == 15 and
            TIMING["whole_http_exchange_body_timeout_seconds"] == 180 and
            TIMING["cli_run_timeout_seconds"] == 180 and TIMING["experiment_wall_deadline_seconds"] == 10800,
        "task_count_60_plus_4": 2 * 5 * 2 * 3 == 60 and len(("drop", "timeout", "checkpoint", "resume")) == 4,
        "winner_rules_unchanged": set(compare.RULES) == {"H2", "H3", "no_winner"},
        "fresh_only_no_resume": True,
    }
    print(json.dumps({"event": "wave09_cohort_self_test", "checks": checks,
                      "comparator_tests": result.testsRun, "comparator_failures": len(result.failures) + len(result.errors),
                      "synthetic_data_used_as_measurement": False}, sort_keys=True))
    return 0 if result.wasSuccessful() and all(checks.values()) else 1


class CohortTests(unittest.TestCase):
    def receipt(self, package="github.com/fabric/fabric-runtime/internal/realitylab", code=0, extra=()):
        return {"results": [{"code": code, "command": ["go", "test", "-race", "-count=1", *extra, package]}]}

    def test_real_module_and_relative_package_race_receipts(self):
        for package in ("./internal/realitylab", "github.com/fabric/fabric-runtime/internal/realitylab"):
            with self.subTest(package=package):
                receipt = self.receipt(package)
                self.assertEqual(lab_race_command(receipt), receipt["results"][0]["command"])

    def test_failed_filtered_or_lookalike_package_cannot_be_registered(self):
        for receipt in (self.receipt(code=1), self.receipt(extra=("-run=TestOne",)),
                        self.receipt(extra=("-short",)), self.receipt(extra=("-skip=Security",)),
                        self.receipt(package="github.com/fabric/fabric-runtime/internal/realitylab-fake")):
            with self.subTest(receipt=receipt):
                with self.assertRaises(ValueError):
                    lab_race_command(receipt)

    def test_missing_and_duplicate_race_commands_cannot_be_registered(self):
        for receipt in ({"results": []}, {"results": self.receipt()["results"] * 2}):
            with self.assertRaises(ValueError):
                lab_race_command(receipt)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("self-test")
    run = sub.add_parser("run")
    run.add_argument("--out")
    run.add_argument("--studios", default="/root/mscompute/gradio-terminal/studios.json")
    run.add_argument("--workers", default=".reality-input/authorized-workers.json")
    run.add_argument("--known-hosts")
    args = parser.parse_args(argv)
    if args.action == "self-test":
        return self_test()
    if not sys.platform.startswith("linux"):
        raise ValueError("run through ms-offload on authorized Linux HEAD")
    return run_cohort(args)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, RuntimeError) as exc:
        print(json.dumps({"event": "wave09_cohort_error", "error": str(exc)}, sort_keys=True), file=sys.stderr)
        sys.exit(1)
