#!/usr/bin/env python3
"""Resume one frozen cohort durably; retain failed attempts and its original deadline."""
from __future__ import annotations

import argparse
import copy
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import time

import cohort
import network
import compare


def require(condition, message):
    if not condition:
        raise ValueError(message)


def load(path):
    value, digest = cohort.read_json(path)
    return value, digest


def remaining_seconds(started_at, budget, now=None):
    started = dt.datetime.fromisoformat(started_at.replace("Z", "+00:00"))
    require(started.tzinfo is not None, "original start must include a timezone")
    now = now or dt.datetime.now(dt.timezone.utc)
    elapsed = (now - started).total_seconds()
    require(elapsed >= 0, "clock moved before original start")
    remaining = budget - elapsed
    require(remaining > 0, "original experiment wall deadline expired")
    return remaining


def validate(out):
    out = Path(out).absolute()
    require(out.resolve() == out, "cohort directory must not contain links")
    require(out.parent == cohort.ROOT / "artifacts/reality", "unexpected cohort parent")
    require(out.is_dir() and out.stat().st_uid == os.getuid(), "cohort ownership mismatch")
    report, report_sha = load(out / "report.json")
    state, checkpoint_sha = load(out / "checkpoint.json")
    plan, plan_sha = load(out / "plan.json")
    amendment, amendment_sha = load(out / "timing-amendment.json")
    require(state["version"] == network.VERSION, "checkpoint version mismatch")
    require(report["owner"] == state["owner"], "report/checkpoint owner mismatch")
    require(state["plan_sha256"] == plan_sha == report["preregistration_sha256"], "plan drift")
    require(report["timing_amendment_sha256"] == amendment_sha, "amendment drift")
    require(report["inputs"]["timing_amendment_sha256"] == amendment_sha, "input amendment drift")
    require(report["inputs"]["timing_policy"] == cohort.TIMING == amendment["timing"], "timing policy drift")
    require(network.sha(network.canonical(report["inputs"])) == plan["input_fingerprint"], "input drift")
    base_inputs = copy.deepcopy(report["inputs"])
    del base_inputs["timing_policy"]
    del base_inputs["timing_amendment_sha256"]
    base_fingerprint = network.sha(network.canonical(base_inputs))
    allowed = (plan["input_fingerprint"], base_fingerprint)
    require(state["input_fingerprint"] in allowed, "checkpoint fingerprint drift")
    if state["input_fingerprint"] == base_fingerprint:
        repair, _ = load(out / "recovery-registration.json")
        require(repair["plan_sha256"] == plan_sha and repair["original_input_fingerprint"] == plan["input_fingerprint"],
                "unregistered checkpoint fingerprint transition")
    pins = amendment["pins"]
    for name, key in (("network.py", "driver_sha256"), ("compare.py", "comparator_sha256"),
                      ("cohort.py", "cohort_driver_sha256")):
        require(network.file_sha(cohort.ROOT / "tools/reality" / name) == pins[key], "driver drift: " + name)
    base_sha, inventory, build, build_sha, race, race_sha, compiled = cohort.source_and_receipts(network, compare)
    expected = cohort.construct_amendment(compare, base_sha, inventory, build, build_sha, race, race_sha, compiled)
    for key in ("base_preregistration_sha256", "decision_rules", "cohort", "timing", "pins"):
        require(amendment[key] == expected[key], "frozen amendment input drift: " + key)
    task_ids = {task["id"] for task in plan["tasks"]}
    attempted = set()
    passed = {}
    for entry in report["results"]:
        name = entry["file"]
        require(isinstance(name, str) and name.startswith("tasks/") and Path(name).name == name[6:], "unsafe task path")
        record, digest = load(out / name)
        require(digest == entry["sha256"], "task receipt drift")
        task_id = entry["task_id"]
        require(record["task"]["id"] == task_id and record["passed"] == entry["passed"], "task identity drift")
        require(task_id in task_ids or task_id.startswith("recovery-"), "unknown measured task")
        require(task_id not in attempted, "duplicate prior task attempts require manual accounting")
        attempted.add(task_id)
        if entry["passed"]:
            passed[task_id] = (name, digest)
    require(set(state["completed"]) == set(passed), "checkpoint/report passed-task mismatch")
    for task_id, entry in state["completed"].items():
        require((entry["file"], entry["sha256"]) == passed[task_id], "checkpoint task digest mismatch")
    remaining = remaining_seconds(report["started_at"], cohort.TIMING["experiment_wall_deadline_seconds"])
    return dict(out=out, report=report, state=state, plan=plan, amendment=amendment,
                amendment_sha=amendment_sha, base_fingerprint=base_fingerprint, remaining=remaining,
                report_sha=report_sha, checkpoint_sha=checkpoint_sha, plan_sha=plan_sha, attempted=attempted)


def recorded_task_ids(report):
    return {entry["task_id"] for entry in report["results"]}


def frozen_origins(candidates, expected):
    by_key = {worker["key"]: (worker, probe) for worker, probe in candidates}
    selected = []
    for item in expected:
        require(item["worker_key"] in by_key, "frozen origin no longer eligible")
        worker, probe = by_key[item["worker_key"]]
        require(network.host_identity(probe) == item["host_identity_sha256"], "origin host identity changed")
        require(probe.get("ssh_control_peer") == item["ssh_control_peer"], "origin SSH peer changed")
        selected.append(worker)
    return selected


def lock_file(out):
    path = out / ".recovery.lock"
    fd = os.open(path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
    require(stat.S_ISREG(os.fstat(fd).st_mode), "recovery lock must be regular")
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        raise ValueError("another recovery runner holds this cohort")
    return fd


def original_runner_live():
    for proc in Path("/proc").iterdir():
        if not proc.name.isdigit():
            continue
        try:
            args = (proc / "cmdline").read_bytes().split(b"\0")
        except (OSError, PermissionError):
            continue
        if any(arg.endswith(b"/cohort.py") for arg in args) and b"run" in args:
            return True
    return False


def worker(out, fd):
    data = validate(out)
    require(not original_runner_live(), "original cohort runner is still live")
    lock = (data["out"] / ".recovery.lock").stat()
    held = os.fstat(fd)
    require((held.st_dev, held.st_ino) == (lock.st_dev, lock.st_ino), "inherited lock identity mismatch")
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    registration_path = data["out"] / "recovery-registration.json"
    if not registration_path.exists():
        registration = dict(schema_version=1, registered_at=network.utc(), original_report_sha256=data["report_sha"],
            original_checkpoint_sha256=data["checkpoint_sha"], plan_sha256=data["plan_sha"],
            original_input_fingerprint=data["plan"]["input_fingerprint"],
            base_input_fingerprint=data["base_fingerprint"], recovery_driver_sha256=network.file_sha(Path(__file__)),
            policy="retain all recorded attempts; resume only unrecorded tasks; original deadline and origin identities",
            original_started_at=data["report"]["started_at"], remaining_wall_seconds=data["remaining"],
            recorded_task_ids=sorted(data["attempted"]), passed_task_ids=sorted(data["state"]["completed"]))
        network.atomic_json(registration_path, registration)
        network.atomic_json(data["out"] / "checkpoint-before-recovery.json", data["state"])
    else:
        registration, _ = load(registration_path)
        require(registration["recovery_driver_sha256"] == network.file_sha(Path(__file__)), "recovery driver changed")
    # The pinned wrapper extends the base driver's fingerprint at register_plan().
    # Restore that driver's expected intermediate representation, with the original
    # checkpoint and transition receipt retained above; no measurement input changes.
    state = copy.deepcopy(data["state"])
    state["input_fingerprint"] = data["base_fingerprint"]
    network.atomic_json(data["out"] / "checkpoint.json", state)
    args = network.parser().parse_args([])
    args.source_root, args.binary, args.pki_helper = str(cohort.ROOT), str(cohort.BINARY), str(cohort.PKI)
    args.out, args.resume = str(data["out"]), True
    args.workers = str(cohort.ROOT / ".reality-input/authorized-workers.json")
    args.origins, args.phases, args.data_transport = 2, list(cohort.PHASES), "ssh-forward"
    args.probe_concurrency, args.refresh_seconds, args.port_base = 4, 30, 24000
    args.request_timeout_seconds, args.run_timeout_seconds = 15, 180
    args.deadline_seconds = cohort.TIMING["experiment_wall_deadline_seconds"]
    experiment = cohort.FreshExperiment(network, args, data["amendment"], data["amendment_sha"], cohort.TIMING)
    experiment.deadline = time.monotonic() + data["remaining"]
    parent_type = type(experiment)

    class Resumed(parent_type):
        def measured_phase(self, phase):
            recorded = recorded_task_ids(self.report)
            tasks = [task for task in self.plan["tasks"] if task["phase"] == phase and task["id"] not in recorded]
            if not tasks:
                return
            topology, servers = self.start_servers(phase)
            try:
                for task in tasks:
                    self.check_deadline()
                    try:
                        self.run_task(task, topology, servers)
                    except (OSError, ValueError, network.RPCError) as error:
                        self.report["errors"].append(dict(task_id=task["id"], observed_at=network.utc(), error=str(error)))
                        self.save()
            finally:
                self.stop_servers(servers)

    experiment.__class__ = Resumed
    expected_origins = data["report"]["selected_remote_origin_evidence"]
    network.select_origins = lambda candidates, head, count, transport: frozen_origins(candidates, expected_origins)
    status = experiment.execute()
    decision = compare.compare(data["out"] / "report.json", cohort.BASE_PREREG, security_report=cohort.RACE,
        build_receipt=cohort.BUILD, timing_amendment=data["out"] / "timing-amendment.json")
    network.atomic_json(data["out"] / "decision.json", decision)
    network.atomic_json(data["out"] / "recovery-finished.json", dict(ended_at=network.utc(), exit_code=status,
        report_status=experiment.report["status"], recorded_attempts=len(experiment.report["results"]),
        passed_tasks=len(experiment.state["completed"]), decision_status=decision.get("status")))
    return status


def launch(out):
    out = Path(out).absolute()
    fd = lock_file(out)
    try:
        data = validate(out)
        require(not original_runner_live(), "original cohort runner is still live")
        with open(out / "recovery.log", "ab", buffering=0) as log:
            child = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), "_worker", "--out", str(out),
                "--lock-fd", str(fd)], stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                start_new_session=True, close_fds=True, pass_fds=(fd,))
        identity = network.proc_identity(child.pid)
        require(identity is not None, "detached recovery failed before PID observation")
        receipt = dict(event="cohort_recovery_launched", observed_at=network.utc(), pid_identity=identity,
            out=str(out), retained_attempts=len(data["attempted"]), retained_passes=len(data["state"]["completed"]),
            remaining_wall_seconds=data["remaining"], source_sha256=network.file_sha(Path(__file__)))
        network.atomic_json(out / "recovery-launch.json", receipt)
        print(json.dumps(receipt, sort_keys=True))
    finally:
        os.close(fd)
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("launch", "_worker"))
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--lock-fd", type=int)
    args = parser.parse_args()
    os.umask(0o077)
    return launch(args.out) if args.action == "launch" else worker(args.out, args.lock_fd)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, TypeError, RuntimeError) as error:
        print(json.dumps(dict(event="cohort_recovery_error", error=str(error))), file=sys.stderr)
        sys.exit(1)
