#!/usr/bin/env python3
"""HEAD-only, one-attempt supervisor for an already registered nine-run ablation.

This controller never registers a plan, runs capability, retries a role, chooses a
winner, or reads authentication files. A blocked capability is terminal for its
state. Run under the existing HEAD detacher; SIGHUP does not stop supervision.
An interrupted start without a durable end blocks resume rather than guessing
whether an inference was dispatched. Existing adapter attempts are tombstones.

The default is at most two active roles, subject to measured admission. Raising
--max-active requires successful measured worker AND judge completions. RSS is a
sampled sum of the real process tree (shared pages may be counted twice); cgroup
receipts include all visible Linux memory ancestors. Neither is CPU utilization.
The campaign wall limit closes admission; already admitted roles drain under
their separate outer supervision deadlines, without altering adapter budgets.
"""

import argparse
import contextlib
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import threading
import time


ROOT = Path(__file__).resolve().parents[2]
ADAPTER_SHA = "6e3907e295696680439d577c3d30421476a635914534d79611d9a2b167ba2c19"
MIB = 1024 * 1024
JSON_LIMIT = 2 * MIB
LOG_LIMIT = MIB
ROLE_LIMITS = {"worker": 1200, "judge": 1800}
SUCCESS = {"worker": "candidate_ready", "judge": "completed"}
ROLES = ("worker", "judge")
HEX = re.compile(r"[0-9a-f]{64}\Z")


class Blocked(RuntimeError):
    pass


def encoded(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"),
                       ensure_ascii=False, allow_nan=False) + "\n").encode()


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def read_json(path, limit=JSON_LIMIT):
    path = Path(path)
    if path.is_symlink():
        raise Blocked("receipt must not be a symbolic link")
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise Blocked("receipt exceeds controller byte budget")
    return json.loads(raw), digest(raw)


def file_hash(path, limit=256 * MIB):
    """Hash large adapter journals without loading retained transcripts into RAM."""
    path = Path(path)
    if path.is_symlink() or not path.is_file():
        raise Blocked("expected a regular pinned file")
    before = path.stat()
    if before.st_size > limit:
        raise Blocked("pinned file exceeds controller byte budget")
    result, size = hashlib.sha256(), 0
    with path.open("rb") as stream:
        for raw in iter(lambda: stream.read(MIB), b""):
            size += len(raw)
            if size > limit:
                raise Blocked("pinned file grew beyond byte budget")
            result.update(raw)
    after = path.stat()
    if (before.st_ino, before.st_size, before.st_mtime_ns) != (
            after.st_ino, after.st_size, after.st_mtime_ns):
        raise Blocked("pinned file changed during hashing")
    return result.hexdigest()


def sync_directory(path):
    if os.name == "posix":
        fd = os.open(str(path), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def publish(path, value, exclusive=False):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = encoded(value)
    if len(raw) > JSON_LIMIT:
        raise Blocked("checkpoint exceeds byte budget")
    temporary = path if exclusive else path.with_name(path.name + ".tmp")
    with temporary.open("xb" if exclusive else "wb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    if not exclusive:
        os.replace(temporary, path)
    sync_directory(path.parent)
    return digest(raw)


def validate_plan(plan, adapter_sha):
    models, runs = plan.get("models", {}), plan.get("runs", [])
    if (plan.get("schema") != 2 or plan.get("adapter_sha256") != adapter_sha
            or set(models) != {"worker", "judge", "effort"}
            or models.get("effort") != "high"
            or any(not isinstance(models.get(r), str) or not models[r] for r in ROLES)
            or models["worker"] == models["judge"]):
        raise Blocked("registered adapter/model pins differ")
    if not isinstance(runs, list) or len(runs) != 9:
        raise Blocked("exactly nine registered runs required")
    seen, cells = set(), set()
    for row in runs:
        if (not isinstance(row, dict) or set(row) != {"id", "condition", "replicate"}
                or not isinstance(row["id"], str)
                or not re.fullmatch(r"[0-9a-f]{24}", row["id"])
                or row["id"] in seen or row["condition"] not in ("A", "B", "C")
                or type(row["replicate"]) is not int or row["replicate"] not in (1, 2, 3)):
            raise Blocked("invalid registered opaque run/cell")
        seen.add(row["id"])
        cells.add((row["condition"], row["replicate"]))
    if len(cells) != 9:
        raise Blocked("registered cells do not cover A/B/C times three")
    if not isinstance(plan.get("native_tools_policy"), dict):
        raise Blocked("registered native tool policy missing")
    return runs


def validate_capability(cap, attempt, amendment_sha, now, max_age):
    started = attempt.get("started")
    if (cap.get("schema") != 1 or cap.get("status") != "capability_passed"
            or cap.get("amendment_sha256") != amendment_sha
            or attempt.get("amendment_sha256") != amendment_sha
            or type(started) not in (int, float) or not math.isfinite(started)
            or not 0 <= now - started <= max_age
            or type(cap.get("provider_dispatch_attempts")) is not int
            or cap.get("provider_dispatch_attempts") != 2
            or type(cap.get("completed_model_responses")) is not int
            or cap.get("completed_model_responses") != 2
            or cap.get("worker_evaluations") != 0
            or cap.get("credential_file_reads_by_controller") != 0):
        raise Blocked("fresh successful capability required; no automatic paid retry")
    served, receipts, roles = cap.get("served_models", {}), cap.get("receipts", []), cap.get("roles", {})
    if (not isinstance(served, dict) or set(served) != set(ROLES)
            or not all(isinstance(served[r], str) and served[r].strip() for r in ROLES)
            or served["worker"] == served["judge"]
            or not isinstance(receipts, list) or len(receipts) != 2
            or not isinstance(roles, dict) or set(roles) != set(ROLES)):
        raise Blocked("distinct provider-verified capability identities required")
    for role, receipt in zip(ROLES, receipts):
        report = roles[role]
        codes = report.get("status_codes") if isinstance(report, dict) else None
        if (not isinstance(report, dict) or report.get("status") != "validated"
                or report.get("blocker") or report.get("served_model") != served[role]
                or type(report.get("provider_dispatch_attempts")) is not int
                or report.get("provider_dispatch_attempts") != 1
                or type(report.get("completed_model_responses")) is not int
                or report.get("completed_model_responses") != 1
                or not isinstance(codes, list)
                or any(type(code) is not int or not 100 <= code < 400 for code in codes)):
            raise Blocked("both independent capability role reports must validate")
        if (not isinstance(receipt, dict) or receipt.get("problem")
                or type(receipt.get("dispatched_inferences")) is not int
                or receipt.get("dispatched_inferences") != 1
                or not isinstance(receipt.get("provider"), dict)
                or receipt["provider"].get("served_model") != served[role]
                or (receipt.get("status_code") is not None and
                    (type(receipt["status_code"]) is not int or not 100 <= receipt["status_code"] < 400))):
            raise Blocked("capability request/response boundary is incomplete")
    if not cap.get("executables"):
        raise Blocked("capability executable pins missing")


def bindings(args, now=None):
    """Pure file validation, repeated immediately before every adapter call."""
    if not args.allow_inference:
        raise Blocked("explicit --allow-inference required")
    for value in (args.amendment_sha, args.capability_sha, args.adapter_sha):
        if not isinstance(value, str) or not HEX.fullmatch(value):
            raise Blocked("explicit SHA256 receipt pins required")
    plan, amendment_sha = read_json(args.state / "amendment.json", 16 * MIB)
    cap, capability_sha = read_json(args.state / "capability.json", 16 * MIB)
    attempt, attempt_sha = read_json(args.state / "capability.attempt.json")
    if amendment_sha != args.amendment_sha or capability_sha != args.capability_sha:
        raise Blocked("registration/capability receipt hash differs")
    if file_hash(args.adapter, 2 * MIB) != args.adapter_sha:
        raise Blocked("adapter source hash differs")
    validate_plan(plan, args.adapter_sha)
    validate_capability(cap, attempt, amendment_sha, time.time() if now is None else now,
                        args.capability_max_age)
    # The adapter additionally rechecks its full frozen inventory, CLI distribution,
    # native policy, and exact executable/version pins before each role/inference.
    pins = {"amendment_sha256": amendment_sha, "capability_sha256": capability_sha,
            "capability_attempt_sha256": attempt_sha, "adapter_sha256": args.adapter_sha,
            "controller_sha256": file_hash(Path(__file__), 2 * MIB),
            "elastic_sha256": file_hash(Path(__file__).with_name("elastic.py"), 2 * MIB),
            "gate_sha256": file_hash(Path(__file__).with_name("agent_text_gate.py"), 2 * MIB),
            "models": plan["models"], "served_models": cap["served_models"],
            "runs": plan["runs"]}
    return plan, pins


def role_command(args, plan, run_id, role):
    if role not in ROLES or run_id not in {r["id"] for r in plan["runs"]}:
        raise Blocked("unregistered role/run")
    argv = [sys.executable, str(args.adapter), role, "--root", str(args.root),
            "--state", str(args.state), "--amendment-sha", args.amendment_sha,
            "--capability-sha", args.capability_sha, "--id", run_id,
            "--worker-model", plan["models"]["worker"], "--judge-model", plan["models"]["judge"],
            "--effort", "high", "--upstream", plan["upstream"],
            "--native-tools-policy", plan["native_tools_policy"]["name"],
            "--codex", args.codex, "--go", args.go,
            "--auth-home", str(args.auth_home), "--allow-inference"]
    if args.cli_root:
        argv += ["--cli-root", str(args.cli_root)]
    return argv


def attempt_exists(state, run_id, role):
    folder = Path(state) / "runs" / run_id
    # Even malformed or dangling symlink tombstones consume the attempt.
    return any(os.path.lexists(folder / name) for name in
               (role + ".attempt.json", role + ".json"))


def next_role(runs, states):
    """Worker admissions follow registered order; each judge follows its own worker."""
    for row in runs:
        run_id = row["id"]
        worker = states[(run_id, "worker")]["status"]
        if worker == "pending":
            return run_id, "worker"
        if worker == SUCCESS["worker"] and states[(run_id, "judge")]["status"] == "pending":
            return run_id, "judge"
    return None


def supervise_deadline(entry, now=None):
    """Run even if a memory probe fails; never extend an admitted role forever."""
    now = time.monotonic() if now is None else now
    if (entry["timed_out"] or entry["child"].poll() is not None
            or now - entry["monotonic_started"] <= ROLE_LIMITS[entry["role"]]):
        return False
    identities = owned_tree(entry["child"].pid)
    publish(entry["paths"]["pid.json"].with_suffix(".timeout.json"),
            {"owned_process_identities": identities, "at": time.time()}, exclusive=True)
    kill_owned(identities)
    entry["timed_out"] = True
    return True


def measurement_limit(completed, maximum):
    qualified = {r["role"] for r in completed
                 if r.get("status") == SUCCESS.get(r.get("role"))
                 and r.get("memory_samples", 0) >= 3 and r.get("peak_tree_rss_bytes", 0) > 0
                 and r.get("ancestor_memory_measured") is True
                 and not r.get("pressure") and not r.get("timed_out")}
    return maximum if qualified == set(ROLES) else min(2, maximum)


def admission(sample, active, completed, maximum=2, role_memory=1024 * MIB,
              reserve=256 * MIB, now=None):
    """Use available cgroup headroom once; reserve only unobserved active growth."""
    now = time.time() if now is None else now
    if (sample.get("error") or not 0 <= now - sample.get("sampled_at", -1) <= 15
            or sample.get("accounting") != "affinity+cgroup_ancestors+MemAvailable"
            or not sample.get("ancestors") or sample.get("memory_pressure", 0) >= 10):
        return False, "memory_accounting_or_pressure", role_memory
    if len(active) >= measurement_limit(completed, maximum):
        return False, "active_limit_or_measurements", role_memory
    if sample.get("cpu", 0) < 2 * (len(active) + 1):
        return False, "two_cpus_per_role", role_memory
    used = {cpu for entry in active for cpu in entry["cpus"]}
    if len(set(sample.get("affinity", [])) - used) < 2:
        return False, "two_affinity_cpus_per_role", role_memory
    measured = [r["peak_tree_rss_bytes"] for r in completed
                if r.get("memory_samples", 0) >= 3 and r.get("ancestor_memory_measured")]
    estimate = max([role_memory] + [2 * peak for peak in measured])
    growth = sum(max(0, r["reservation_bytes"] - r.get("rss_bytes", 0)) for r in active)
    if sample.get("memory_bytes", 0) < reserve + estimate + growth:
        return False, "ancestor_memory_headroom", estimate
    if sample.get("pids_available") is not None and sample["pids_available"] < 32:
        return False, "pids_headroom", estimate
    return True, "admitted", estimate


def pressure_reason(result, code):
    """A generic boundary blocker cannot establish a particular HTTP status."""
    if code in (-9, 137):
        return "possible_oom_or_external_kill"
    blocker = str(result.get("blocker") or "").lower()
    if any(word in blocker for word in
           ("request/response boundary", "provider", "httperror", "urlerror", "rate limit", "quota")):
        return "provider_boundary_pressure_unknown_http_status"
    sent, received = result.get("provider_dispatch_attempts"), result.get("completed_model_responses")
    if type(sent) is int and type(received) is int and sent > received:
        return "dispatched_without_validated_response"
    return None


def load_elastic():
    # Import only the pinned sibling. Its module import performs no shell/probes.
    spec = importlib.util.spec_from_file_location("_ablation_campaign_elastic", Path(__file__).with_name("elastic.py"))
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def memory_sample(elastic):
    sample = elastic.resource_probe()
    ancestors = []
    for directory in elastic.cgroup_dirs():
        if (directory / "memory.max").exists():
            limit = (directory / "memory.max").read_text().strip()
            current = int((directory / "memory.current").read_text())
            events = dict((k, int(v)) for k, v in
                          (line.split() for line in (directory / "memory.events").read_text().splitlines()))
            ancestors.append({"path": str(directory), "version": 2, "limit": limit,
                              "current_bytes": current, "events": events})
        elif (directory / "memory.limit_in_bytes").exists():
            limit = int((directory / "memory.limit_in_bytes").read_text())
            current = int((directory / "memory.usage_in_bytes").read_text())
            failcnt = int((directory / "memory.failcnt").read_text())
            oom = dict((k, int(v)) for k, v in
                       (line.split() for line in (directory / "memory.oom_control").read_text().splitlines()))
            ancestors.append({"path": str(directory), "version": 1, "limit": limit,
                              "current_bytes": current, "events": {"failcnt": failcnt, **oom}})
    if not ancestors:
        raise Blocked("visible Linux ancestor memory accounting required")
    sample["ancestors"] = ancestors
    return sample


def memory_events(sample):
    return {(row["path"], key): value for row in sample["ancestors"]
            for key, value in row["events"].items()
            if key in ("oom", "oom_kill", "oom_group_kill", "max", "failcnt", "under_oom")}


def memory_event_increase(previous, sample):
    current = memory_events(sample)
    if set(current) != set(previous):
        return "ancestor_memory_accounting_changed"
    if any(value > previous[key] for key, value in current.items()):
        return "ancestor_oom_or_memory_limit_event"
    return None


def pid_identity(pid):
    try:
        raw = Path("/proc/%d/stat" % pid).read_text()
        tail = raw[raw.rindex(")") + 2:].split()
        return {"pid": pid, "start_ticks": int(tail[19]),
                "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip()}
    except (OSError, ValueError, IndexError):
        return None


def owned_tree(pid):
    """Only descendants of this role, with start identities before any signal."""
    pending, seen, identities = [pid], set(), []
    while pending:
        child = pending.pop()
        if child in seen:
            continue
        seen.add(child)
        if len(seen) > 512:
            raise Blocked("role process tree exceeds supervision bound")
        identity = pid_identity(child)
        if identity:
            identities.append(identity)
        try:
            threads = list(Path("/proc/%d/task" % child).iterdir())
            if len(threads) > 512:
                raise Blocked("role thread tree exceeds supervision bound")
            for thread in threads:
                with contextlib.suppress(FileNotFoundError, ProcessLookupError):
                    pending.extend(int(p) for p in (thread / "children").read_text().split())
        except FileNotFoundError:
            pass
    return identities


def kill_owned(identities):
    # Do not signal a recycled PID or any unrelated process/group (e.g. cohort11).
    for identity in reversed(identities):
        if pid_identity(identity["pid"]) == identity:
            with contextlib.suppress(ProcessLookupError):
                os.kill(identity["pid"], signal.SIGKILL)


class Capture:
    """Bound retained bytes and RAM while continuing to drain a role's pipe."""
    def __init__(self, pipe, path):
        self.pipe, self.path = pipe, Path(path)
        self.total, self.retained, self.error = 0, bytearray(), None
        self.thread = threading.Thread(target=self.drain, daemon=True)
        self.thread.start()

    def drain(self):
        try:
            with self.path.open("xb") as output:
                while True:
                    raw = self.pipe.read(65536)
                    if not raw:
                        break
                    self.total += len(raw)
                    keep = raw[:max(0, LOG_LIMIT - len(self.retained))]
                    output.write(keep)
                    self.retained.extend(keep)
                output.flush()
                os.fsync(output.fileno())
        except Exception as error:
            self.error = type(error).__name__
        finally:
            self.pipe.close()

    def receipt(self):
        self.thread.join(timeout=5)
        complete = not self.thread.is_alive() and not self.error
        raw = bytes(self.retained)
        return {"path": str(self.path), "sha256": digest(raw),
                "retained_bytes": len(raw), "observed_bytes": self.total,
                "truncated": self.total > len(raw), "complete": complete,
                "hash_scope": "final" if complete else "bounded_snapshot",
                "capture_error": self.error}


def checked_result(stdout, code, state, run_id, role):
    """Use the adapter's small summary, hash its large journal in constant space."""
    if len(stdout) > LOG_LIMIT:
        raise Blocked("role summary exceeds byte budget")
    result = json.loads(stdout)
    if not isinstance(result, dict):
        raise Blocked("role summary is not an object")
    status = result.get("status")
    if status == SUCCESS[role] and (code != 0 or result.get("id") != run_id):
        raise Blocked("successful role summary has wrong exit status/run ID")
    receipt_sha = result.get("receipt_sha256")
    if receipt_sha:
        if result.get("id") != run_id or not HEX.fullmatch(receipt_sha):
            raise Blocked("role result does not bind requested opaque ID")
        journal = Path(state) / "runs" / run_id / (role + ".json")
        if file_hash(journal) != receipt_sha:
            raise Blocked("adapter result journal hash differs")
        result["raw_receipt"] = {"path": str(journal), "sha256": receipt_sha}
    elif status == SUCCESS[role]:
        raise Blocked("successful role is missing its immutable adapter journal")
    return result


def role_paths(out, run_id, role):
    prefix = Path(out) / "roles" / (run_id + "." + role)
    return {name: Path(str(prefix) + "." + name) for name in
            ("start.json", "pid.json", "end.json", "stdout", "stderr")}


def restore(out, state, runs, pins):
    states, completed = {}, []
    for row in runs:
        for role in ROLES:
            key, paths = (row["id"], role), role_paths(out, row["id"], role)
            if paths["end.json"].exists():
                start, _ = read_json(paths["start.json"])
                end, _ = read_json(paths["end.json"])
                if (start.get("pins") != pins or end.get("id") != row["id"]
                        or end.get("role") != role or end.get("start_sha256") != file_hash(paths["start.json"])):
                    raise Blocked("restored role receipt pins differ")
                for name in ("stdout", "stderr"):
                    if file_hash(paths[name], LOG_LIMIT) != end[name]["sha256"]:
                        raise Blocked("restored role output hash differs")
                raw = end.get("result", {}).get("raw_receipt")
                if raw and file_hash(raw["path"]) != raw["sha256"]:
                    raise Blocked("restored adapter journal hash differs")
                raw = end.get("pid_receipt")
                if raw and file_hash(raw["path"]) != raw["sha256"]:
                    raise Blocked("restored CPU/process receipt hash differs")
                states[key] = end
                completed.append(end)
            elif os.path.lexists(paths["start.json"]):
                raise Blocked("unfinished O_EXCL start; resume cannot prove paid inference ended; never retry")
            else:
                states[key] = {"status": "prior_attempt" if attempt_exists(state, *key) else "pending"}
    return states, completed


def load_agent_gate():
    spec = importlib.util.spec_from_file_location("campaign_agent_text_gate", Path(__file__).with_name("agent_text_gate.py"))
    gate = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gate)
    return gate


def guarded_adapter_main(adapter, gate, plan, argv):
    """Check the real normalized request before the pinned adapter can forward it."""
    original = adapter.request_surface
    run_ids = {row["id"] for row in plan["runs"]}
    def request_surface(body, model):
        surface = original(body, model)  # Preserve every original protocol/native-tool check.
        if model == plan["models"]["judge"]:
            gate.blinded(surface, run_ids)
        return surface
    adapter.request_surface = request_surface
    try:
        return adapter.main(argv)
    finally:
        adapter.request_surface = original


def role_context(start_path):
    start, _ = read_json(start_path)
    if start.get("allow_inference") is not True or len(start["cpus"]) != 2:
        raise Blocked("invalid role start authorization")
    args = argparse.Namespace(**start["options"])
    for field in ("state", "root", "adapter", "auth_home", "cli_root"):
        if getattr(args, field, None) is not None:
            setattr(args, field, Path(getattr(args, field)))
    plan, pins = bindings(args)
    if pins != start["pins"] or role_command(args, plan, start["id"], start["role"]) != start["argv"]:
        raise Blocked("role launch pins/command changed")
    return start, args, plan


def execute_guarded_adapter(start_path):
    # No source rewriting: both the controller and policy hashes are in start pins.
    start, args, plan = role_context(start_path)
    spec = importlib.util.spec_from_file_location("campaign_pinned_adapter", args.adapter)
    adapter = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(adapter)
    return guarded_adapter_main(adapter, load_agent_gate(), plan, start["argv"][2:])


@contextlib.contextmanager
def state_lock(state):
    """One physical experiment state cannot be shared by different output locks."""
    state = Path(state)
    if state.is_symlink() or not state.is_dir():
        raise Blocked("registered state must be a real directory")
    import fcntl
    path = state / "campaign.controller.lock"
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a+b") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Blocked("another controller owns this experiment state")
        yield


def completion_journal_digests(state, runs, completed):
    """Use completion captures, never hashes first derived at terminal grading."""
    required = {(row["id"], role) for row in runs for role in ROLES}
    observed, digests = set(), {}
    for end in completed:
        key = end["id"], end["role"]
        if key not in required or key in observed or end.get("status") != SUCCESS[key[1]]:
            raise Blocked("completion_journal_set_mismatch")
        result = end.get("result", {})
        raw = result.get("raw_receipt") or {}
        relative = "runs/" + key[0] + "/" + key[1] + ".json"
        path = Path(state) / relative
        expected = raw.get("sha256")
        if (result.get("id") != key[0] or result.get("status") != SUCCESS[key[1]]
                or not isinstance(expected, str) or not HEX.fullmatch(expected)
                or not isinstance(raw.get("path"), str) or Path(raw["path"]) != path):
            raise Blocked("completion_journal_capture_missing_or_malformed")
        if file_hash(path) != expected:
            raise Blocked("completion_journal_digest_mismatch")
        observed.add(key)
        digests[relative] = expected
    if observed != required:
        raise Blocked("completion_journal_set_mismatch")
    return digests


def validate_evidence(args, pins, completed):
    gate = load_agent_gate()
    try:
        plan, current_pins = bindings(args)
        if current_pins != pins:
            raise Blocked("validation pins changed")
        expected = completion_journal_digests(args.state, plan["runs"], completed)
        result = gate.inspect_state(args.root, args.state, args.amendment_sha, journal_digests=expected)
        # Detect a journal replacement during the independent gate's reads too.
        if completion_journal_digests(args.state, plan["runs"], completed) != expected:
            raise Blocked("completion_journal_digest_mismatch")
        return result
    except (gate.Reject, Blocked) as error:
        return {"status": "inconclusive", "issues": [{"code": str(error)}], "deletions_performed": 0}
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return {"status": "inconclusive", "issues": [{"code": "unreadable_or_malformed_evidence"}], "deletions_performed": 0}


def execute_role(start_path):
    """Internal child: fence and restrict to two CPUs BEFORE executing the adapter."""
    start, args, plan = role_context(start_path)
    if attempt_exists(args.state, start["id"], start["role"]):
        raise Blocked("adapter attempt tombstone exists; never retry")
    os.sched_setaffinity(0, set(start["cpus"]))
    if set(os.sched_getaffinity(0)) != set(start["cpus"]):
        raise Blocked("two-CPU role affinity was not applied")
    import resource
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    publish(start["pid_path"], {"identity": pid_identity(os.getpid()), "cpus": start["cpus"],
                              "observed_at": time.time()}, exclusive=True)
    env = {"PATH": "/usr/local/bin:/usr/bin:/bin", "HOME": str(Path.home()),
           "LANG": "C.UTF-8", "GOMAXPROCS": "2", "GOTOOLCHAIN": "local",
           "PYTHONDONTWRITEBYTECODE": "1"}
    os.execve(sys.executable, [sys.executable, str(Path(__file__).resolve()), "_adapter", str(start_path)], env)


def runtime_options(args):
    fields = ("state", "root", "adapter", "adapter_sha", "amendment_sha", "capability_sha",
              "capability_max_age", "codex", "go", "auth_home", "cli_root", "allow_inference")
    return {name: str(getattr(args, name)) if isinstance(getattr(args, name), Path)
            else getattr(args, name) for name in fields}


def launch(args, plan, pins, key, cpus, reservation, sample):
    # Both the supervisor and the child repeat the check; adapter has the final
    # O_EXCL fence just before inference. A launch failure consumes our start.
    current_plan, current_pins = bindings(args)
    if current_plan != plan or current_pins != pins:
        raise Blocked("plan/source pins changed before role admission")
    if attempt_exists(args.state, *key):
        return None
    run_id, role = key
    paths = role_paths(args.out, run_id, role)
    start = {"schema": 1, "id": run_id, "role": role, "pins": pins, "cpus": cpus,
             "options": runtime_options(args), "argv": role_command(args, plan, run_id, role),
             "allow_inference": True, "pid_path": str(paths["pid.json"]),
             "wall_started": time.time(), "monotonic_started": time.monotonic(),
             "reservation_bytes": reservation, "admission_receipt": sample}
    start_sha = publish(paths["start.json"], start, exclusive=True)
    child = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), "_role", str(paths["start.json"])],
                             stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             cwd=str(args.root), start_new_session=True,
                             env={"PATH": "/usr/local/bin:/usr/bin:/bin", "HOME": str(Path.home()),
                                  "LANG": "C.UTF-8", "PYTHONDONTWRITEBYTECODE": "1"})
    return {"key": key, "role": role, "child": child, "paths": paths, "start_sha256": start_sha,
            "cpus": cpus, "reservation_bytes": reservation, "rss_bytes": 0,
            "memory_samples": 0, "peak_tree_rss_bytes": 0, "ancestor_memory_measured": False,
            "wall_started": time.time(), "monotonic_started": time.monotonic(),
            "stdout_capture": Capture(child.stdout, paths["stdout"]),
            "stderr_capture": Capture(child.stderr, paths["stderr"]), "timed_out": False}


def finish(entry, state):
    child, run_id, role = entry["child"], *entry["key"]
    stdout = entry["stdout_capture"].receipt()
    stderr = entry["stderr_capture"].receipt()
    verified = stdout["complete"] and stderr["complete"]
    pid_receipt = None
    try:
        if not verified:
            raise Blocked("role output capture incomplete")
        observed, observed_sha = read_json(entry["paths"]["pid.json"])
        identity = observed.get("identity") or {}
        if (observed.get("cpus") != entry["cpus"] or identity.get("pid") != child.pid
                or not identity.get("boot_id") or not identity.get("start_ticks")):
            raise Blocked("role did not retain a verified two-CPU process receipt")
        pid_receipt = {"path": str(entry["paths"]["pid.json"]), "sha256": observed_sha}
        result = checked_result(bytes(entry["stdout_capture"].retained), child.returncode, state, run_id, role)
    except (OSError, ValueError, TypeError, Blocked):
        verified = False
        result = {"status": "invalid", "blocker": "controller could not verify adapter summary/journal"}
    pressure = pressure_reason(result, child.returncode)
    if not verified:
        pressure = pressure or "unverified_role_dispatch_state"
    if stdout["truncated"] or stderr["truncated"]:
        pressure = pressure or "role_output_limit"
    status = result.get("status", "invalid")
    if entry["timed_out"]:
        status = "supervision_timeout"
        pressure = pressure or "supervision_timeout_dispatch_state_unknown"
    end = {"schema": 1, "id": run_id, "role": role, "status": status,
           "result": result, "exit_code": child.returncode, "pressure": pressure,
           "stdout": stdout, "stderr": stderr, "cpus": entry["cpus"],
           "pid_receipt": pid_receipt,
           "start_sha256": entry["start_sha256"], "wall_started": entry["wall_started"],
           "wall_ended": time.time(), "monotonic_started": entry["monotonic_started"],
           "monotonic_ended": time.monotonic(), "memory_samples": entry["memory_samples"],
           "peak_tree_rss_bytes": entry["peak_tree_rss_bytes"],
           "ancestor_memory_measured": entry["ancestor_memory_measured"],
           "timed_out": entry["timed_out"]}
    publish(entry["paths"]["end.json"], end, exclusive=True)
    return end


def summary(runs, states, completed, reason, observed_peak, samples_sha, session):
    rows = []
    for run in runs:
        statuses = {role: states[(run["id"], role)]["status"] for role in ROLES}
        if statuses["worker"] not in ("pending", "active", SUCCESS["worker"]) and statuses["judge"] == "pending":
            statuses["judge"] = "dependency_not_satisfied"
        rows.append({**run, **statuses})
    return {"schema": 1, "status": "stopped" if reason else "finished", "admission_stop_reason": reason,
            "runs": rows, "roles_completed": len(completed),
            "workers_candidate_ready": sum(r["worker"] == SUCCESS["worker"] for r in rows),
            "judges_completed": sum(r["judge"] == SUCCESS["judge"] for r in rows),
            "all_nine_roles_completed": all(r["worker"] == SUCCESS["worker"] and r["judge"] == SUCCESS["judge"] for r in rows),
            "all_nine_valid": False, "validation": {"status": "not_validated"},
            "measured_max_simultaneous_live_role_processes": observed_peak,
            "simultaneity_scope": "this controller session; sampled live roots, not CPU utilization",
            "session": session, "resource_samples_sha256": samples_sha,
            "intervals": [{k: row[k] for k in ("id", "role", "wall_started", "wall_ended",
                                                "monotonic_started", "monotonic_ended")}
                          for row in completed],
            "rss_semantics": "sampled descendant RSS sum; shared pages may be counted twice; not peak proof",
            "credential_file_reads_by_controller": 0, "automatic_paid_retries": 0,
            "winner_selected": False}


def run(args):
    if sys.platform != "linux":
        raise Blocked("execute only on authorized HEAD via ms-offload")
    plan, pins = bindings(args)  # Blocked capability10/11 stops before probes or writes.
    if not 1 <= args.max_active <= 4 or args.role_memory_mb < 256 or args.memory_reserve_mb < 128:
        raise Blocked("unsafe campaign resource policy")
    if not 0.25 <= args.poll_seconds <= 10 or not 60 <= args.wall_seconds <= 21600:
        raise Blocked("unbounded polling/wall policy")
    if not 60 <= args.capability_max_age <= 86400 or not 1 <= args.idle_seconds <= 600:
        raise Blocked("unbounded freshness/admission policy")
    args.out.mkdir(parents=True, exist_ok=args.resume)
    import fcntl
    with state_lock(args.state), (args.out / "controller.lock").open("a+b") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Blocked("another controller owns this campaign")
        registration = {"schema": 1, "pins": pins, "options": runtime_options(args),
                        "policy": {k: getattr(args, k) for k in
                                   ("max_active", "role_memory_mb", "memory_reserve_mb", "poll_seconds",
                                    "wall_seconds", "idle_seconds")},
                        "cpus_per_role": 2, "role_outer_deadlines_seconds": ROLE_LIMITS,
                        "resume_incomplete_start": "blocked_never_retry"}
        registered = args.out / "registration.json"
        if args.resume:
            prior, _ = read_json(registered)
            if prior != registration:
                raise Blocked("campaign resume pins/options differ")
        else:
            publish(registered, registration, exclusive=True)
        states, completed = restore(args.out, args.state, plan["runs"], pins)
        elastic = load_elastic()
        first = memory_sample(elastic)
        baseline_path = args.out / "resource-baseline.json"
        if args.resume:
            baseline, _ = read_json(baseline_path)
            if baseline.get("identity") != first.get("identity"):
                raise Blocked("campaign resource namespace/host changed")
        else:
            baseline = first
            publish(baseline_path, baseline, exclusive=True)
        events = memory_events(baseline)
        # Persist pressure/stop across restarts; a new process must not reset it.
        prior_reason = None
        if (args.out / "summary.json").exists():
            prior_reason = read_json(args.out / "summary.json")[0].get("admission_stop_reason")
        reason_box = [prior_reason or next((r["pressure"] for r in completed if r.get("pressure")), None)]
        def stop(signum, frame):
            reason_box[0] = reason_box[0] or "controller_signal_%d" % signum
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        active, peak, last_admission = {}, 0, time.monotonic()
        began = time.monotonic()
        session = {"pid": os.getpid(), "identity": pid_identity(os.getpid()), "started": time.time()}
        sample_path = args.out / ("resources-%d-%d.jsonl" % (os.getpid(), time.time_ns()))
        samples_hash, sample_bytes = hashlib.sha256(), 0
        publish(args.out / "session.json", session)
        with sample_path.open("xb") as resource_log:
            while True:
                for entry in active.values():
                    if supervise_deadline(entry):
                        reason_box[0] = reason_box[0] or "role_supervision_timeout"
                try:
                    sample = memory_sample(elastic)
                    pressure = memory_event_increase(events, sample)
                    if pressure:
                        reason_box[0] = reason_box[0] or pressure
                    live = 0
                    for key, entry in list(active.items()):
                        if entry["child"].poll() is None:
                            live += 1
                            rss = elastic.process_rss(entry["child"].pid)
                            if rss >= 1 << 60:
                                reason_box[0] = reason_box[0] or "process_tree_accounting_bound"
                            else:
                                entry["rss_bytes"] = rss
                                entry["peak_tree_rss_bytes"] = max(entry["peak_tree_rss_bytes"], rss)
                                entry["memory_samples"] += int(rss > 0)
                                entry["ancestor_memory_measured"] = True
                        if entry["child"].poll() is not None:
                            end = finish(entry, args.state)
                            states[key] = end
                            completed.append(end)
                            del active[key]
                            if end["pressure"]:
                                reason_box[0] = reason_box[0] or end["pressure"]
                    peak = max(peak, live)
                    sample["active_roles"] = [{"id": k[0], "role": k[1], "pid": r["child"].pid,
                                               "tree_rss_bytes": r["rss_bytes"], "cpus": r["cpus"]}
                                              for k, r in active.items()]
                    raw = encoded(sample)
                    sample_bytes += len(raw)
                    if sample_bytes > 64 * MIB:
                        reason_box[0] = reason_box[0] or "resource_receipt_byte_limit"
                    else:
                        resource_log.write(raw)
                        resource_log.flush()
                        os.fsync(resource_log.fileno())
                        samples_hash.update(raw)
                except (OSError, ValueError, RuntimeError) as error:
                    reason_box[0] = reason_box[0] or "resource_or_receipt_failure_" + type(error).__name__
                    sample = {"error": True}
                    # Keep reaping supervised roles even when admission accounting fails.
                    for key, entry in list(active.items()):
                        if entry["child"].poll() is not None:
                            end = finish(entry, args.state)
                            states[key] = end
                            completed.append(end)
                            del active[key]
                if time.monotonic() - began >= args.wall_seconds:
                    reason_box[0] = reason_box[0] or "campaign_wall_admission_deadline"
                choice = next_role(plan["runs"], states)
                if choice and not reason_box[0]:
                    allowed, why, reservation = admission(sample, list(active.values()), completed,
                                                         args.max_active, args.role_memory_mb * MIB,
                                                         args.memory_reserve_mb * MIB)
                    if allowed:
                        used = {cpu for row in active.values() for cpu in row["cpus"]}
                        cpus = sorted(set(sample["affinity"]) - used)[:2]
                        try:
                            entry = launch(args, plan, pins, choice, cpus, reservation, sample)
                            if entry is None:
                                states[choice] = {"status": "prior_attempt"}
                            else:
                                states[choice] = {"status": "active"}
                                active[choice] = entry
                            last_admission = time.monotonic()
                        except (OSError, ValueError, RuntimeError) as error:
                            reason_box[0] = "launch_or_pin_failure_" + type(error).__name__
                    elif not active and time.monotonic() - last_admission >= args.idle_seconds:
                        reason_box[0] = "admission_idle_deadline_" + why
                checkpoint = summary(plan["runs"], states, completed, reason_box[0], peak,
                                     samples_hash.hexdigest(), {**session, "resource_samples_path": str(sample_path)})
                terminal = not active and (reason_box[0] or choice is None)
                if terminal and checkpoint["all_nine_roles_completed"]:
                    # Independent receipt/score validation is mandatory; labels never earn validity.
                    checkpoint["validation"] = validate_evidence(args, pins, completed)
                    checkpoint["all_nine_valid"] = checkpoint["validation"].get("status") == "consistent_nine_valid_runs"
                publish(args.out / "summary.json", checkpoint)
                if terminal:
                    return checkpoint
                time.sleep(args.poll_seconds)


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("--root", type=Path, default=ROOT)
    result.add_argument("--state", type=Path, required=True)
    result.add_argument("--out", type=Path, required=True, help="fresh controller directory, separate from adapter state")
    result.add_argument("--amendment-sha", required=True)
    result.add_argument("--capability-sha", required=True)
    result.add_argument("--adapter", type=Path, default=Path(__file__).with_name("ablation_cli.py"))
    result.add_argument("--adapter-sha", default=ADAPTER_SHA)
    result.add_argument("--allow-inference", action="store_true")
    result.add_argument("--resume", action="store_true")
    result.add_argument("--codex", default="/usr/local/bin/codex")
    result.add_argument("--cli-root", type=Path)
    result.add_argument("--go", default="/tmp/fabric-audit-tools/go/bin/go")
    result.add_argument("--auth-home", type=Path, default=Path.home() / ".codex")
    result.add_argument("--max-active", type=int, default=2)
    result.add_argument("--role-memory-mb", type=int, default=1024)
    result.add_argument("--memory-reserve-mb", type=int, default=256)
    result.add_argument("--poll-seconds", type=float, default=2)
    result.add_argument("--wall-seconds", type=int, default=21600)
    result.add_argument("--idle-seconds", type=int, default=300)
    result.add_argument("--capability-max-age", type=int, default=86400,
                        help="age from pinned capability.attempt.json, seconds, at most one day")
    return result


def main(argv=None):
    values = list(sys.argv[1:] if argv is None else argv)
    try:
        if values and values[0] == "_adapter":
            if len(values) != 2:
                raise Blocked("internal adapter needs one start receipt")
            return execute_guarded_adapter(Path(values[1]))
        if values and values[0] == "_role":
            if len(values) != 2:
                raise Blocked("internal role needs one start receipt")
            execute_role(Path(values[1]))
            return 2
        args = parser().parse_args(values)
        for field in ("root", "state", "out", "adapter", "auth_home", "cli_root"):
            if getattr(args, field) is not None:
                setattr(args, field, getattr(args, field).expanduser().resolve())
        if args.out == args.state or args.out in args.state.parents or args.state in args.out.parents:
            raise Blocked("controller output must be separate from adapter state")
        result = run(args)
        print(json.dumps(result, sort_keys=True))
        return 0 if result["all_nine_valid"] and not result["admission_stop_reason"] else 2
    except (OSError, ValueError, TypeError, KeyError, RuntimeError) as error:
        print(json.dumps({"status": "blocked", "blocker": str(error) if isinstance(error, Blocked)
                          else type(error).__name__, "automatic_paid_retries": 0}, sort_keys=True))
        return 2


if __name__ == "__main__":
    sys.exit(main())
