#!/usr/bin/env python3
"""Run on the cluster: fixed source copies, then narrowly reverted negative controls.

Print one JSON receipt to stdout; never write into the source repository. No shell,
network, credentials, Git metadata, or model calls are needed. A mutation kill means
the existing named test detected that mutation, not that all regressions are proved.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import difflib
import hashlib
import json
import os
from pathlib import Path
import re
import selectors
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
import unittest


MAX_FILE = 8 << 20
MAX_SOURCE = 64 << 20
MAX_FILES = 4096
MAX_LOG = 1 << 20
SOURCE_DIRS = ("cmd", "internal", "pkg")
SECURITY_SOURCE = "pkg/runtime/security/ztengine.go"
SECURITY_TEST = "pkg/runtime/security/authorization_properties_test.go"


@dataclass(frozen=True)
class Case:
    name: str
    source: str
    test_file: str
    test: str
    before: str
    after: str
    assertion_test: str
    assertion: str
    witness: str
    history: dict | None = None

    @property
    def package(self):
        return "./" + str(Path(self.source).parent).replace("\\", "/")


CASES = (
    Case(
        "flush-priority", "pkg/runtime/tunnel/channel.go",
        "pkg/runtime/tunnel/stream_properties_test.go",
        "TestFlushBarrierCannotOvertakeQueuedPayload",
        "\tif f.flags == flagCRD || f.flags == flagRST || (f.flags != 0 && f.id == controlChannelID) {\n",
        "\tif f.flags == flagCRD || f.flags == flagRST || f.id == controlChannelID {\n",
        "TestFlushBarrierCannotOvertakeQueuedPayload", r"Flush overtook unread payload:",
        "Flush overtook unread payload:",
    ),
    Case(
        "registry-encryption", "pkg/runtime/transport/registry.go",
        "pkg/runtime/transport/registry_properties_test.go",
        "TestSelectionPriorityCannotOverrideEncryption",
        "\treturn (!required.Encryption || actual.Encryption) &&\n",
        "\treturn true &&\n",
        "TestSelectionPriorityCannotOverrideEncryption", r"encryption requirement lost:",
        "encryption requirement lost:",
    ),
    Case(
        "api-telemetry", "pkg/runtime/api/runtime.go",
        "pkg/runtime/api/reality_test.go",
        "TestRealitySchedMetricsCumulativeCountersAndGauge",
        "\t\tif previous := s.counters[counter.name]; value >= previous {\n"
        "\t\t\tdelta -= previous\n\t\t}\n",
        "",
        "TestRealitySchedMetricsCumulativeCountersAndGauge/repeat_and_gauge_rise",
        r"fabric_tasks_started_total = \d+, want \d+", "repeat and gauge rise",
    ),
    Case(
        "rollback-admission", "pkg/runtime/orchestration/security.go",
        "pkg/runtime/orchestration/security_historical_properties_test.go",
        "TestHistoricalRollbackRejectedCallerCannotConsumeWorkflowBudget",
        "func (g *ExecutionGuard) RecordRollback(workflowID WorkflowID, caller string) error {\n"
        "\tif !g.cfg.Enabled {\n"
        "\t\treturn nil\n"
        "\t}\n"
        "\n"
        "\tg.mu.Lock()\n"
        "\tdefer g.mu.Unlock()\n"
        "\n"
        "\tnow := time.Now()\n"
        "\n"
        "\t// Validate both budgets before committing either debit or window reset.\n"
        "\ttracker, ok := g.rollbacks[workflowID]\n"
        "\tif !ok || now.After(tracker.resetAt) {\n"
        "\t\ttracker = &workflowRollbackTracker{\n"
        "\t\t\tresetAt: now.Add(g.cfg.RollbackRateWindow),\n"
        "\t\t}\n"
        "\t} else if tracker.count >= g.cfg.MaxRollbacksPerWorkflow {\n"
        "\t\treturn fmt.Errorf(\"%w: workflow %s exceeded rollback limit (%d per %v)\",\n"
        "\t\t\tErrExecutionNotPermitted, workflowID, g.cfg.MaxRollbacksPerWorkflow, g.cfg.RollbackRateWindow)\n"
        "\t}\n"
        "\n"
        "\tvar ct *callerRollbackTracker\n"
        "\tif caller != \"\" && g.cfg.MaxRollbacksPerCaller > 0 {\n"
        "\t\tct, ok = g.callerRollbacks[caller]\n"
        "\t\tif !ok || now.After(ct.resetAt) {\n"
        "\t\t\tct = &callerRollbackTracker{\n"
        "\t\t\t\tresetAt: now.Add(g.cfg.RollbackRateWindow),\n"
        "\t\t\t}\n"
        "\t\t} else if ct.count >= g.cfg.MaxRollbacksPerCaller {\n"
        "\t\t\treturn fmt.Errorf(\"%w: caller %s exceeded global rollback limit (%d per %v)\",\n"
        "\t\t\t\tErrExecutionNotPermitted, caller, g.cfg.MaxRollbacksPerCaller, g.cfg.RollbackRateWindow)\n"
        "\t\t}\n"
        "\t}\n"
        "\n"
        "\ttracker.count++\n"
        "\tg.rollbacks[workflowID] = tracker\n"
        "\tif ct != nil {\n"
        "\t\tct.count++\n"
        "\t\tg.callerRollbacks[caller] = ct\n"
        "\t}\n"
        "\n"
        "\treturn nil\n"
        "}\n",
        "func (g *ExecutionGuard) RecordRollback(workflowID WorkflowID, caller string) error {\n"
        "\tif !g.cfg.Enabled {\n"
        "\t\treturn nil\n"
        "\t}\n"
        "\n"
        "\tg.mu.Lock()\n"
        "\tdefer g.mu.Unlock()\n"
        "\n"
        "\tnow := time.Now()\n"
        "\n"
        "\t// Check per-workflow limit\n"
        "\ttracker, ok := g.rollbacks[workflowID]\n"
        "\tif !ok || now.After(tracker.resetAt) {\n"
        "\t\tg.rollbacks[workflowID] = &workflowRollbackTracker{\n"
        "\t\t\tcount:   1,\n"
        "\t\t\tresetAt: now.Add(g.cfg.RollbackRateWindow),\n"
        "\t\t}\n"
        "\t} else {\n"
        "\t\ttracker.count++\n"
        "\t\tif tracker.count > g.cfg.MaxRollbacksPerWorkflow {\n"
        "\t\t\treturn fmt.Errorf(\"%w: workflow %s exceeded rollback limit (%d per %v)\",\n"
        "\t\t\t\tErrExecutionNotPermitted, workflowID, g.cfg.MaxRollbacksPerWorkflow, g.cfg.RollbackRateWindow)\n"
        "\t\t}\n"
        "\t}\n"
        "\n"
        "\t// Check per-caller limit\n"
        "\tif caller != \"\" && g.cfg.MaxRollbacksPerCaller > 0 {\n"
        "\t\tct, ok := g.callerRollbacks[caller]\n"
        "\t\tif !ok || now.After(ct.resetAt) {\n"
        "\t\t\tg.callerRollbacks[caller] = &callerRollbackTracker{\n"
        "\t\t\t\tcount:   1,\n"
        "\t\t\t\tresetAt: now.Add(g.cfg.RollbackRateWindow),\n"
        "\t\t\t}\n"
        "\t\t} else {\n"
        "\t\t\tct.count++\n"
        "\t\t\tif ct.count > g.cfg.MaxRollbacksPerCaller {\n"
        "\t\t\t\treturn fmt.Errorf(\"%w: caller %s exceeded global rollback limit (%d per %v)\",\n"
        "\t\t\t\t\tErrExecutionNotPermitted, caller, g.cfg.MaxRollbacksPerCaller, g.cfg.RollbackRateWindow)\n"
        "\t\t\t}\n"
        "\t\t}\n"
        "\t}\n"
        "\n"
        "\treturn nil\n"
        "}\n",
        "TestHistoricalRollbackRejectedCallerCannotConsumeWorkflowBudget/caller=1/workflow=1",
        r"rejected caller consumed independent admission 1/1:",
        "rejected caller consumed independent admission %d/%d:",
    ),
    # HC-20: restore the authenticated pre-repair function, not a guessed HMAC bypass.
    Case(
        "plugin-hmac-discarded-result", "pkg/runtime/security/pluginsec.go",
        "pkg/runtime/security/pluginsec_test.go",
        "TestHistoricalPluginSignatureAuthenticatesFileBytes",
        "func (pv *PluginVerifier) VerifySignature(pluginPath string, expectedSigner string) error {\n\tpv.mu.RLock()\n\tsignerKey, exists := pv.trustedSigners[expectedSigner]\n\tpv.mu.RUnlock()\n\n\tif !exists {\n\t\treturn fmt.Errorf(\"unknown signer: %s\", expectedSigner)\n\t}\n\n\t// Read the plugin file\n\tdata, err := os.ReadFile(pluginPath)\n\tif err != nil {\n\t\treturn fmt.Errorf(\"read plugin %s: %w\", pluginPath, err)\n\t}\n\n\tif len(data) == 0 {\n\t\treturn fmt.Errorf(\"plugin file is empty\")\n\t}\n\tif len(data) < 32 {\n\t\treturn fmt.Errorf(\"plugin file too short to contain signature\")\n\t}\n\n\t// Strip the last 32 bytes — those are the embedded HMAC-SHA256 signature\n\tpluginData := data[:len(data)-32]\n\tembeddedSig := data[len(data)-32:]\n\n\t// Compute expected HMAC of the remaining data\n\tmac := hmac.New(sha256.New, signerKey)\n\tmac.Write(pluginData)\n\texpectedSig := mac.Sum(nil)\n\n\tif !hmac.Equal(expectedSig, embeddedSig) {\n\t\treturn fmt.Errorf(\"plugin signature mismatch for signer %s\", expectedSigner)\n\t}\n\treturn nil\n}\n",
        "func (pv *PluginVerifier) VerifySignature(pluginPath string, expectedSigner string) error {\n\tpv.mu.RLock()\n\tsignerKey, exists := pv.trustedSigners[expectedSigner]\n\tpv.mu.RUnlock()\n\n\tif !exists {\n\t\treturn fmt.Errorf(\"unknown signer: %s\", expectedSigner)\n\t}\n\n\t// Read the plugin file\n\tdata, err := os.ReadFile(pluginPath)\n\tif err != nil {\n\t\treturn fmt.Errorf(\"read plugin %s: %w\", pluginPath, err)\n\t}\n\n\t// The expected signer key is used to verify the hash of the plugin\n\tmac := hmac.New(sha256.New, signerKey)\n\tmac.Write(data)\n\texpected := mac.Sum(nil)\n\n\t// In production, the signature would be embedded in the plugin file\n\t// For now, we verify by recomputing the hash\n\tif len(data) == 0 {\n\t\treturn fmt.Errorf(\"plugin file is empty\")\n\t}\n\n\t_ = expected\n\treturn nil\n}\n",
        "TestHistoricalPluginSignatureAuthenticatesFileBytes/key=0/bytes=0",
        r"modified plugin tag byte 0 bit 0 accepted",
        "modified plugin tag byte %d bit %d",
        history={"claim_id": "HC-20", "ledger": {"path": "reality/history-properties.json", "sha256": "c3bc184331342af610465bdce4ff5a540766e38ad112ff1bb6fa23786a428dbe", "json_pointer": "/additional_commit_repairs/19"}, "previous_commit": "4c0d825006615273d4c44ac52f37c853fabafa12", "repair_commit": "1badc40a05221ba1b1c1a116c5bd74594a576e06", "historical_git_blob_sha1": "26dbf3b1b6b5fe30591e05a0aa20ccebfe4953e4", "historical_source_sha256": "d6bd37f9d3ba9564eda25b1fe62c3a7251e35df16901a13e3e4a5c5eb680ba27", "historical_function_sha256": "611b4804b5c2e3c4bfe40cf9f66e33ff5f1f022f20dc366ec7e91e0499cdded3", "repair_git_blob_sha1": "40d9314c547d4b76d0e643d7b0b978d9b748af54", "fixed_function_sha256": "76468d2e617d2e3a52087c3085fd49d65e4ff0c222586d13f56ad7ed76818b8b", "authoring_source_sha256": "efc7d98343569b57e53d31b286325c2745f4e744c0f18d20f9c7f3b53d454ab3", "authoring_test_sha256": "03bd84ddbd4e5874f5c142173a39fb01464ce93e3474e89683737a5f3ab89df1", "restoration": "Exact historical VerifySignature function only; other code in the temporary clone remains current.", "assertion_scope": "The key=0/bytes=0 subtest must reject the first tag-bit mutation; historical code instead discards the HMAC result and accepts it.", "execution_status": "Not executed by this authoring task; fixed named pass and exact mutant assertion failure are required at evaluation."},
    ),
)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def manifest(files):
    return [{"path": name, "bytes": len(body), "sha256": sha(body)}
            for name, body in sorted(files.items())]


def source_digest(files):
    return sha(canonical(manifest(files)))


def within(path, parent):
    try:
        path.relative_to(parent)
        return True
    except ValueError:
        return False


def snapshot(root):
    """Copy current bytes, including uncommitted Go files; reject hidden dependencies."""
    paths = [root / "go.mod"]
    if (root / "go.sum").exists() or (root / "go.sum").is_symlink():
        paths.append(root / "go.sum")
    for name in SOURCE_DIRS:
        directory = root / name
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError("missing or linked source directory: " + name)
        for current, dirs, names in os.walk(directory, followlinks=False):
            for entry in sorted(dirs + names):
                path = Path(current) / entry
                if path.is_symlink():
                    raise ValueError("linked source input: " + path.relative_to(root).as_posix())
            for entry in sorted(names):
                path = Path(current) / entry
                if path.suffix != ".go":
                    raise ValueError("unsupported non-Go source input: " + path.relative_to(root).as_posix())
                paths.append(path)
    if len(paths) > MAX_FILES:
        raise ValueError("source file limit exceeded")
    files, total = {}, 0
    for path in sorted(paths):
        name = path.relative_to(root).as_posix()
        before = path.lstat()
        if not stat.S_ISREG(before.st_mode) or before.st_size > MAX_FILE:
            raise ValueError("nonregular or oversized source input: " + name)
        with path.open("rb") as stream:
            opened = os.fstat(stream.fileno())
            body = stream.read(MAX_FILE + 1)
            closed = os.fstat(stream.fileno())
        after = path.lstat()
        signatures = {(s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns)
                      for s in (before, opened, closed, after)}
        if len(signatures) != 1 or len(body) != before.st_size:
            raise ValueError("source changed during read: " + name)
        if path.suffix == ".go" and re.search(rb"(?m)^\s*//go:embed\b", body):
            raise ValueError("embedded inputs require an explicit snapshot policy: " + name)
        total += len(body)
        if len(body) > MAX_FILE or total > MAX_SOURCE:
            raise ValueError("source byte limit exceeded")
        files[name] = body
    return files


def changed_files(before, after):
    return [name for name in sorted(before.keys() | after.keys())
            if before.get(name) != after.get(name)]


def materialize(files, target):
    target.mkdir()
    for name in SOURCE_DIRS:
        (target / name).mkdir()
    for name, body in files.items():
        path = target / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)


def mutation(case, files):
    body = files[case.source]
    before, after = case.before.encode(), case.after.encode()
    if body.count(before) != 1:
        raise ValueError("mutation anchor must occur exactly once: " + case.source)
    test = files[case.test_file]
    if test.count(("\nfunc " + case.test + "(").encode()) != 1:
        raise ValueError("named test must exist exactly once: " + case.test)
    if case.witness.encode() not in test:
        raise ValueError("expected assertion fixture changed: " + case.test_file)
    mutated = dict(files)
    mutated[case.source] = body.replace(before, after, 1)
    if changed_files(files, mutated) != [case.source]:
        raise ValueError("mutation did not change exactly the declared source file")
    return mutated


def environment(work, cpus):
    # Do not forward provider keys, SSH configuration, Go env files, or user flags.
    env = {"PATH": os.environ.get("PATH", os.defpath), "LANG": "C", "LC_ALL": "C",
           "HOME": str(work / "home"), "TMPDIR": str(work / "tmp"),
           "GOCACHE": str(work / "go-cache"), "GOMODCACHE": str(work / "go-mod-cache"),
           "GOENV": "off", "GOWORK": "off", "GOFLAGS": "", "GOTOOLCHAIN": "local",
           "GOPROXY": "off", "GOSUMDB": "off", "GOMAXPROCS": str(cpus)}
    for key in ("HOME", "TMPDIR", "GOCACHE", "GOMODCACHE"):
        Path(env[key]).mkdir()
    return env


def execute(argv, cwd, env, wall_timeout, limit=MAX_LOG):
    """Capture bounded bytes and actual child intervals; kill its process group on abort."""
    started, clock = time.time_ns(), time.monotonic()
    result = {"argv": argv, "cwd": str(cwd), "started_unix_ns": started,
              "returncode": None, "stop_reason": None}
    output = bytearray()
    process = None

    def kill():
        if process is not None:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

    try:
        process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                   shell=False, start_new_session=True)
        result["pid"] = process.pid
        with selectors.DefaultSelector() as poller:
            os.set_blocking(process.stdout.fileno(), False)
            poller.register(process.stdout, selectors.EVENT_READ)
            aborted = None
            while poller.get_map() or process.poll() is None:
                now = time.monotonic()
                if result["stop_reason"] is None and now - clock >= wall_timeout:
                    result["stop_reason"] = "wall_timeout"
                    aborted = now
                    kill()
                if aborted is not None and now - aborted > 2:
                    break
                for key, _ in poller.select(0.1):
                    chunk = os.read(key.fd, 65536)
                    if not chunk:
                        poller.unregister(key.fileobj)
                        continue
                    remaining = limit - len(output)
                    output.extend(chunk[:remaining])
                    if len(chunk) > remaining and result["stop_reason"] is None:
                        result["stop_reason"] = "output_limit"
                        aborted = time.monotonic()
                        kill()
            if poller.get_map() and result["stop_reason"] is None:
                result["stop_reason"] = "output_pipe_not_closed"
                kill()
        result["returncode"] = process.wait(timeout=3)
    except (OSError, subprocess.SubprocessError) as error:
        result["stop_reason"] = "execution_error"
        result["error"] = str(error)
    finally:
        if process is not None:
            kill()  # Reap any descendants retaining the process group after go exits.
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                result["stop_reason"] = "unreaped_process"
            process.stdout.close()
        result["ended_unix_ns"] = time.time_ns()
        result["elapsed_seconds"] = time.monotonic() - clock
    result.update(log=output.decode("utf-8", errors="replace"),
                  captured_log_bytes=len(output), captured_log_sha256=sha(output))
    return result


INFRASTRUCTURE = re.compile(
    r"panic:|fatal error:|WARNING: DATA RACE|runtime: out of memory|"
    r"runtime: failed to create new OS thread|signal: (?:killed|segmentation fault)|"
    r"\[build failed\]|resource temporarily unavailable|no space left on device",
    re.IGNORECASE,
)


def classify(run, case, package):
    """An exit code alone, a skip, or an unrelated failure is never a mutation kill."""
    evidence = {"classification": "infrastructure_failure", "reason": "incomplete_go_test_events",
                "test_events": [], "matching_assertions": []}
    if run["stop_reason"] is not None:
        evidence["reason"] = run["stop_reason"]
        return evidence
    events, text = [], []
    for line in run["log"].splitlines():
        try:
            event = json.loads(line)
        except (ValueError, TypeError):
            evidence["reason"] = "non_json_go_output"
            return evidence
        if not isinstance(event, dict) or event.get("Package") != package:
            evidence["reason"] = "unexpected_package_or_build_event"
            return evidence
        events.append(event)
        text.append(str(event.get("Output", "")))
        if event.get("Action") != "output":
            evidence["test_events"].append(event)
        test = event.get("Test", "")
        if test and test != case.test and not test.startswith(case.test + "/"):
            evidence["reason"] = "unrelated_test_executed"
            return evidence
        if (test == case.assertion_test and event.get("Action") == "output"
                and re.search(case.assertion, str(event.get("Output", "")))):
            evidence["matching_assertions"].append(event["Output"])
    if INFRASTRUCTURE.search("".join(text)):
        evidence["reason"] = "panic_race_build_or_resource_failure"
        return evidence
    actions = lambda test: [e.get("Action") for e in events if e.get("Test", "") == test]
    top, pkg, witness = actions(case.test), actions(""), actions(case.assertion_test)
    if top.count("run") != 1 or "skip" in top:
        evidence["reason"] = "named_test_did_not_run_once"
        return evidence
    terminals = lambda values: [v for v in values if v in ("pass", "fail", "skip")]
    failures = [e for e in events if e.get("Action") == "fail" and e.get("Test")]
    if (run["returncode"] == 0 and terminals(top) == ["pass"]
            and terminals(pkg) == ["pass"] and not failures):
        evidence.update(classification="pass", reason="named_test_and_package_passed")
    elif (run["returncode"] == 1 and terminals(top) == ["fail"]
          and terminals(pkg) == ["fail"] and witness.count("run") == 1
          and terminals(witness) == ["fail"] and evidence["matching_assertions"]):
        evidence.update(classification="targeted_failure", reason="expected_named_assertion_failed")
    elif (run["returncode"] == 1 and terminals(top) == ["fail"]
          and terminals(pkg) == ["fail"]):
        evidence.update(classification="unexpected_test_failure", reason="expected_assertion_not_observed")
    return evidence


def run_test(go, case, module, files, target, env, args):
    materialize(files, target)
    command = [go, "test", "-json", "-count=1", "-p", "1", "-parallel", "1",
               "-mod=readonly", "-run", "^" + case.test + "$",
               "-timeout", str(args.test_timeout) + "s"]
    if args.race:
        command.append("-race")
    command.append(case.package)
    run = execute(command, target, env, args.wall_timeout)
    run.update(classify(run, case, module + "/" + case.package[2:]))
    run["source_digest"] = source_digest(files)
    try:
        after = snapshot(target)
        changes = changed_files(files, after)
        run["source_unchanged_after_test"] = not changes
        run["source_changes"] = changes
        if changes:
            run.update(classification="infrastructure_failure", reason="test_modified_source_inputs")
    except (OSError, ValueError) as error:
        run.update(classification="infrastructure_failure", reason="source_integrity_check_failed",
                   source_integrity_error=str(error))
    return run


def run_case(case, files, work, go, module, env, args):
    report = {"case": case.name, "status": "infrastructure_failure", "test": case.test,
              "package": case.package, "assertion_test": case.assertion_test,
              "expected_assertion_regex": case.assertion,
              "parent_files": manifest({p: files[p] for p in (case.source, case.test_file) if p in files})}
    if case.history is not None:
        report["history"] = case.history
    try:
        changed = mutation(case, files)
        report["mutation"] = {
            "path": case.source, "before_sha256": sha(files[case.source]),
            "after_sha256": sha(changed[case.source]), "changed_files": changed_files(files, changed),
            "diff": "".join(difflib.unified_diff(
                files[case.source].decode().splitlines(keepends=True),
                changed[case.source].decode().splitlines(keepends=True),
                fromfile="fixed/" + case.source, tofile="mutant/" + case.source)),
        }
        location = work / case.name
        location.mkdir()
        report["fixed"] = run_test(go, case, module, files, location / "fixed", env, args)
        if report["fixed"]["classification"] != "pass":
            report["status"] = ("infrastructure_failure" if report["fixed"]["classification"] ==
                                "infrastructure_failure" else "baseline_failure")
            report["mutant_not_run"] = "fixed named test did not pass"
            return report
        report["mutant"] = run_test(go, case, module, changed, location / "mutant", env, args)
        report["status"] = {
            "targeted_failure": "killed", "pass": "survived",
            "unexpected_test_failure": "unexpected_test_failure",
            "infrastructure_failure": "infrastructure_failure",
        }[report["mutant"]["classification"]]
    except (OSError, ValueError, KeyError, UnicodeError) as error:
        report["error"] = str(error)
    return report


def security_omission(files):
    body = files.get(SECURITY_SOURCE, b"")
    noop = b"func (zt *ZTEngine) InvalidateCache(tokenStr string) {}" in body
    return {
        "case": "security-cache", "status": "omitted", "executed": False,
        "reason": ("Authorization decision cache was removed; the compatibility invalidator is a no-op. "
                   "Recreating a cache is not a bounded reversion of the current implementation."
                   if noop else "No supported single-anchor cache-reuse mutation exists for this source."),
        "observed_noop_invalidator": noop,
        "existing_regression_test": "TestZTEngineRequestIsolationMatrix",
        "parent_files": manifest({p: files[p] for p in (SECURITY_SOURCE, SECURITY_TEST) if p in files}),
    }


def scheduler_history_omission(files):
    """Do not turn the FCTR-002 prose claim into an invented historical implementation."""
    paths = ("pkg/runtime/scheduler/scheduler.go",
             "pkg/runtime/scheduler/scheduler_properties_test.go")
    return {
        "case": "scheduler-current-worker-nil", "status": "omitted", "executed": False,
        "claim_id": "FCTR-002",
        "reason": ("The pinned ledger describes currentWorker always returning nil but explicitly "
                   "provides no isolated pre-fix/post-fix pair. No byte-pinned nil implementation "
                   "was established within the five evidence reads; no implementation was guessed."),
        "ledger": {"path": "reality/history-properties.json",
                   "sha256": "c3bc184331342af610465bdce4ff5a540766e38ad112ff1bb6fa23786a428dbe",
                   "json_pointer": "/historical_core_claims/0"},
        "historical_report_blob_sha1": "6c5bd943c868b0ee351e749864a7810b5b475782",
        "report_blob_inspected_by_this_change": False,
        "first_available_source_blob_sha1": "50410eb3b460f56a0ea997aa23c307bd1caa0d91",
        "first_available_blob_is_pre_fix_evidence": False,
        "existing_regression_test": "TestHistoricalNestedLocalPublicationConservesTasks",
        "parent_files": manifest({p: files[p] for p in paths if p in files}),
    }


def find_go(explicit):
    candidates = [explicit] if explicit else [shutil.which("go"),
        "/tmp/fabric-audit-tools/go/bin/go", "/usr/local/go/bin/go", "/opt/go/bin/go",
        str(Path.home() / "go/bin/go")]
    for candidate in candidates:
        if candidate and Path(candidate).is_file() and os.access(candidate, os.X_OK):
            return str(Path(candidate).resolve())
    raise ValueError("Go executable unavailable; pass --go with an existing cluster toolchain path")


def evaluate(args):
    root = args.root.resolve()
    report = {"schema": 1, "tool": "regression_mutations", "host": socket.gethostname(),
              "source_root": str(root), "started_unix_ns": time.time_ns(), "cases": [],
              "evaluation_executed": False, "tool_sha256": sha(Path(__file__).read_bytes()),
              "policy": "fixed named pass, then expected named assertion failure; no retries or inferred kills"}
    work = None
    files = None
    exit_code = 2
    try:
        if os.name != "posix":
            raise ValueError("run on the Linux cluster; process-group cleanup requires POSIX")
        files = snapshot(root)
        if snapshot(root) != files:
            raise ValueError("parent source changed while freezing snapshot")
        report.update(source_digest=source_digest(files), source_manifest=manifest(files))
        selected = set(args.case or [c.name for c in CASES] +
                       ["security-cache", "scheduler-current-worker-nil"])
        if "security-cache" in selected:
            report["cases"].append(security_omission(files))
        if "scheduler-current-worker-nil" in selected:
            report["cases"].append(scheduler_history_omission(files))
        active = [c for c in CASES if c.name in selected]
        if not active:
            raise ValueError("no executable mutation selected; requested unsupported historical cases are explicitly omitted")
        parent = args.work_parent.resolve() if args.work_parent else Path(tempfile.gettempdir()).resolve()
        if within(parent, root):
            raise ValueError("temporary work directory must be outside the source repository")
        work = Path(tempfile.mkdtemp(prefix="fabric-regressions-", dir=parent))
        env = environment(work, args.cpus)
        module_match = re.search(rb"(?m)^module\s+([^\s]+)\s*$", files["go.mod"])
        version_match = re.search(rb"(?m)^go\s+(\d+\.\d+\.\d+)\s*$", files["go.mod"])
        if not module_match or not version_match:
            raise ValueError("module path and exact Go version are required in go.mod")
        module, version = module_match[1].decode(), version_match[1].decode()
        go = find_go(args.go)
        report["toolchain"] = execute([go, "version"], work, env, 10, limit=16384)
        if (report["toolchain"]["returncode"] != 0 or report["toolchain"]["stop_reason"] is not None
                or not re.fullmatch(r"go version go" + re.escape(version) + r" linux/\S+\n?",
                                    report["toolchain"]["log"])):
            raise ValueError("Go version must exactly match go.mod on Linux; automatic downloads are disabled")
        for case in active:
            report["cases"].append(run_case(case, files, work, go, module, env, args))
        states = [c["status"] for c in report["cases"] if c["status"] != "omitted"]
        exit_code = 2 if "infrastructure_failure" in states else (0 if all(s == "killed" for s in states) else 1)
    except (OSError, ValueError, KeyError) as error:
        report["error"] = str(error)
    finally:
        if files is not None:
            try:
                after = snapshot(root)
                changes = changed_files(files, after)
                report["parent_source_unchanged"] = not changes
                report["parent_changed_files"] = changes
                report["parent_digest_after"] = source_digest(after)
                if changes:
                    exit_code = 2
            except (OSError, ValueError) as error:
                report["parent_source_unchanged"] = False
                report["parent_check_error"] = str(error)
                exit_code = 2
        runs = [c[phase] for c in report["cases"] for phase in ("fixed", "mutant") if phase in c]
        report["test_processes_started"] = sum("pid" in r for r in runs)
        report["named_test_runs_observed"] = sum(
            e.get("Action") == "run" and e.get("Test") == c["test"]
            for c in report["cases"] for phase in ("fixed", "mutant") if phase in c
            for e in c[phase].get("test_events", []))
        report["evaluation_executed"] = bool(report["named_test_runs_observed"])
        report["counts"] = {status: sum(c["status"] == status for c in report["cases"])
                            for status in ("killed", "survived", "baseline_failure", "unexpected_test_failure",
                                           "infrastructure_failure", "omitted")}
        if work is not None:
            if args.keep_work:
                report["retained_work_directory"] = str(work)
            else:
                try:
                    shutil.rmtree(work)
                except OSError as error:
                    report["cleanup_error"] = str(error)
                    exit_code = 2
        report["ended_unix_ns"] = time.time_ns()
        report["exit_code"] = exit_code
    return report, exit_code


class SelfTests(unittest.TestCase):
    """Classifier controls are fixtures, never reported as executed Go regressions."""

    def receipt(self, result="fail", message="encryption requirement lost: <nil>", test=None, code=1):
        case = CASES[1]
        test = test or case.test
        events = [{"Action": "start", "Package": "p"},
                  {"Action": "run", "Package": "p", "Test": test},
                  {"Action": "output", "Package": "p", "Test": test, "Output": message + "\n"},
                  {"Action": result, "Package": "p", "Test": test},
                  {"Action": result, "Package": "p"}]
        return {"returncode": code, "stop_reason": None,
                "log": "\n".join(json.dumps(e) for e in events)}

    def test_expected_assertion_kills_only_named_test(self):
        self.assertEqual(classify(self.receipt(), CASES[1], "p")["classification"], "targeted_failure")
        wrong = self.receipt(test="TestOther")
        self.assertEqual(classify(wrong, CASES[1], "p")["classification"], "infrastructure_failure")
        other_assertion = self.receipt(message="listener failed")
        self.assertEqual(classify(other_assertion, CASES[1], "p")["classification"], "unexpected_test_failure")

    def test_panics_timeouts_build_errors_are_not_kills(self):
        for message in ("panic: test timed out after 30s", "WARNING: DATA RACE",
                        "encryption requirement lost: panic: broken", "[build failed]"):
            self.assertEqual(classify(self.receipt(message=message), CASES[1], "p")["classification"],
                             "infrastructure_failure")
        for reason in ("wall_timeout", "output_limit", "execution_error"):
            run = self.receipt()
            run["stop_reason"] = reason
            self.assertEqual(classify(run, CASES[1], "p")["classification"], "infrastructure_failure")
        run = {"returncode": 1, "stop_reason": None, "log": "# build error\n"}
        self.assertEqual(classify(run, CASES[1], "p")["classification"], "infrastructure_failure")

    def test_baseline_requires_named_pass(self):
        run = self.receipt(result="pass", code=0, message="PASS")
        self.assertEqual(classify(run, CASES[1], "p")["classification"], "pass")
        for result in ("skip", "fail"):
            self.assertNotEqual(classify(self.receipt(result=result, code=0), CASES[1], "p")["classification"],
                                "pass")
        run["log"] = json.dumps({"Action": "pass", "Package": "p"})
        self.assertEqual(classify(run, CASES[1], "p")["classification"], "infrastructure_failure")

    def test_subtest_message_and_failure_are_both_required(self):
        case = CASES[2]
        events = [{"Action": "run", "Package": "p", "Test": case.test},
                  {"Action": "run", "Package": "p", "Test": case.assertion_test},
                  {"Action": "output", "Package": "p", "Test": case.assertion_test,
                   "Output": "fabric_tasks_started_total = 121, want 111\n"},
                  {"Action": "fail", "Package": "p", "Test": case.assertion_test},
                  {"Action": "fail", "Package": "p", "Test": case.test},
                  {"Action": "fail", "Package": "p"}]
        run = {"returncode": 1, "stop_reason": None, "log": "\n".join(map(json.dumps, events))}
        self.assertEqual(classify(run, case, "p")["classification"], "targeted_failure")
        events[2]["Test"] = case.test
        run["log"] = "\n".join(map(json.dumps, events))
        self.assertEqual(classify(run, case, "p")["classification"], "unexpected_test_failure")

    def test_rollback_admission_requires_exact_subtest_assertion(self):
        case = next(c for c in CASES if c.name == "rollback-admission")
        self.assertEqual(case.assertion_test,
                         "TestHistoricalRollbackRejectedCallerCannotConsumeWorkflowBudget/caller=1/workflow=1")
        events = [{"Action": "run", "Package": "p", "Test": case.test},
                  {"Action": "run", "Package": "p", "Test": case.assertion_test},
                  {"Action": "output", "Package": "p", "Test": case.assertion_test,
                   "Output": "rejected caller consumed independent admission 1/1: workflow limit\n"},
                  {"Action": "fail", "Package": "p", "Test": case.assertion_test},
                  {"Action": "fail", "Package": "p", "Test": case.test},
                  {"Action": "fail", "Package": "p"}]
        run = {"returncode": 1, "stop_reason": None, "log": "\n".join(map(json.dumps, events))}
        self.assertEqual(classify(run, case, "p")["classification"], "targeted_failure")
        for wrong_test in (case.test, case.test + "/caller=1/workflow=2"):
            events[2]["Test"] = wrong_test
            run["log"] = "\n".join(map(json.dumps, events))
            self.assertEqual(classify(run, case, "p")["classification"], "unexpected_test_failure")
        events[2]["Test"] = case.assertion_test
        events[2]["Output"] = "listener failed\n"
        run["log"] = "\n".join(map(json.dumps, events))
        self.assertEqual(classify(run, case, "p")["classification"], "unexpected_test_failure")

    def test_anchors_fail_closed_and_do_not_change_parent(self):
        for case in CASES:
            original = {case.source: case.before.encode(),
                        case.test_file: ("\nfunc " + case.test + "(t *testing.T) {\n// " + case.witness).encode()}
            before = dict(original)
            changed = mutation(case, original)
            self.assertEqual(original, before)
            self.assertEqual(changed_files(original, changed), [case.source])
            with self.assertRaises(ValueError):
                mutation(case, {**original, case.source: original[case.source] * 2})
            with self.assertRaises(ValueError):
                mutation(case, {**original, case.source: b"anchor removed"})

    def test_digest_binds_paths_and_contents(self):
        a = {"go.mod": b"module p\n", "pkg/a.go": b"package a\n"}
        self.assertEqual(source_digest(a), source_digest(dict(reversed(list(a.items())))))
        self.assertNotEqual(source_digest(a), source_digest({**a, "pkg/a.go": b"package b\n"}))
        self.assertNotEqual(source_digest({"a": b"x"}), source_digest({"b": b"x"}))

    def test_source_copy_and_security_omission(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "parent"
            root.mkdir()
            (root / "go.mod").write_bytes(b"module p\n\ngo 1.26.3\n")
            for name in SOURCE_DIRS:
                (root / name).mkdir()
            (root / "pkg/a.go").write_bytes(b"package a\n")
            original = snapshot(root)
            materialize(original, Path(temp) / "copy")
            (Path(temp) / "copy/pkg/a.go").write_bytes(b"package b\n")
            self.assertEqual(snapshot(root), original)
            self.assertNotEqual(source_digest(snapshot(Path(temp) / "copy")), source_digest(original))
            (root / "pkg/private.txt").write_text("not a source input")
            with self.assertRaises(ValueError):
                snapshot(root)
        omission = security_omission({SECURITY_SOURCE:
            b"func (zt *ZTEngine) InvalidateCache(tokenStr string) {}"})
        self.assertEqual(omission["status"], "omitted")
        self.assertFalse(omission["executed"])

    @unittest.skipUnless(os.name == "posix", "cluster symlink semantics")
    def test_snapshot_rejects_symlinks_and_embedded_inputs(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "go.mod").write_bytes(b"module p\n\ngo 1.26.3\n")
            for name in SOURCE_DIRS:
                (root / name).mkdir()
            source = root / "pkg/a.go"
            source.symlink_to(root / "go.mod")
            with self.assertRaisesRegex(ValueError, "linked source input"):
                snapshot(root)
            source.unlink()
            source.write_bytes(b"package a\n//go:embed private.txt\n")
            with self.assertRaisesRegex(ValueError, "embedded inputs"):
                snapshot(root)


    def test_historical_hmac_exact_assertion_and_baseline_fixtures(self):
        case = next(c for c in CASES if c.name == "plugin-hmac-discarded-result")
        self.assertEqual(case.assertion_test,
                         "TestHistoricalPluginSignatureAuthenticatesFileBytes/key=0/bytes=0")

        def fixture(result="fail", message="modified plugin tag byte 0 bit 0 accepted", code=1):
            events = [{"Action": "run", "Package": "p", "Test": case.test},
                      {"Action": "run", "Package": "p", "Test": case.assertion_test},
                      {"Action": "output", "Package": "p", "Test": case.assertion_test,
                       "Output": message + "\n"},
                      {"Action": result, "Package": "p", "Test": case.assertion_test},
                      {"Action": result, "Package": "p", "Test": case.test},
                      {"Action": result, "Package": "p"}]
            return {"returncode": code, "stop_reason": None,
                    "log": "\n".join(map(json.dumps, events))}

        self.assertEqual(classify(fixture(), case, "p")["classification"], "targeted_failure")
        self.assertEqual(classify(fixture("pass", "PASS", 0), case, "p")["classification"], "pass")
        self.assertNotEqual(classify(fixture("skip", "SKIP", 0), case, "p")["classification"], "pass")
        for message in ("different assertion", "modified plugin body byte 0 bit 0 accepted"):
            self.assertEqual(classify(fixture(message=message), case, "p")["classification"],
                             "unexpected_test_failure")
        for wrong_test in (case.test, case.test + "/key=1/bytes=0"):
            run = fixture()
            events = [json.loads(line) for line in run["log"].splitlines()]
            events[2]["Test"] = wrong_test
            run["log"] = "\n".join(map(json.dumps, events))
            self.assertEqual(classify(run, case, "p")["classification"], "unexpected_test_failure")
        for message in ("[build failed]", "WARNING: DATA RACE", "panic: broken"):
            self.assertEqual(classify(fixture(message=message), case, "p")["classification"],
                             "infrastructure_failure")
        self.assertNotEqual(classify(fixture(code=2), case, "p")["classification"], "targeted_failure")

    def test_historical_hmac_function_pin_and_truthful_scheduler_omission(self):
        case = next(c for c in CASES if c.name == "plugin-hmac-discarded-result")
        self.assertEqual(sha(case.before.encode()), case.history["fixed_function_sha256"])
        self.assertEqual(sha(case.after.encode()), case.history["historical_function_sha256"])
        self.assertEqual(case.history["historical_git_blob_sha1"],
                         "26dbf3b1b6b5fe30591e05a0aa20ccebfe4953e4")
        self.assertIn("\tmac.Write(data)\n", case.after)
        self.assertIn("\t_ = expected\n\treturn nil\n", case.after)
        original = {case.source: case.before.encode(),
                    case.test_file: ("\nfunc " + case.test + "(t *testing.T) {\n// " + case.witness).encode()}
        changed = mutation(case, original)
        self.assertEqual(changed[case.source], case.after.encode())
        self.assertEqual(original[case.source], case.before.encode())
        omission = scheduler_history_omission({})
        self.assertEqual(omission["claim_id"], "FCTR-002")
        self.assertEqual(omission["status"], "omitted")
        self.assertFalse(omission["executed"])
        self.assertNotIn("scheduler-current-worker-nil", [c.name for c in CASES])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--case", action="append", choices=[c.name for c in CASES] +
                        ["security-cache", "scheduler-current-worker-nil"])
    parser.add_argument("--go", help="existing Linux Go executable; no toolchain installation")
    parser.add_argument("--cpus", type=int, default=1, help="GOMAXPROCS; build/test package parallelism stays 1")
    parser.add_argument("--test-timeout", type=int, default=30, help="Go test timeout in seconds")
    parser.add_argument("--wall-timeout", type=int, default=240, help="per-process timeout including compilation")
    parser.add_argument("--work-parent", type=Path, help="temporary directory outside the source repository")
    parser.add_argument("--keep-work", action="store_true", help="retain isolated copies for inspection")
    parser.add_argument("--race", action="store_true")
    parser.add_argument("--self-test", action="store_true", help="only run classifier and snapshot unit tests")
    args = parser.parse_args()
    if args.self_test:
        result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(SelfTests))
        return 0 if result.wasSuccessful() else 1
    if not 1 <= args.cpus <= 256 or not 1 <= args.test_timeout < args.wall_timeout <= 3600:
        parser.error("require 1..256 CPUs and 1 <= test-timeout < wall-timeout <= 3600")
    report, code = evaluate(args)
    print(json.dumps(report, sort_keys=True, indent=2))
    return code


if __name__ == "__main__":
    sys.exit(main())
