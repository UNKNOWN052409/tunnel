import argparse
import base64
import json
import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

from common import ROOT, OUT, go_env, run, save, receipt
from current_check import source_receipt as current_source_receipt
from current_inventory import scan as current_text_scan, validate as validate_text_inventory
from restore_inputs import restore


FUZZ_TARGETS = (
    ("./pkg/runtime/memory", "FuzzBufferCursor"),
    ("./pkg/runtime/memory", "FuzzBufferGrowPreservesData"),
    ("./pkg/runtime/memory", "FuzzBufferPoolCapacityAndReset"),
    ("./pkg/runtime/memory", "FuzzSlabLiveAllocationsNeverAlias"),
    ("./pkg/runtime/memory", "FuzzHistoricalSlabFreeRecyclesExhaustedCapacity"),
    ("./pkg/runtime/config", "FuzzConfigIntegerParsing"),
    ("./pkg/runtime/config", "FuzzConfigDiffTypedSymmetry"),
    ("./pkg/runtime/config", "FuzzConfigHistoryBoundedMonotonic"),
    ("./pkg/runtime/security", "FuzzAPIKeyOwnership"),
    ("./pkg/runtime/scheduler", "FuzzSchedulerAcceptedTasksExecute"),
    ("./pkg/runtime/security", "FuzzZTEngineRequestIsolation"),
    ("./pkg/runtime/scheduler", "FuzzShardedQueueConservesTasks"),
    ("./pkg/runtime/observability", "FuzzHealthPropertiesObservationState"),
    ("./pkg/runtime/acceleration", "FuzzSoftwareCopyFallbackOwnership"),
    ("./pkg/runtime/distributed", "FuzzMembershipSelectionAlwaysReturnsAnEligibleNode"),
    ("./pkg/runtime/resilience", "FuzzRecoveryUnavailableCannotClaimSuccess"),
    ("./internal/realitylab", "FuzzExactQuery"),
)
SCHEDULER_AFFINITY_TESTS = (
    "TestShardedQueueConstructorBounds",
    "TestShardedQueueConservationMatrix",
    "TestShardedQueueConcurrentConservation",
    "FuzzShardedQueueConservesTasks",
)


def python_syntax(root=ROOT):
    """Compile bytes without importing modules or writing bytecode caches."""
    hashes, errors = {}, []
    for relative in ("tools/audit", "tools/reality"):
        directory = root / relative
        if not directory.is_dir():
            errors.append(dict(path=relative, error="missing Python source directory"))
            continue
        for path in sorted(directory.rglob("*.py")):
            name = path.relative_to(root).as_posix()
            try:
                source = path.read_bytes()
                hashes[name] = hashlib.sha256(source).hexdigest()
                compile(source, name, "exec", dont_inherit=True)
            except (OSError, SyntaxError, ValueError) as error:
                errors.append(dict(path=name, error=str(error), line=getattr(error, "lineno", None)))
    return dict(code=int(bool(errors)), checked=len(hashes), errors=errors, source_sha256=hashes)


def scheduler_affinity():
    """Pin this dispatcher and its children; never label an unsupported run a pass."""
    get_affinity = getattr(os, "sched_getaffinity", None)
    set_affinity = getattr(os, "sched_setaffinity", None)
    if not callable(get_affinity) or not callable(set_affinity):
        return dict(code=0, status="unsupported", reason="CPU affinity APIs unavailable", tests_executed=False)
    try:
        original = sorted(get_affinity(0))
        if not original:
            return dict(code=1, status="failed", reason="empty allowed CPU set", tests_executed=False)
        set_affinity(0, {original[0]})
    except OSError as error:
        return dict(code=0, status="unsupported", reason=str(error), tests_executed=False)
    result = dict(code=1, status="failed", affinity_before=original, tests_executed=False)
    try:
        result["affinity"] = sorted(get_affinity(0))
        if result["affinity"] != [original[0]]:
            raise ValueError("could not establish exactly one allowed CPU")
        go, env = go_env()
        env = dict(env, GOMAXPROCS="1")
        with tempfile.TemporaryDirectory(prefix="fabric-ci-affinity-") as temporary:
            probe = Path(temporary) / "probe.go"
            probe.write_text('package main\nimport ("encoding/json"; "os"; "runtime")\n'
                             'func main() { json.NewEncoder(os.Stdout).Encode(map[string]interface{}{'
                             '"num_cpu":runtime.NumCPU(),"gomaxprocs":runtime.GOMAXPROCS(0),'
                             '"go_version":runtime.Version()}) }\n', encoding="utf-8")
            result["probe"] = run([go, "run", "-p=1", str(probe)], env=env, timeout=120)
        if result["probe"]["code"] != 0:
            raise ValueError("single-CPU runtime probe failed")
        observed = json.loads(result["probe"]["stdout"])
        result["observed"] = observed
        if observed.get("num_cpu") != 1 or observed.get("gomaxprocs") != 1:
            raise ValueError("Go did not observe NumCPU=1 and GOMAXPROCS=1")
        selector = "^(" + "|".join(SCHEDULER_AFFINITY_TESTS) + ")$"
        result["tests_executed"] = None
        tests = run([go, "test", "-race", "-count=1", "-p=1", "-timeout=120s", "-json",
                     "-run=" + selector, "./pkg/runtime/scheduler"], env=env, timeout=180)
        result["tests"] = tests
        events = [json.loads(line) for line in tests.get("stdout", "").splitlines() if line.strip()]
        result["tests_executed"] = any(event.get("Test") in SCHEDULER_AFFINITY_TESTS
                                       and event.get("Action") in {"run", "pass", "fail"} for event in events)
        passed = {event.get("Test") for event in events if event.get("Action") == "pass"}
        result["missing_named_passes"] = sorted(set(SCHEDULER_AFFINITY_TESTS) - passed)
        if tests["code"] or result["missing_named_passes"]:
            raise ValueError("scheduler command failed or required named probe did not pass")
        result.update(code=0, status="passed")
    except (OSError, ValueError, TypeError, AttributeError) as error:
        result["error"] = str(error)
    finally:
        try:
            set_affinity(0, set(original))
            result["affinity_restored"] = sorted(get_affinity(0)) == original
            if not result["affinity_restored"]:
                result.update(code=1, status="failed", restore_error="CPU affinity was not restored")
        except OSError as error:
            result.update(code=1, status="failed", affinity_restored=False, restore_error=str(error))
    return result


def emit_bundle(paths):
    # Text framing avoids the Windows PowerShell 5 native binary-pipeline corruption in ms-pull.cmd.
    print("AUDIT_BUNDLE_BEGIN", flush=True)
    print(json.dumps({str(p.relative_to(ROOT)): base64.b64encode(p.read_bytes()).decode() for p in paths if p.is_file()}), flush=True)
    print("AUDIT_BUNDLE_END", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["red", "check", "fuzz", "benchmark", "format", "bundle", "history", "prepare", "inspect", "syntax", "scheduler-affinity"])
    args = parser.parse_args()
    if args.mode == "check":
        # Invalidate any prior success before toolchain or source preflight can fail.
        save("check.json", {"status": "started", "source_sha256": {}, "results": {}})
    if args.mode == "bundle":
        emit_bundle(list(OUT.rglob("*.json")) + list((ROOT / "audit").glob("*.json")))
        return 0
    if args.mode == "history":
        git = ["git", "--git-dir=" + str(ROOT / ".audit-input/history"), "--work-tree=" + str(ROOT)]
        log = run(git + ["log", "--all", "--format=%H%x09%s", "--reverse"])
        patches = run(git + ["log", "--all", "-p", "--format=COMMIT %H %s", "--", "*.go"])
        save("history.json", {"log": log, "patches": patches})
        print(log["stdout"], flush=True)
        print(patches["stdout"][:24000], flush=True)
        return log["code"]
    syntax = python_syntax()
    print(json.dumps({"python-syntax": syntax}), flush=True)
    if syntax["code"] or args.mode == "syntax":
        save("syntax.json", {"results": {"python-syntax": syntax}})
        emit_bundle([OUT / "syntax.json"])
        return syntax["code"]
    if args.mode == "scheduler-affinity":
        result = scheduler_affinity()
        save("scheduler-affinity.json", {"source_sha256": receipt([
            ROOT / "tools/audit/run.py", ROOT / "tools/audit/common.py",
            ROOT / "pkg/runtime/scheduler/sharded_queue.go",
            ROOT / "pkg/runtime/scheduler/sharded_queue_properties_test.go",
        ]), "results": {"python-syntax": syntax, "scheduler-affinity": result}})
        print(json.dumps({"scheduler-affinity": result}), flush=True)
        emit_bundle([OUT / "scheduler-affinity.json"])
        return result["code"]
    go, env = go_env()
    if args.mode == "inspect":
        changed = sorted((ROOT / "tools/contracts").glob("*.go"))
        results = {"format": run([str(Path(go).with_name("gofmt")), "-w", *map(str, changed)], env=env)}
        results["tool-tests"] = run([go, "test", "-count=1", "./tools/contracts"], env=env)
        results["evaluation-integrity"] = run([sys.executable, "-m", "unittest", "discover", "-s", "tools/audit", "-p", "test_*.py"], env=env)
        results["baseline-api"] = run([go, "run", "./tools/contracts", "-root", str(ROOT / ".audit-input/baseline"), "-baseline", str(ROOT / "audit/public-api.json"), "-write-baseline"], env=env)
        dead = run([go, "run", "./tools/contracts", "-dead-list"], env=env)
        results["dead-declarations"] = dead
        if dead["code"] == 0:
            save("dead-candidates.json", json.loads(dead["stdout"]))
        save("inspect.json", results)
        print(json.dumps(results), flush=True)
        emit_bundle([*changed, ROOT / "audit/public-api.json", OUT / "inspect.json", OUT / "dead-candidates.json"])
        return int(any(r["code"] for r in results.values()))
    if args.mode == "prepare":
        baseline = ROOT / ".audit-input/baseline"
        result = run([go, "run", "./tools/contracts", "-root", str(baseline), "-baseline", str(ROOT / "audit/public-api.json"), "-write-baseline"], env=env)
        print(json.dumps({"baseline-api": result}), flush=True)
        emit_bundle([ROOT / "audit/public-api.json"])
        return result["code"]
    packages = ["./pkg/runtime/memory", "./pkg/runtime/config", "./pkg/runtime/security"]
    if args.mode == "format":
        changed = [p for p in ROOT.rglob("*.go") if ".audit-" not in str(p) and (p.name.endswith("properties_test.go") or p.name in ["buffer.go", "token.go", "config.go", "history.go"])]
        result = run([str(Path(go).with_name("gofmt")), "-w", *map(str, changed)], env=env)
        emit_bundle(changed)
        return result["code"]
    if args.mode in {"red", "benchmark"}:
        restore()
    if args.mode == "red":
        for package, filename in [("memory", "buffer_properties_test.go"), ("config", "config_properties_test.go"), ("security", "token_properties_test.go")]:
            relative = Path("pkg/runtime") / package / filename
            shutil.copyfile(ROOT / relative, ROOT / ".audit-input/baseline" / relative)
        steps = [(p, ["test", "-count=1", "-run=Fuzz|TestAPIKeyConcurrent", p]) for p in packages]
    elif args.mode == "check":
        steps = [("contracts", ["run", "./tools/contracts"]), ("vet", ["vet", "./..."]), ("build", ["build", "./..."]), ("race", ["test", "-race", "-count=1", "-timeout=120s", "./..."])]
    elif args.mode == "benchmark":
        steps = [("config", ["test", "-run=^$", "-bench=BenchmarkConfigIntegerParsing", "-benchmem", "-count=5", "./pkg/runtime/config"]), ("memory", ["test", "-run=^$", "-bench=BenchmarkBufferPoolMixedCapacities", "-benchmem", "-count=5", "./pkg/runtime/memory"])]
        baseline = ROOT / ".audit-input/baseline"
        shutil.copyfile(ROOT / "pkg/runtime/memory/buffer_properties_test.go", baseline / "pkg/runtime/memory/buffer_properties_test.go")
        steps += [("memory-baseline", ["test", "-run=^$", "-bench=BenchmarkBufferPoolMixedCapacities", "-benchmem", "-count=5", "./pkg/runtime/memory"])]
    else:
        steps = [(name, ["test", "-run=^$", "-fuzz=^" + name + "$", "-fuzztime=5s",
                         "-timeout=30s", "-parallel=2", package]) for package, name in FUZZ_TARGETS]
    results = {"python-syntax": syntax}
    source_before = current_source_receipt(ROOT) if args.mode == "check" else None
    if args.mode == "check":
        text_inventory = current_text_scan(ROOT)
        text_baseline = ROOT / "audit/current-inventory.json"
        drift = validate_text_inventory(json.loads(text_baseline.read_text(encoding="utf-8")), text_inventory) if text_baseline.is_file() else None
        results["current-inventory"] = {"code": int(bool(drift)), "baseline_present": drift is not None, "drift": drift, "inventory": text_inventory}
        results["evaluation-integrity"] = run([sys.executable, "-m", "unittest", "discover", "-s", "tools/audit", "-p", "test_*.py"], env=env, timeout=60)
        results["mission-integrity"] = run([sys.executable, "-m", "unittest", "discover", "-s", "tools/reality", "-p", "test_*.py"], env=env, timeout=180)
    for label, cmd in steps:
        result = run([go, *cmd], cwd=ROOT / ".audit-input/baseline" if label.endswith("-baseline") or args.mode == "red" else ROOT, env=env, timeout=90 if args.mode == "fuzz" else 300)
        results[label] = result
        print(json.dumps({label: result}), flush=True)
    source_after = current_source_receipt(ROOT) if source_before is not None else None
    if source_before is not None:
        results["source-integrity"] = {"code": int(source_before != source_after), "status": "unchanged" if source_before == source_after else "changed_during_checks"}
    save(args.mode + ".json", {"status": "failed" if any(r["code"] for r in results.values()) else "completed", "toolchain": run([go, "version"], env=env)["stdout"], "source_sha256": source_after if source_after is not None else receipt([ROOT / "pkg/runtime/memory/buffer.go", ROOT / "pkg/runtime/config/config.go", ROOT / "pkg/runtime/config/history.go", ROOT / "pkg/runtime/security/token.go", ROOT / "pkg/runtime/memory/slab.go", ROOT / "pkg/runtime/scheduler/scheduler.go"]), "source_before": source_before, "source_after": source_after, "results": results})
    # Always emit durable evidence, including failures, before returning a nonzero status.
    emit_bundle([OUT / (args.mode + ".json")])
    return int(any(r["code"] for r in results.values()))


if __name__ == "__main__":
    sys.exit(main())
