"""Isolated behavioral mutations; execute only through ms-offload.

The working tree is read-only. A killed mutant requires the named behavioral
failure, not a compiler error. One JSON receipt includes exact source hashes.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]


def pin(relative):
    data = (ROOT / relative).read_bytes()
    return {"path": relative, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}


def run(argv, cwd=ROOT):
    started = time.monotonic()
    try:
        result = subprocess.run(argv, cwd=cwd, text=True, capture_output=True, timeout=120)
        return {"argv": list(map(str, argv)), "exit": result.returncode,
                "seconds": time.monotonic() - started,
                "stdout": result.stdout[-65536:], "stderr": result.stderr[-65536:]}
    except subprocess.TimeoutExpired:
        return {"argv": list(map(str, argv)), "exit": None, "seconds": time.monotonic() - started,
                "status": "timed_out"}


def elastic_case():
    files = ["tools/reality/elastic.py", "tools/reality/test_elastic.py"]
    before = [pin(file) for file in files]
    test = "ElasticTests.test_controller_dependency_input_overflow_is_terminal_and_isolates_work_across_restart"
    baseline = run([sys.executable, files[1], "-v", test])
    needle = '                        store.fail_pending(name, "combined input byte budget exceeded (%d > %d bytes)" % (total, MAX_SOURCE))\n                        continue'
    source = (ROOT / files[0]).read_text()
    if source.count(needle) != 1:
        return {"status": "mutation_binding_failed", "source_pins": before, "baseline": baseline}
    with tempfile.TemporaryDirectory(prefix="fabric-elastic-mutant-") as temporary:
        case_dir = Path(temporary)
        shutil.copy2(ROOT / files[1], case_dir / "test_elastic.py")
        (case_dir / "elastic.py").write_text(source.replace(
            needle, '                        raise ValueError("combined input budget exceeded")'))
        mutant = run([sys.executable, str(case_dir / "test_elastic.py"), "-v", test], cwd=case_dir)
    output = mutant.get("stdout", "") + mutant.get("stderr", "")
    killed = (baseline["exit"] == 0 and mutant["exit"] not in (0, None)
              and "ValueError: combined input budget exceeded" in output
              and "ERROR: test_controller_dependency_input_overflow" in output)
    after = [pin(file) for file in files]
    return {"status": "killed" if killed and before == after else "not_established",
            "mutation": "Restore controller-wide abort on dependency input overflow",
            "baseline": baseline, "mutant": mutant, "source_pins": before,
            "source_unchanged": before == after}


def context_case(go):
    files = ["pkg/runtime/orchestration/context.go",
             "pkg/runtime/orchestration/context_historical_properties_test.go"]
    before = [pin(file) for file in files]
    test = "TestHistoricalContextWithDeadline"
    baseline = run([go, "test", "-race", "-count=1", "-timeout=60s", "-run", test,
                    "./pkg/runtime/orchestration"])
    source = (ROOT / files[0]).read_text()
    needle = "return context.WithDeadline(parent, execCtx.Deadline)"
    if source.count(needle) != 1:
        return {"status": "mutation_binding_failed", "source_pins": before, "baseline": baseline}
    with tempfile.TemporaryDirectory(prefix="fabric-context-mutant-") as temporary:
        case_dir = Path(temporary)
        mutated = case_dir / "context.go"
        mutated.write_text(source.replace(needle, "return context.WithDeadline(context.Background(), execCtx.Deadline)"))
        overlay = case_dir / "overlay.json"
        overlay.write_text(json.dumps({"Replace": {str(ROOT / files[0]): str(mutated)}}))
        mutant = run([go, "test", "-overlay", str(overlay), "-count=1", "-timeout=60s",
                      "-run", test, "./pkg/runtime/orchestration"])
    output = mutant.get("stdout", "") + mutant.get("stderr", "")
    killed = (baseline["exit"] == 0 and mutant["exit"] not in (0, None)
              and "--- FAIL: TestHistoricalContextWithDeadline" in output
              and "[build failed]" not in output and "no tests to run" not in output)
    after = [pin(file) for file in files]
    return {"status": "killed" if killed and before == after else "not_established",
            "mutation": "Detach child from its cancellable parent without changing the API",
            "baseline": baseline, "mutant": mutant, "source_pins": before,
            "source_unchanged": before == after}


def h2_case(go):
    files = ["internal/realitylab/client.go", "internal/realitylab/h2_chunk_stall_regression_test.go"]
    before = [pin(file) for file in files]
    baseline = run([go, "test", "-race", "-count=1", "-timeout=90s", "./internal/realitylab"])
    source = (ROOT / files[0]).read_text()
    needle = "httpClient = c.endpoints[ep].chunkClient"
    if source.count(needle) != 1:
        return {"status": "mutation_binding_failed", "source_pins": before, "baseline": baseline}
    with tempfile.TemporaryDirectory(prefix="fabric-h2-mutant-") as temporary:
        case_dir = Path(temporary)
        mutated = case_dir / "client.go"
        mutated.write_text(source.replace(needle, "httpClient = c.endpoints[ep].client"))
        overlay = case_dir / "overlay.json"
        overlay.write_text(json.dumps({"Replace": {str(ROOT / files[0]): str(mutated)}}))
        mutant = run([go, "test", "-overlay", str(overlay), "-count=1", "-timeout=40s",
                      "-run", "^TestH2PartialBodyStallRetriesHealthyOrigin$/^chunk-budget$",
                      "./internal/realitylab"])
    output = mutant.get("stdout", "") + mutant.get("stderr", "")
    killed = (baseline["exit"] == 0 and mutant["exit"] not in (0, None)
              and "chunk recovery consumed the parent run budget" in output
              and "--- FAIL: TestH2PartialBodyStallRetriesHealthyOrigin" in output
              and "[build failed]" not in output and "no tests to run" not in output)
    after = [pin(file) for file in files]
    return {"status": "killed" if killed and before == after else "not_established",
            "mutation": "Give chunk bodies the full-object timeout again",
            "baseline": baseline, "mutant": mutant, "source_pins": before,
            "source_unchanged": before == after}



def forward_case(go):
    files = ["pkg/runtime/forward/bridge.go", "pkg/runtime/forward/stream.go",
             "pkg/runtime/forward/completion_integrity_test.go"]
    before = [pin(file) for file in files]
    test = "^TestBridgeResponseEOFCannotHideLateUpstreamWriteFailure$"
    baseline = run([go, "test", "-race", "-count=1", "-timeout=45s", "-run", test,
                    "./pkg/runtime/forward"])
    source = (ROOT / files[0]).read_text()
    needles = ["if peer, ok := src.(completionStream); ok {",
               "if peer, ok := stream.(completionStream); ok {"]
    if any(source.count(needle) != 1 for needle in needles):
        return {"status": "mutation_binding_failed", "source_pins": before, "baseline": baseline}
    for needle in needles:
        source = source.replace(needle, needle.replace("; ok {", "; ok && false {"))
    with tempfile.TemporaryDirectory(prefix="fabric-forward-mutant-") as temporary:
        case_dir = Path(temporary)
        mutated = case_dir / "bridge.go"
        mutated.write_text(source)
        overlay = case_dir / "overlay.json"
        overlay.write_text(json.dumps({"Replace": {str(ROOT / files[0]): str(mutated)}}))
        mutant = run([go, "test", "-overlay", str(overlay), "-count=1", "-timeout=45s",
                      "-run", test, "./pkg/runtime/forward"])
    output = mutant.get("stdout", "") + mutant.get("stderr", "")
    killed = (baseline["exit"] == 0 and mutant["exit"] not in (0, None)
              and "client Bridge returned nil although upstream accepted only" in output
              and "--- FAIL: TestBridgeResponseEOFCannotHideLateUpstreamWriteFailure" in output
              and "[build failed]" not in output and "no tests to run" not in output)
    after = [pin(file) for file in files]
    return {"status": "killed" if killed and before == after else "not_established",
            "mutation": "Return after local copies without observing the remote completion outcome",
            "baseline": baseline, "mutant": mutant, "source_pins": before,
            "source_unchanged": before == after}

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=("elastic", "context", "h2", "forward", "pins"))
    parser.add_argument("--go", default="/tmp/fabric-audit-tools/go/bin/go")
    parser.add_argument("paths", nargs="*")
    args = parser.parse_args()
    if args.case == "pins":
        result = {"status": "source_pins_only", "source_pins": [pin(file) for file in args.paths]}
    else:
        result = {"elastic": elastic_case, "context": lambda: context_case(args.go),
                  "h2": lambda: h2_case(args.go),
                  "forward": lambda: forward_case(args.go)}[args.case]()
    result.update(schema_version=1, kind="isolated_behavioral_mutation" if args.case != "pins" else "source_binding",
                  case=args.case, hostname=socket.gethostname(), affinity_cpus=len(os.sched_getaffinity(0)),
                  runner_pin=pin("tools/reality/continuation_mutations.py"),
                  limits=["Finite regression evidence, not a proof of all invariants.",
                          "Affinity is CPU visibility, not quota or measured utilization."])
    print(json.dumps(result, sort_keys=True), flush=True)
    return 0 if result["status"] in ("killed", "source_pins_only") else 1


if __name__ == "__main__":
    sys.exit(main())
