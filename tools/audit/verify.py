"""Run on the cluster. Evidence is returned even when a gate fails."""
import argparse
import json
from pathlib import Path
import sys

from common import ROOT, OUT, go_env, run, save
from run import emit_bundle


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fuzz", action="store_true")
    parser.add_argument("--benchmark", action="store_true")
    parser.add_argument("--ablation", action="store_true")
    args = parser.parse_args()
    go, env = go_env()
    changed = set((ROOT / "tools/contracts").glob("*.go"))
    changed.update(ROOT / p for p in ["pkg/runtime/memory/buffer.go", "pkg/runtime/memory/slab.go", "pkg/runtime/security/token.go", "pkg/runtime/config/config.go", "pkg/runtime/config/history.go", "pkg/runtime/scheduler/scheduler_test.go"])
    changed.update(ROOT.glob("pkg/runtime/*/*properties_test.go"))
    changed.update(ROOT.glob("pkg/runtime/*/*_benchmark_test.go"))
    deleted = ROOT / "audit/deletions.json"
    if deleted.is_file():
        changed.update(ROOT / item["path"] for item in json.loads(deleted.read_text())["production"])
    # The user's pre-existing hotspot test edit is deliberately excluded.
    changed = sorted(changed)
    results = {"format": run([str(Path(go).with_name("gofmt")), "-w", *map(str, changed)], env=env)}
    steps = [
        ("evaluation-integrity", [sys.executable, "-m", "unittest", "discover", "-s", "tools/audit", "-p", "test_*.py"]),
        ("scheduler-red", [sys.executable, "tools/audit/scheduler_red.py"]),
        ("check", [sys.executable, "tools/audit/run.py", "check"]),
        ("counterexamples", [sys.executable, "tools/audit/counterexamples.py"]),
        ("proofs", [sys.executable, "tools/audit/prove.py"]),
        ("diff-benchmark", [sys.executable, "tools/audit/benchmark_diff.py"]),
    ]
    steps += [(mode, [sys.executable, "tools/audit/" + ("ablation.py" if mode == "ablation" else "run.py"), *([] if mode == "ablation" else [mode])]) for mode in ["fuzz", "benchmark", "ablation"] if getattr(args, mode)]
    for label, command in steps:
        print("START " + label, flush=True)
        result = run(command, env=env, timeout=600)
        result["stdout"] = result.get("stdout", "").split("AUDIT_BUNDLE_BEGIN")[0]
        results[label] = result
        print(json.dumps({label: result}), flush=True)
        save("verification-progress.json", results)
    save("verification.json", results)
    evidence_names = ["verification.json", "verification-progress.json", "check.json", "counterexamples.json", "proofs.json", "diff-benchmark.json", "scheduler-red.json"]
    evidence_names += [mode + ".json" for mode in ["fuzz", "benchmark", "ablation"] if getattr(args, mode)]
    emit_bundle([*changed, *(OUT / name for name in evidence_names), *OUT.glob("*.proof.txt")])
    return int(any(v["code"] for k, v in results.items() if k != "ablation"))


if __name__ == "__main__":
    sys.exit(main())
