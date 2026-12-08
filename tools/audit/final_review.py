"""Final local/cluster source agreement, harness smoke checks, and Git review."""
import ast
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile

from ablation import probe_passed
from common import ROOT, OUT, go_env, run, save
from run import emit_bundle


def sha(file):
    return hashlib.sha256(file.read_bytes()).hexdigest()


def main():
    inventory = json.loads((ROOT / "audit/inventory.json").read_text())
    original = {item["path"]: item for item in inventory["files"]}
    # ms-offload overlays files; reconcile only explicitly deleted original docs.
    for item in json.loads((ROOT / "audit/prose-pruning.json").read_text())["edits"]:
        if item["after_bytes"] != 0:
            continue
        file = (ROOT / item["path"]).resolve()
        if not file.is_relative_to(ROOT.resolve()):
            raise ValueError("deleted path escaped workspace")
        if file.exists():
            if sha(file) != original[item["path"]]["sha256"]:
                raise ValueError("refusing to remove changed mirrored doc: " + item["path"])
            file.unlink()
    original_paths = {item["path"] for item in json.loads((ROOT / ".audit-input/source-files.json").read_text())}
    for relative in json.loads((ROOT / "audit/removed-generated-files.json").read_text())["paths"]:
        file = (ROOT / relative).resolve()
        if relative in original_paths or not file.is_relative_to(ROOT.resolve()):
            raise ValueError("refusing generated-file cleanup outside this audit")
        if file.is_file():
            file.unlink()
    receipt = json.loads((ROOT / "audit/source-receipt.json").read_text())
    mismatches = [name for name, expected in receipt["files"].items() if not (ROOT / name).is_file() or sha(ROOT / name) != expected]
    if mismatches:
        save("final-review.json", {"status": "source_mismatch", "paths": mismatches})
        emit_bundle([OUT / "final-review.json"])
        return 1
    for script in (ROOT / "tools/audit").glob("*.py"):
        ast.parse(script.read_text(), filename=str(script))
    go, env = go_env()
    results = {"python-tests": run([sys.executable, "-m", "unittest", "discover", "-s", "tools/audit", "-p", "test_*.py"], env=env), "ablation": run([sys.executable, "tools/audit/ablation.py"], env=env)}
    with tempfile.TemporaryDirectory(prefix="fabric-evaluator-smoke-") as temporary:
        target = Path(temporary)
        shutil.copyfile(ROOT / "go.mod", target / "go.mod")
        destination = target / "pkg/runtime/security"
        shutil.copytree(ROOT / "pkg/runtime/security", destination)
        (destination / "ablation_hidden_test.go").write_bytes((ROOT / "tools/audit/probes/security_test.go.txt").read_bytes())
        results["evaluator-probes-on-current-fix"] = run([go, "test", "-json", "-race", "-count=1", "-timeout=60s", "./pkg/runtime/security"], cwd=target, env=env)
    smoke = results["evaluator-probes-on-current-fix"]
    names = ["GenerateScalar", "GenerateSlices", "VerifyOwnership", "ListOwnership", "ConcurrentRevoke", "CriticalAuthentication"]
    missing = [name for name in names if not probe_passed(smoke, "TestAblation" + name)]
    if missing:
        smoke.update(code=1, missing_named_tests=missing)
    git = ["git", "--git-dir=" + str(ROOT / ".audit-input/history"), "--work-tree=" + str(ROOT)]
    results["diff-check"] = run(git + ["diff", "--check", "--", ".", ":(exclude)pkg/runtime/hotspot/hotspot_test.go"])
    review = {"status": "passed" if not any(result["code"] for result in results.values()) else "failed", "source_sha256": receipt["files"], "results": results, "git_status": run(git + ["status", "--porcelain=v1", "--untracked-files=all"]), "git_numstat_excluding_user_edit": run(git + ["diff", "--numstat", "--", ".", ":(exclude)pkg/runtime/hotspot/hotspot_test.go"]), "limits": "No model replicate or CI workflow execution is implied by this review. Model scores remain those in ablation.json."}
    save("final-review.json", review)
    emit_bundle([OUT / "final-review.json", OUT / "ablation.json"])
    print(json.dumps({"status": review["status"], "steps": {name: value["code"] for name, value in results.items()}}), flush=True)
    return int(review["status"] != "passed")


if __name__ == "__main__":
    raise SystemExit(main())
