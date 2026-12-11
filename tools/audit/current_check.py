"""Source-bound checks for the current tree, not the frozen ablation experiment.

Run one stage per native cluster task. No model calls, downloads or retries.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import time


ROOT = Path(__file__).resolve().parents[2]
STAGES = ("python-audit", "python-reality", "inventory", "contracts", "vet", "build", "race")
EXTRA_STAGES = ("workflow-race", "offload-tests")
PRUNED = {".git", ".audit-input", ".audit-work", ".reality-input", "artifacts", "evidence",
          "__pycache__", ".venv", "venv", "node_modules", "target", "build", "dist", ".omc"}
SUFFIXES = {".go", ".py", ".ps1", ".cmd", ".md", ".mdc", ".rst", ".adoc", ".yml", ".yaml", ".txt", ".json", ".gz"}
ROOTS = ("cmd", "internal", "pkg", "tools", ".github", "docs", "audit", ".claude", ".cursor", ".roo", ".codex", ".windsurf")
PRIVATE = {".claude/projects", ".claude/sessions", ".claude/history", ".claude/todos", ".claude/telemetry",
           ".cursor/chats", ".codex/sessions", ".codex/archived_sessions"}


def linked(info):
    return stat.S_ISLNK(info.st_mode) or bool(getattr(info, "st_file_attributes", 0) & 0x400)


def excluded(name):
    lower = name.lower()
    return (lower.startswith(".env") or lower in {".mcp.json", ".credentials.json"}
            or "credential" in lower or lower.startswith("settings")
            or lower.endswith((".pem", ".key", ".p12", ".pfx"))
            or lower.startswith(("id_rsa", "id_ed25519", "id_ecdsa")))


def source_receipt(root):
    """Hash source, tests, tools and policy inputs; omit derived evidence trees."""
    root = Path(root)
    files = {}

    def visit(path):
        if path.relative_to(root).as_posix() in PRIVATE:
            return
        info = path.lstat()
        if linked(info):
            raise ValueError("linked input: " + path.relative_to(root).as_posix())
        if stat.S_ISDIR(info.st_mode):
            for child in sorted(path.iterdir()):
                if child.name not in PRUNED and not excluded(child.name):
                    visit(child)
        elif stat.S_ISREG(info.st_mode):
            name = path.relative_to(root).as_posix()
            if path.suffix.lower() in SUFFIXES or path.name in {"go.mod", "go.sum", ".cursorrules", ".clinerules"}:
                files[name] = hashlib.sha256(path.read_bytes()).hexdigest()
        else:
            raise ValueError("nonregular input: " + path.relative_to(root).as_posix())

    for name in ROOTS:
        path = root / name
        if path.exists() or path.is_symlink():
            visit(path)
    for path in sorted(root.iterdir()):
        if path.name not in ROOTS and path.name not in PRUNED and not excluded(path.name):
            if path.suffix.lower() in SUFFIXES or path.name in {"go.mod", "go.sum", ".cursorrules", ".clinerules"}:
                visit(path)
    if "go.mod" not in files:
        raise ValueError("missing go.mod")
    return dict(sorted(files.items()))


def validate(value, current, required=STAGES):
    """Reject stale, partial or failed receipts. Never infer success from exit 0 alone."""
    if not isinstance(value, dict) or value.get("schema") != 1:
        raise ValueError("invalid evidence schema")
    before, after = value.get("source_before"), value.get("source_after")
    if not current or before != current or after != current:
        raise ValueError("source changed or evidence is stale")
    results = value.get("results")
    if not isinstance(results, dict) or set(results) != set(required):
        raise ValueError("missing or unexpected stages")
    for name, item in results.items():
        if (not isinstance(item, dict) or type(item.get("code")) is not int or item["code"] != 0
                or item.get("status") != "completed" or not item.get("command")
                or not isinstance(item["command"], list) or not all(isinstance(x, str) for x in item["command"])
                or type(item.get("seconds")) not in (int, float) or not 0 <= item["seconds"] < float("inf")):
            raise ValueError("failed or incomplete stage: " + name)
    return True


def go_tool(root):
    version = "go" + (root / "go.mod").read_text().split("\ngo ")[1].split()[0]
    candidates = (shutil.which("go"), "/tmp/fabric-audit-tools/go/bin/go", "/usr/local/go/bin/go", "/opt/go/bin/go")
    for candidate in candidates:
        if candidate and Path(candidate).is_file():
            result = subprocess.run([candidate, "version"], capture_output=True, text=True, timeout=15)
            if result.returncode == 0 and version in result.stdout.split():
                return candidate
    raise ValueError("required " + version + " not installed; no download attempted")


def stage_command(stage, root):
    if stage == "offload-tests":
        return [sys.executable, "-I", "-B", "tools/offload/test_remote.py", "-v"]
    if stage.startswith("python-"):
        directory = "tools/audit" if stage == "python-audit" else "tools/reality"
        return [sys.executable, "-I", "-B", "-m", "unittest", "discover", "-s", directory, "-p", "test_*.py", "-v"]
    if stage == "inventory":
        mode = ["--check", "audit/current-inventory.json"] if (root / "audit/current-inventory.json").is_file() else ["--scan"]
        return [sys.executable, "-I", "-B", "tools/audit/current_inventory.py", *mode]
    go = go_tool(root)
    return {"contracts": [go, "run", "./tools/contracts"],
            "vet": [go, "vet", "./..."],
            "build": [go, "build", "./..."],
            "race": [go, "test", "-race", "-count=1", "-timeout=120s", "./..."],
            "workflow-race": [go, "test", "-race", "-count=1", "-timeout=120s",
                              "./pkg/runtime/scheduler", "./pkg/runtime/orchestration"]}[stage]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=STAGES + EXTRA_STAGES)
    args = parser.parse_args()
    output = ROOT / "artifacts/agent-audit/current" / (args.stage + ".json")
    output.parent.mkdir(parents=True, exist_ok=True)
    evidence = {"schema": 1, "status": "started", "started_at": time.time(), "source_before": {}, "source_after": {}, "results": {}}
    output.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    code = 1
    try:
        evidence["source_before"] = source_receipt(ROOT)
        command = stage_command(args.stage, ROOT)
        start = time.monotonic()
        env = dict(os.environ, GOTOOLCHAIN="local", GOFLAGS="-buildvcs=false", GOMAXPROCS="2")
        try:
            result = subprocess.run(command, cwd=ROOT, env=env, capture_output=True, text=True, timeout=600)
            record = {"status": "completed", "code": result.returncode, "stdout": result.stdout, "stderr": result.stderr}
        except subprocess.TimeoutExpired:
            record = {"status": "timeout", "code": 124}
        record.update(command=command, seconds=time.monotonic() - start)
        evidence["results"][args.stage] = record
        evidence["source_after"] = source_receipt(ROOT)
        validate(evidence, evidence["source_after"], (args.stage,))
        code = 0
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        evidence["error"] = type(error).__name__ + ": " + str(error)
    evidence.update(status="completed" if code == 0 else "failed", exit_code=code, ended_at=time.time())
    output.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"stage": args.stage, "exit_code": code, "receipt": output.relative_to(ROOT).as_posix(),
                      "scope": "executed filesystem only; independently compare to the intended source snapshot",
                      "error": evidence.get("error")}))
    return code


if __name__ == "__main__":
    sys.exit(main())
