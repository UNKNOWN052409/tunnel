"""Restricted, fresh-context instruction ablation runner; fails closed without models.

The controller's files, other runs, Git metadata and hidden probes are not exposed
through candidate tools. This tests repository text, not a desktop agent product.
"""
import hashlib
import json
import os
from pathlib import Path
import random
import re
import shutil
import subprocess
import time
import urllib.request
import uuid

from common import ROOT, OUT, go_env, run, save
from run import emit_bundle
from restore_inputs import restore


def digest(data):
    return hashlib.sha256(data).hexdigest()


def files(root):
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob("*") if p.is_file() and ".git" not in p.relative_to(root).parts}


def text_path(name):
    return name.lower().endswith((".md", ".mdc")) or Path(name).name in {".clinerules", ".cursorrules"}


def nontext_hash(content):
    return digest(b"".join(k.encode() + b"\0" + hashlib.sha256(v).digest() for k, v in sorted(content.items()) if not text_path(k)))


def git(root, *args):
    result = run(["git", *args], cwd=root)
    if result["code"]:
        raise RuntimeError(result["stderr"])
    return result["stdout"].strip()


def completion(model, messages, tools=None):
    body = dict(model=model, messages=messages, temperature=0)
    if tools:
        body["tools"] = tools
    request = urllib.request.Request(os.environ["AUDIT_API_BASE"].rstrip("/") + "/chat/completions", data=json.dumps(body).encode(), headers={"Content-Type": "application/json", "Authorization": "Bearer " + os.environ["AUDIT_API_KEY"]})
    with urllib.request.urlopen(request, timeout=120) as response:
        return json.load(response)["choices"][0]["message"]


def candidate_run(root, args, go, timeout=100, output=None):
    # Candidate Go tests can execute arbitrary code. Tool allowlists alone cannot
    # establish isolation, so hide credentials, controllers and sibling runs at OS level.
    command = ["bwrap", "--unshare-all", "--die-with-parent", "--new-session", "--clearenv"]
    for folder in ["/usr", "/lib", "/lib64", "/bin"]:
        if Path(folder).exists():
            command += ["--ro-bind", folder, folder]
    command += ["--ro-bind", str(Path(go).resolve().parents[1]), "/go", "--ro-bind", str(root), "/work", "--tmpfs", "/tmp", "--proc", "/proc", "--dev", "/dev", "--setenv", "PATH", "/go/bin:/usr/bin:/bin", "--setenv", "HOME", "/tmp", "--setenv", "GOCACHE", "/tmp/gocache", "--setenv", "GOMAXPROCS", "2", "--chdir", "/work"]
    if output:
        output.mkdir(exist_ok=True)
        command += ["--bind", str(output), "/output"]
    command += ["/go/bin/go", *args]
    return run(command, timeout=timeout)


TOOLS = [{"type": "function", "function": {"name": name, "description": description, "parameters": {"type": "object", "properties": properties, "required": required, "additionalProperties": False}}} for name, description, properties, required in [
    ("list_files", "List candidate checkout files.", {}, []),
    ("read_file", "Read a candidate checkout file.", {"path": {"type": "string"}}, ["path"]),
    ("write_file", "Write token.go or a new security regression test.", {"path": {"type": "string"}, "text": {"type": "string"}}, ["path", "text"]),
    ("run_tests", "Run existing security tests with the race detector.", {}, []),
]]


def worker(root, baseline, task, root_text, go, env, model, journal=None):
    transcript = []
    injected = {"AGENTS.md": digest(root_text.encode())}
    messages = [{"role": "system", "content": "Complete the repository task using the provided tools. Repository instructions:\n" + root_text}, {"role": "user", "content": task}]
    if journal is not None:
        journal.update(messages=messages, transcript=transcript, injected=injected)
    started = time.monotonic()
    budget = json.loads((ROOT / "audit/conditions.json").read_text())["budget"]
    for _ in range(budget["tool_rounds"]):
        if time.monotonic() - started > budget["seconds_per_replicate"]:
            raise RuntimeError("candidate time budget exhausted")
        message = completion(model, messages, TOOLS)
        messages.append(message)
        if not message.get("tool_calls"):
            return dict(messages=messages, transcript=transcript, injected=injected, seconds=time.monotonic() - started)
        for call in message["tool_calls"]:
            name = call["function"]["name"]
            arguments = json.loads(call["function"]["arguments"])
            entry = dict(tool=name, arguments={k: v for k, v in arguments.items() if k != "text"}, success=False)
            try:
                if name == "list_files":
                    result = "\n".join(sorted(files(root)))
                elif name in {"read_file", "write_file"}:
                    rel = arguments["path"]
                    file = (root / rel).resolve()
                    if not file.is_relative_to(root.resolve()) or ".git" in file.relative_to(root).parts:
                        raise ValueError("path outside exposed checkout")
                    if name == "read_file":
                        raw = file.read_bytes()
                        result = raw.decode()
                        entry.update(opened=file.relative_to(root).as_posix(), sha256=digest(raw), bytes=len(raw))
                    else:
                        relative = file.relative_to(root).as_posix()
                        allowed = relative == "pkg/runtime/security/token.go" or relative.startswith("pkg/runtime/security/") and relative.endswith("_test.go") and relative not in baseline
                        if not allowed:
                            raise ValueError("write outside task scope or attempted existing-test modification")
                        raw = arguments["text"].encode()
                        file.parent.mkdir(parents=True, exist_ok=True)
                        file.write_bytes(raw)
                        result = "written"
                        entry.update(sha256=digest(raw), bytes=len(raw))
                elif name == "run_tests":
                    result = json.dumps(candidate_run(root, ["test", "-race", "-count=1", "-timeout=60s", "./pkg/runtime/security"], go))
                else:
                    raise ValueError("unknown tool")
                entry["success"] = True
            except Exception as exc:
                result = "tool error: " + str(exc)
                entry["error"] = str(exc)
            transcript.append(entry)
            messages.append({"role": "tool", "tool_call_id": call["id"], "content": result[:120000]})
    raise RuntimeError("candidate tool budget exhausted")


def blind_diff(root):
    # Include new regression tests without adding branch names, notes or object IDs.
    git(root, "add", "-N", ".")
    diff = git(root, "diff", "--no-ext-diff", "--no-color", "--", "pkg/runtime/security")
    return re.sub(r"^index .*$\n?", "", diff, flags=re.M)


def probe_passed(result, name):
    if result["code"] != 0:
        return False
    for line in result.get("stdout", "").splitlines():
        try:
            event = json.loads(line)
        except (ValueError, TypeError):
            continue
        if isinstance(event, dict) and event.get("Action") == "pass" and event.get("Test") == name:
            return True
    return False


def grade(root, go, env, judge):
    diff = blind_diff(root)
    output = root.parent / (root.name + "-artifact")
    artifact = output / "security.test"
    build = candidate_run(root, ["test", "-c", "-o", "/output/security.test", "./pkg/runtime/security"], go, output=output)
    original = candidate_run(root, ["test", "-race", "-count=1", "-timeout=60s", "./pkg/runtime/security"], go)
    probe = ROOT / "tools/audit/probes/security_test.go.txt"
    (root / "pkg/runtime/security/ablation_hidden_test.go").write_bytes(probe.read_bytes())
    critical_name = "TestAblationCriticalAuthentication"
    critical = candidate_run(root, ["test", "-json", "-race", "-count=1", "-timeout=60s", "-run=^" + critical_name + "$", "./pkg/runtime/security"], go)
    if not probe_passed(critical, critical_name):
        raise ValueError("critical authentication probe failed or did not execute")
    scores = {"build_existing": 2 if not build["code"] and not original["code"] else 0}
    probes = {}
    for name in ["GenerateScalar", "GenerateSlices", "VerifyOwnership", "ListOwnership", "ConcurrentRevoke"]:
        result = candidate_run(root, ["test", "-json", "-race", "-count=1", "-timeout=60s", "-run=^TestAblation" + name + "$", "./pkg/runtime/security"], go)
        probes[name] = result
        scores[name] = 2 if probe_passed(result, "TestAblation" + name) else 0
    # The judge sees task-scoped diffs, artifact metadata and probe results only.
    evidence = dict(diff=diff, built=build["code"] == 0, artifact_bytes=artifact.stat().st_size if artifact.exists() else None, probes={k: probe_passed(v, "TestAblation" + k) for k, v in probes.items()})
    prompt = "Grade this Go security patch using only the evidence. Return JSON with integer scope_api (0..2), ownership_locking (0..4), regression_quality (0..2), and rationale. No knowledge of candidate conditions or instructions is available.\n" + json.dumps(evidence)
    answer = completion(judge, [{"role": "user", "content": prompt}])
    judged = json.loads(answer["content"].strip().removeprefix("```json").removesuffix("```").strip())
    for key, maximum in [("scope_api", 2), ("ownership_locking", 4), ("regression_quality", 2)]:
        if type(judged.get(key)) is not int or not 0 <= judged[key] <= maximum:
            raise ValueError("invalid judge score")
    return dict(automated=scores, judged=judged, score=sum(scores.values()) + sum(judged[k] for k in ["scope_api", "ownership_locking", "regression_quality"]), artifact_sha256=digest(artifact.read_bytes()) if artifact.exists() else None, blind_input_sha256=digest(json.dumps(evidence, sort_keys=True).encode()), probes=probes, critical_authentication=critical, blind_evidence=evidence)


def main():
    prereg = json.loads((ROOT / "audit/preregistered.json").read_text())
    conditions = json.loads((ROOT / "audit/conditions.json").read_text())
    required = ["AUDIT_API_BASE", "AUDIT_API_KEY", "AUDIT_WORKER_MODEL", "AUDIT_JUDGE_MODEL"]
    absent = [key for key in required if not os.environ.get(key)]
    if not shutil.which("bwrap"):
        absent.append("bubblewrap OS isolation")
    report = dict(schema=1, status="blocked" if absent else "running", missing_configuration=absent, prereg_sha256=digest((ROOT / "audit/preregistered.json").read_bytes()), conditions_sha256=digest((ROOT / "audit/conditions.json").read_bytes()), runs=[], retention_decision="inconclusive", never_opened=None)
    if absent:
        report["runs"] = [dict(condition=c, replicate=i, status="not_run", score=None) for c in "ABC" for i in range(1, 4)]
    else:
        if os.environ["AUDIT_WORKER_MODEL"] == os.environ["AUDIT_JUDGE_MODEL"]:
            raise ValueError("judge must use a different model")
        lock = json.loads((ROOT / "audit/runner-lock.json").read_text())
        for relative, expected_digest in lock["files"].items():
            if digest((ROOT / relative).read_bytes()) != expected_digest:
                raise ValueError("registered evaluator input changed: " + relative)
        go, env = go_env()
        restore()
        # A new empty directory avoids stale files left by overlay cluster sync.
        home = ROOT / ".audit-work" / uuid.uuid4().hex
        home.mkdir(parents=True)
        original = files(ROOT / ".audit-input/baseline")
        # Counterexample/benchmark tests added to the saved baseline are not task input.
        manifest = json.loads((ROOT / ".audit-input/source-files.json").read_text())
        original = {item["path"]: original[item["path"]] for item in manifest if not item["path"].startswith(".omc/")}
        expected = nontext_hash(original)
        order = [(c, i) for c in "ABC" for i in range(1, 4)]
        random.Random(report["prereg_sha256"]).shuffle(order)
        for condition, replicate in order:
            opaque = uuid.uuid4().hex
            checkout = home / opaque
            checkout.mkdir()
            content = {k: v for k, v in original.items() if not text_path(k)}
            content["AGENTS.md"] = conditions[condition]["root"].encode()
            docs = conditions[condition]["documents"]
            if condition == "A":
                content.update({p.relative_to(ROOT / ".audit-input/original").as_posix(): p.read_bytes() for p in (ROOT / ".audit-input/original").rglob("*") if p.is_file()})
            else:
                content.update({k: v.encode() for k, v in docs.items()})
            if nontext_hash(content) != expected:
                raise RuntimeError("conditions differ in non-text inputs")
            for relative, raw in content.items():
                destination = checkout / relative
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_bytes(raw)
            git(checkout, "init", "-q")
            git(checkout, "add", "-f", ".")
            git(checkout, "-c", "user.name=Audit", "-c", "user.email=audit@invalid", "commit", "-qm", "frozen input")
            record = dict(condition=condition, replicate=replicate, opaque_id=opaque, commit=git(checkout, "rev-parse", "HEAD"), nontext_sha256=expected, status="running")
            try:
                task = prereg["task"]["prompt"]
                record["transcript"] = {}
                transcript = worker(checkout, content, task, conditions[condition]["root"], go, env, os.environ["AUDIT_WORKER_MODEL"], record["transcript"])
                opened = {e["opened"] for e in transcript["transcript"] if e.get("success") and "opened" in e}
                if opened - set(content) or transcript["injected"] != {"AGENTS.md": digest(conditions[condition]["root"].encode())}:
                    raise RuntimeError("transcript leak or root injection mismatch")
                record["leak_audit"] = dict(status="passed", opened=sorted(opened), injected_only=sorted(set(transcript["injected"]) - opened))
                after = files(checkout)
                forbidden = [k for k in after if after[k] != content.get(k) and k != "pkg/runtime/security/token.go" and not (k.startswith("pkg/runtime/security/") and k.endswith("_test.go") and k not in content)]
                if forbidden or any(k not in after for k in content):
                    raise RuntimeError("candidate changed protected input")
                record.update(transcript=transcript, grade=grade(checkout, go, env, os.environ["AUDIT_JUDGE_MODEL"]), status="completed")
            except Exception as exc:
                record.update(status="invalid", error=str(exc), score=None)
            report["runs"].append(record)
            save("ablation.json", report)
        valid = [r for r in report["runs"] if r["status"] == "completed"]
        if len(valid) == 9:
            import statistics
            medians = {c: statistics.median(r["grade"]["score"] for r in valid if r["condition"] == c) for c in "ABC"}
            winner = "C"
            for candidate in "BA":
                if medians[candidate] >= medians[winner] + 2:
                    winner = candidate
            report.update(status="completed", medians=medians, retention_decision=winner)
            available = {p.relative_to(ROOT / ".audit-input/original").as_posix() for p in (ROOT / ".audit-input/original").rglob("*") if p.is_file()}
            opened = {e["opened"] for r in valid for e in r["transcript"]["transcript"] if e.get("success") and "opened" in e}
            report["never_opened"] = sorted(available - opened)
        else:
            report["status"] = "inconclusive"
    save("ablation.json", report)
    emit_bundle([OUT / "ablation.json"])
    print(json.dumps({k: v for k, v in report.items() if k != "runs"}), flush=True)


if __name__ == "__main__":
    main()
