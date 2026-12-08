#!/usr/bin/env python3
"""Offline ablation capability checks. Main invokes this on HEAD via ms-offload.

No inference, provider requests, installs, or evaluator runs. This script never
opens credential stores. CLI status may read its existing login state inside a
read-only, network-isolated sandbox. Raw process output never enters reports.
"""

import argparse
import base64
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from urllib.parse import urlsplit


REQUIRED = ("AUDIT_API_BASE", "AUDIT_API_KEY", "AUDIT_WORKER_MODEL", "AUDIT_JUDGE_MODEL")
LIMIT = 64 * 1024


def sha(data):
    return hashlib.sha256(data).hexdigest()


def read_json(file, limit=16 * 1024 * 1024):
    with Path(file).open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("file budget exceeded")
    return json.loads(raw)


def capture(argv, timeout=15, env=None):
    """Bound retained output; return raw bytes only to local classifiers."""
    try:
        with tempfile.TemporaryFile() as output:
            proc = subprocess.run(argv, stdin=subprocess.DEVNULL, stdout=output,
                                  stderr=subprocess.STDOUT, timeout=timeout, env=env)
            output.seek(0)
            data = output.read(LIMIT + 1)
        return proc.returncode, data[:LIMIT], "output_limit" if len(data) > LIMIT else None
    except subprocess.TimeoutExpired:
        return None, b"", "timeout"
    except OSError as error:
        return None, b"", type(error).__name__


def auth_status(code, raw, error=None):
    text = raw.decode("utf-8", "replace").lower()
    if error:
        return {"status": "unknown", "error": error}
    if "not logged in" in text or "not authenticated" in text:
        state = "not_authenticated"
    elif code == 0 and ("logged in" in text or "authenticated" in text):
        state = "authenticated_local_status"
    else:
        state = "unknown"
    return {"status": state, "exit_code": code,
            "scope": "local CLI status; provider, quota and model access are untested"}


def model_route(env):
    present = {name: bool(env.get(name)) for name in REQUIRED}
    worker, judge = env.get("AUDIT_WORKER_MODEL"), env.get("AUDIT_JUDGE_MODEL")
    distinct = worker != judge if worker and judge else None
    valid_url, embedded_auth = False, False
    if present["AUDIT_API_BASE"]:
        try:
            url = urlsplit(env["AUDIT_API_BASE"])
            valid_url = url.scheme in ("http", "https") and bool(url.hostname)
            embedded_auth = bool(url.username or url.password or url.query or url.fragment)
        except ValueError:
            pass
    blockers = ["current runner missing " + name for name, value in present.items() if not value]
    if present["AUDIT_API_BASE"] and (not valid_url or embedded_auth):
        blockers.append("AUDIT_API_BASE must be an HTTP(S) base URL without embedded credentials, query or fragment")
    if distinct is False:
        blockers.append("AUDIT_WORKER_MODEL and AUDIT_JUDGE_MODEL must differ")
    return {"present": present, "distinct_model_ids": distinct, "base_url_valid": valid_url,
            "base_url_contains_auth_or_query": embedded_auth,
            "wire_api_required": "chat/completions", "configuration_blockers": blockers,
            "remote_auth_model_identity_quota": "unverified; no API or model calls permitted in preflight"}


def codex_config(file):
    """Only ordinary config.toml; never auth.json or credential stores."""
    result = {"path": str(file), "exists": file.is_file(),
              "scope": "explicit file settings only; absent settings do not rule out CLI defaults or authentication"}
    if not result["exists"]:
        return result
    try:
        import tomllib
        with file.open("rb") as stream:
            raw = stream.read(1024 * 1024 + 1)
        if len(raw) > 1024 * 1024:
            raise ValueError("config byte budget")
        config = tomllib.loads(raw.decode())
        provider = config.get("model_providers", {}).get(config.get("model_provider"), {})
        wire = provider.get("wire_api")
        key_name = provider.get("env_key")
        result.update(default_model_configured=bool(config.get("model")),
                      explicit_provider_configured=bool(config.get("model_provider")),
                      explicit_provider_entry_found=bool(provider),
                      provider_base_url_configured=bool(provider.get("base_url")),
                      provider_requires_openai_auth=provider.get("requires_openai_auth") is True,
                      provider_wire_api=wire if wire in ("responses", "chat") else "unknown",
                      provider_env_key_configured=bool(key_name),
                      provider_env_key_present=bool(os.environ.get(key_name)) if isinstance(key_name, str) else False,
                      usable_as_existing_runner="unverified; CLI config is not an AUDIT API adapter")
    except Exception as error:
        result["parse_error"] = type(error).__name__
    return result


def cli_capability(executable, isolation, home=None):
    result = {"path": executable, "provider_model_access": "unverified",
              "auth_scope": "CLI login state only; does not establish AUDIT API credentials or a separate judge"}
    if not executable:
        result["auth"] = {"status": "CLI_not_found"}
        return result
    if not isolation.get("usable"):
        result["auth"] = {"status": "not_checked_offline_isolation_unavailable"}
        return result
    # Existing auth/config remain readable by the CLI. No copied credentials,
    # writable host mounts, or network access are supplied to these commands.
    prefix = [isolation["path"], "--unshare-all", "--die-with-parent", "--new-session",
              "--ro-bind", "/", "/", "--proc", "/proc", "--dev", "/dev",
              "--tmpfs", "/tmp", "--tmpfs", "/run"]
    if home is not None and home.is_dir():
        prefix += ["--ro-bind", str(home), str(home)]
    prefix += ["--chdir", "/"]
    env = dict(os.environ, CODEX_HOME=str(home)) if home is not None else None
    result["checks_sandbox"] = "read-only host; fresh network/PID namespaces; temporary /tmp and /run"
    result["auth"] = auth_status(*capture(prefix + [executable, "login", "status"], env=env))
    code, raw, error = capture(prefix + [executable, "exec", "--help"], env=env)
    result["exec_help"] = {"exit_code": code, "error": error,
                           "flags": {flag: flag.encode() in raw for flag in
                                     ("--json", "--ephemeral", "--model", "--sandbox", "--output-last-message")}}
    code, raw, error = capture(prefix + [executable, "--version"], env=env)
    version = re.search(rb"\b\d+\.\d+\.\d+(?:[-+][A-Za-z0-9.-]+)?\b", raw)
    result["version"] = {"value": version[0].decode() if version else None, "exit_code": code, "error": error}
    return result


def frozen_inputs(root):
    report, blockers = {}, []
    try:
        lock = read_json(root / "audit/runner-lock.json")
        checks = []
        for relative, expected in lock["files"].items():
            file = (root / relative).resolve()
            if not file.is_relative_to(root):
                raise ValueError("lock path outside root")
            try:
                actual = sha(file.read_bytes())
            except OSError:
                actual = None
            checks.append({"path": relative, "matches": actual == expected, "sha256": actual})
            if actual != expected:
                blockers.append("registered evaluator input missing or changed: " + relative)
        report["runner_lock"] = checks
        prereg = read_json(root / "audit/preregistered.json")
        conditions = read_json(root / "audit/conditions.json")
        count = prereg["replicates_per_condition"]
        report["experiment"] = {"conditions": sorted(prereg["conditions"]), "replicates_per_condition": count,
                                "total_fresh_runs": len(prereg["conditions"]) * count,
                                "task": prereg["task"]["id"], "maximum_score": prereg["rubric"]["maximum"],
                                "minimum_median_gain": prereg["prune_rule"]["minimum_median_gain"],
                                "budget": conditions["budget"]}
        if set(prereg["conditions"]) != set("ABC") or count != 3:
            blockers.append("registration is not the expected A/B/C x 3 design")
        snapshots = read_json(root / "audit/snapshots.json")
        archives = []
        for relative in ("audit/original-text.json.gz", "audit/baseline-source.json.gz"):
            file = root / relative
            with file.open("rb") as stream:
                compressed = stream.read(8 * 1024 * 1024 + 1)
            if len(compressed) > 8 * 1024 * 1024:
                raise ValueError("archive byte budget")
            matches = sha(compressed) == snapshots["files"][relative]["sha256"]
            with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as stream:
                expanded = stream.read(64 * 1024 * 1024 + 1)
            if len(expanded) > 64 * 1024 * 1024:
                raise ValueError("expanded archive byte budget")
            files = json.loads(expanded)["files"]
            for name, encoded in files.items():
                destination = (root / ".audit-input" / name).resolve()
                if not destination.is_relative_to(root / ".audit-input") or ".git" in Path(name).parts:
                    raise ValueError("unsafe frozen path")
                base64.b64decode(encoded, validate=True)
            archives.append({"path": relative, "matches": matches, "files": len(files), "sha256": sha(compressed)})
            if not matches:
                blockers.append("frozen archive changed: " + relative)
            if relative.endswith("original-text.json.gz"):
                original = root / ".audit-input/original"
                extra = [p for p in original.rglob("*") if p.is_file() and p.relative_to(original).as_posix() not in files]
                report["expanded_original_extra_files"] = len(extra)
                if extra:
                    blockers.append("stale files in .audit-input/original would contaminate condition A")
        report["archives"] = archives
        report["unlocked_import_digests"] = {name: sha((root / name).read_bytes()) for name in
                                              ("tools/audit/common.py", "tools/audit/run.py")}
    except Exception as error:
        report["error"] = type(error).__name__
        blockers.append("frozen evaluator inputs could not be verified (" + type(error).__name__ + ")")
    return report, blockers


def go_toolchain(root):
    required = re.search(r"(?m)^go\s+(\S+)", (root / "go.mod").read_text())[1]
    candidates = (shutil.which("go"), "/tmp/fabric-audit-tools/go/bin/go", "/usr/local/go/bin/go",
                  "/opt/go/bin/go", str(Path.home() / "go/bin/go"))
    env = dict(os.environ, GOTOOLCHAIN="local", GOPROXY="off", GOSUMDB="off")
    checked, chosen = [], None
    for candidate in dict.fromkeys(p for p in candidates if p):
        if not Path(candidate).is_file():
            continue
        code, raw, error = capture([candidate, "version"], env=env)
        match = re.search(rb"\bgo(\d+\.\d+(?:\.\d+)?)\b", raw)
        detected = match[1].decode() if match else None
        exact = code == 0 and not error and detected == required
        checked.append({"path": candidate, "version": detected, "matches": exact, "error": error})
        if exact:
            chosen = candidate
            break
    return {"required_version": required, "selected": chosen, "checked": checked,
            "downloads_attempted": False}


SANDBOX_PROBE = r'''
import errno,json,os,pathlib,sys
checks={}
checks["host_private_marker_hidden"]=not pathlib.Path(sys.argv[1]).exists()
checks["controller_repo_hidden"]=not pathlib.Path(sys.argv[2]).exists()
checks["credentials_environment_cleared"]=not any(k in os.environ for k in
    ("ABLATION_PREFLIGHT_PRIVATE", "AUDIT_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY"))
checks["home_tmp"]=os.environ.get("HOME")=="/tmp"
checks["network_namespace_separate"]=os.readlink("/proc/self/ns/net")!=sys.argv[3]
checks["pid_namespace_separate"]=os.readlink("/proc/self/ns/pid")!=sys.argv[4]
try:
    pathlib.Path("/work/forbidden-write").write_bytes(b"probe")
    checks["candidate_read_only"]=False
except OSError as error:
    checks["candidate_read_only"]=error.errno in (errno.EROFS,errno.EACCES,errno.EPERM)
pathlib.Path("/output/probe").write_bytes(b"artifact")
checks["artifact_output_writable"]=True
print(json.dumps(checks,sort_keys=True))
sys.exit(0 if all(checks.values()) else 1)
'''


def isolation_probe(root, go):
    executable = shutil.which("bwrap")
    if not executable:
        return {"path": None, "usable": False, "reason": "bwrap_not_found"}
    python = next((p for p in ("/usr/bin/python3", "/usr/local/bin/python3", "/bin/python3") if Path(p).is_file()), None)
    if not python:
        return {"path": executable, "usable": False, "reason": "no_python_in_runner_mount_layout"}
    try:
        with tempfile.TemporaryDirectory(prefix="ablation-preflight-") as temporary:
            host = Path(temporary)
            work, output, private = host / "work", host / "output", host / "private-marker"
            work.mkdir()
            output.mkdir()
            private.write_bytes(b"synthetic probe marker; never a real credential")
            command = [executable, "--unshare-all", "--die-with-parent", "--new-session", "--clearenv"]
            for folder in ("/usr", "/lib", "/lib64", "/bin"):
                if Path(folder).exists():
                    command += ["--ro-bind", folder, folder]
            if go:
                command += ["--ro-bind", str(Path(go).resolve().parents[1]), "/go"]
            command += ["--ro-bind", str(work), "/work", "--tmpfs", "/tmp", "--proc", "/proc", "--dev", "/dev",
                        "--setenv", "PATH", "/go/bin:/usr/bin:/bin", "--setenv", "HOME", "/tmp",
                        "--setenv", "GOCACHE", "/tmp/gocache", "--setenv", "GOMAXPROCS", "2",
                        "--chdir", "/work", "--bind", str(output), "/output", python, "-c", SANDBOX_PROBE,
                        str(private), str(root), os.readlink("/proc/self/ns/net"), os.readlink("/proc/self/ns/pid")]
            code, raw, error = capture(command, env=dict(os.environ, ABLATION_PREFLIGHT_PRIVATE="synthetic-marker"))
            checks = json.loads(raw) if code == 0 and not error else {}
            safe = {name: value is True for name, value in checks.items() if name in
                    ("host_private_marker_hidden", "controller_repo_hidden", "credentials_environment_cleared", "home_tmp",
                     "network_namespace_separate", "pid_namespace_separate", "candidate_read_only", "artifact_output_writable")}
            return {"path": executable, "usable": code == 0 and len(safe) == 8 and all(safe.values()),
                    "exit_code": code, "error": error, "checks": safe, "go_mount_included": bool(go),
                    "reason": None if code == 0 else "namespace_or_mount_probe_failed; raw stderr suppressed"}
    except Exception as error:
        return {"path": executable, "usable": False, "reason": type(error).__name__}


def preflight(root):
    frozen, blockers = frozen_inputs(root)
    route = model_route(os.environ)
    blockers.extend(route["configuration_blockers"])
    tools = {name: shutil.which(name) for name in ("git", "bwrap", "codex")}
    tools["gcc_in_candidate_path"] = shutil.which("gcc", path="/usr/bin:/bin")
    if not tools["git"]:
        blockers.append("git not found on runner PATH")
    if not tools["gcc_in_candidate_path"]:
        blockers.append("gcc absent from candidate PATH; race/CGO support unverified")
    try:
        go = go_toolchain(root)
    except Exception as error:
        go = {"selected": None, "error": type(error).__name__, "downloads_attempted": False}
    if not go["selected"]:
        blockers.append("exact registered Go toolchain is not available locally; runner go_env may otherwise download it")
    isolation = isolation_probe(root, go["selected"])
    if not isolation["usable"]:
        blockers.append("bwrap executable is not proof of isolation: exact namespace/mount probe did not pass")
    home = Path(os.environ.get("CODEX_HOME", str(Path.home() / ".codex"))).expanduser().resolve()
    cli = cli_capability(tools["codex"], isolation, home)
    cli["config"] = codex_config(home / "config.toml")
    return {"schema": 1, "root": str(root), "status": "blocked" if blockers else "local_prerequisites_passed_remote_access_unverified",
            "status_scope": "current frozen evaluator; CLI alternatives require an adapter",
            "eval_executed": False, "api_or_model_calls": 0, "credential_files_read_directly": 0,
            "frozen": frozen, "tools": tools, "go": go, "isolation": isolation, "current_runner_route": route,
            "codex_alternative": cli, "blockers": blockers,
            "minimum_capability": {
                "current_runner": "one authorized chat/completions endpoint and credential, two distinct model IDs; worker supports system messages, tool calls and temperature=0; judge returns rubric JSON",
                "execution": "nine fresh runs (A/B/C x 3), git, exact Go, CGO/race toolchain, working bwrap isolation; no host skills or candidate shell access",
                "CLI_alternative": "existing authenticated CLI may be usable, but frozen ablation.py has no CLI adapter; do not relabel CLI login as AUDIT_API_KEY or alter locked runner silently"},
            "unverified": ["remote authentication, actual model identities, model availability and provider rate limits",
                           "CGO/race compilation and the hidden authentication probes (not run by preflight)",
                           "candidate transcripts and final diff blinding require auditing actual runs",
                           "judge receives diff, build flag, artifact size and probe booleans; artifact binary is not sent to judge",
                           "common.py and run.py are imported but outside runner-lock.json; their digests are recorded only"]}


def self_test():
    import unittest
    from unittest import mock

    class OfflineChecks(unittest.TestCase):
        def test_auth_output_never_discloses_credentials(self):
            raw = b"Logged in using an API key: sk-private-sentinel"
            result = auth_status(0, raw)
            self.assertEqual(result["status"], "authenticated_local_status")
            self.assertNotIn("sk-private-sentinel", json.dumps(result))
            self.assertEqual(auth_status(1, b"Not logged in")["status"], "not_authenticated")
            self.assertEqual(auth_status(0, b"", "timeout")["status"], "unknown")

        def test_model_route_rejects_same_judge_and_keeps_values_private(self):
            env = dict(zip(REQUIRED, ("https://provider.invalid/v1", "private-sentinel", "same-model", "same-model")))
            report = model_route(env)
            self.assertFalse(report["distinct_model_ids"])
            self.assertTrue(report["configuration_blockers"])
            self.assertNotIn("private-sentinel", json.dumps(report))
            env["AUDIT_JUDGE_MODEL"] = "distinct-judge"
            self.assertEqual(model_route(env)["configuration_blockers"], [])

        def test_embedded_url_credentials_are_rejected_without_echo(self):
            env = dict(zip(REQUIRED, ("https://user:private-sentinel@provider.invalid/v1", "key", "worker", "judge")))
            report = model_route(env)
            self.assertTrue(report["base_url_contains_auth_or_query"])
            self.assertNotIn("private-sentinel", json.dumps(report))

        def test_cli_auth_is_checked_without_audit_api_configuration(self):
            responses = [(0, b"Logged in using an API key: private-output-marker", None),
                         (0, b"--json --ephemeral --model --sandbox --output-last-message", None),
                         (0, b"codex-cli 1.2.3", None)]
            with tempfile.TemporaryDirectory() as folder, mock.patch.dict(os.environ, {}, clear=True), \
                    mock.patch(__name__ + ".capture", side_effect=responses) as run:
                home = Path(folder)
                report = cli_capability("/usr/local/bin/codex", {"path": "/usr/bin/bwrap", "usable": True}, home)
            self.assertEqual(report["auth"]["status"], "authenticated_local_status")
            self.assertNotIn("private-output-marker", json.dumps(report))
            self.assertEqual(len(run.call_args_list), 3)
            suffixes = (("login", "status"), ("exec", "--help"), ("--version",))
            for call, suffix in zip(run.call_args_list, suffixes):
                argv = call.args[0]
                self.assertEqual(argv[0], "/usr/bin/bwrap")
                self.assertIn("--unshare-all", argv)
                bind = argv.index("--ro-bind")
                self.assertEqual(argv[bind + 1:bind + 3], ["/", "/"])
                self.assertIn(["--ro-bind", str(home), str(home)], [argv[i:i + 3] for i in range(len(argv) - 2)])
                self.assertEqual(call.kwargs["env"]["CODEX_HOME"], str(home))
                self.assertEqual(argv[-len(suffix):], list(suffix))

        def test_cli_auth_is_unknown_when_offline_isolation_is_unavailable(self):
            with mock.patch(__name__ + ".capture") as run:
                report = cli_capability("/usr/local/bin/codex", {"usable": False})
            run.assert_not_called()
            self.assertEqual(report["auth"]["status"], "not_checked_offline_isolation_unavailable")

        def test_missing_cli_config_does_not_claim_provider_or_auth_absence(self):
            with tempfile.TemporaryDirectory() as folder:
                report = codex_config(Path(folder) / "config.toml")
            self.assertFalse(report["exists"])
            self.assertNotIn("auth", report)
            self.assertIn("do not rule out CLI defaults or authentication", report["scope"])

        def test_no_api_or_evaluator_entry_points_are_imported(self):
            import ast
            tree = ast.parse(Path(__file__).read_text())
            imports = [n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)]
            self.assertNotIn("ablation", imports)
            self.assertNotIn("urllib.request", imports)
            with mock.patch.object(shutil, "which", return_value=None):
                self.assertFalse(isolation_probe(Path("/missing"), None)["usable"])

    result = unittest.TextTestRunner().run(unittest.defaultTestLoader.loadTestsFromTestCase(OfflineChecks))
    return 0 if result.wasSuccessful() else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args(argv)
    if args.self_test:
        return self_test()
    report = preflight(args.root.resolve())
    print(json.dumps(report, sort_keys=True, indent=2))
    return 2 if report["blockers"] else 0


if __name__ == "__main__":
    sys.exit(main())
