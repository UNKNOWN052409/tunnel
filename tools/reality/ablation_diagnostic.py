#!/usr/bin/env python3
"""Offline, no-auth diagnostics for the frozen ablation CLI namespace.

Run on HEAD through ms-offload. This tool never authorizes an evaluation or
changes an amendment. Unknown output is hashed, never echoed.
"""

import argparse
import errno
import hashlib
import importlib.util
import itertools
import json
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
import tempfile
import time


LIMIT = 2 * 1024 * 1024
PUBLIC_PATH = "/usr/local/bin:/usr/bin:/bin"
FLAGS = frozenset(("--json", "--ephemeral", "--model", "--sandbox",
                   "--skip-git-repo-check", "--output-last-message", "--help"))
FIELDS = frozenset(("models", "slug", "display_name", "description", "priority",
                    "visibility", "availability", "supported_in_api", "base_instructions",
                    "model_messages", "shell_type", "default_reasoning_level",
                    "supported_reasoning_levels", "supports_reasoning_summaries",
                    "supports_verbosity", "default_verbosity", "apply_patch_tool_type",
                    "web_search_tool_type", "truncation_policy", "parallel_tool_calls",
                    "context_window", "effective_context_window_percent", "input_modalities",
                    "model_provider", "model_catalog_json", "model_instructions_file",
                    "model_reasoning_effort", "developer_instructions", "project_doc_max_bytes",
                    "web_search", "approval_policy", "sandbox_mode", "tools", "update_plan",
                    "history", "persistence", "features", "model_providers", "wire_api",
                    "requires_openai_auth", "request_max_retries", "stream_max_retries",
                    "cli_auth_credentials_store", "skip_host_skill_discovery", "name", "base_url"))
VALUES = frozenset(("disabled", "hidden", "none", "default", "shell_command", "unified_exec",
                    "read-only", "workspace-write", "danger-full-access", "medium", "responses",
                    "file", "never", "enabled", "auto", "local", "cached", "live"))
EXCEPTIONS = frozenset(("FileNotFoundError", "PermissionError", "OSError", "RuntimeError",
                        "ModuleNotFoundError", "ImportError", "ValueError", "TypeError",
                        "KeyError", "AttributeError", "JSONDecodeError", "Blocked"))
BLOCKER_CATEGORIES = {reason: reason for reason in (
    "input_byte_limit", "namespace_not_isolated", "v2_offline_command_not_isolated",
    "v2_offline_auth_mount_refused", "v2_broad_home_bind_refused", "diagnostic_boundary_failed",
    "unexpected_forwarded_request", "run_on_linux_head_via_ms_offload", "invalid_amendment_digest",
    "amendment_digest_mismatch", "frozen_adapter_digest_mismatch", "explicit_codex_executable_required",
    "registered_cli_distribution_mismatch")}
BLOCKER_CATEGORIES.update({
    "CLI target or distribution unavailable; no broader mount fallback": "cli_distribution_unavailable",
    "CLI symlink target is absent or not executable": "cli_target_not_executable",
    "CLI path crosses a credential or agent boundary": "cli_path_boundary_refused",
    "authorized standalone CLI bytes differ from the layout receipt": "registered_cli_bytes_mismatch",
    "CLI bytes changed while staging": "cli_snapshot_bytes_changed",
    "CLI source escaped its registered root while staging": "cli_snapshot_source_escape",
    "CLI source is no longer a regular file": "cli_snapshot_source_not_regular",
    "CLI namespace failed; raw output suppressed": "cli_namespace_receipt_unavailable",
    "CLI namespace launcher failed; raw output suppressed": "cli_namespace_launcher_failed",
    "optional skills or plugin inventory was injected": "optional_context_gate_rejection",
})


class Blocked(Exception):
    pass


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def encoded(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()


def read_public(path, limit=16 * LIMIT):
    with Path(path).open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise Blocked("input_byte_limit")
    return raw


def classify_line(line):
    """Emit constructed categories and finite public vocabulary, never raw text."""
    lower = line.lower()
    found = []
    if line.strip() in BLOCKER_CATEGORIES:
        found.append({"kind": BLOCKER_CATEGORIES[line.strip()]})
    if "unexpected argument" in lower or "unrecognized argument" in lower:
        item = {"kind": "unsupported_cli_flag"}
        flags = sorted(set(re.findall(r"--[a-z][a-z0-9-]*", line)) & FLAGS)
        if flags:
            item["flags"] = flags
        found.append(item)
    if "unrecognized subcommand" in lower or "unknown subcommand" in lower:
        found.append({"kind": "unsupported_cli_subcommand"})
    for marker, kind in (("unknown variant", "unknown_enum_variant"),
                         ("unknown field", "unknown_schema_field"),
                         ("missing field", "missing_schema_field"),
                         ("invalid type", "invalid_schema_type"),
                         ("invalid value", "invalid_config_value")):
        if marker in lower:
            item = {"kind": kind}
            match = re.search(re.escape(marker) + r"\s+[`'\"]([^`'\"]+)[`'\"]", line, re.I)
            if match:
                value = match.group(1)
                if "field" in kind and value in FIELDS:
                    item["field"] = value
                elif value in VALUES:
                    item["value"] = value
            found.append(item)
    if "toml parse error" in lower:
        item = {"kind": "toml_parse_error"}
        position = re.search(r"line\s+(\d{1,6}),?\s+column\s+(\d{1,6})", lower)
        if position:
            item.update(line=int(position[1]), column=int(position[2]))
        found.append(item)
    location = re.search(r"\b(?:in|at)\s+[`'\"]([a-z_]+(?:\.[a-z_]+){0,2})[`'\"]", line)
    if location and all(part in FIELDS for part in location[1].split(".")):
        found.append({"kind": "configuration_field", "field": location[1]})
    expected = re.search(r"\bexpected (?:a |an )?(boolean|bool|string|integer|sequence|map|struct)\b", lower)
    if expected and any("schema" in item["kind"] or "config" in item["kind"] for item in found):
        found.append({"kind": "expected_schema_type", "type": expected[1]})
    if any(s in lower for s in ("error loading config", "error parsing config", "failed to parse config",
                                 "failed to load model catalog", "failed to parse model catalog")):
        found.append({"kind": "cli_configuration_error"})
    exception = re.match(r"^([A-Za-z]+Error|Blocked):", line.strip())
    if exception and exception[1] in EXCEPTIONS:
        item = {"kind": "python_exception", "exception": exception[1]}
        number = re.search(r"\[Errno (\d{1,4})\]", line)
        if number:
            item["errno"] = int(number[1])
        found.append(item)
    if lower.startswith("bwrap:"):
        kind = "namespace_launcher_error"
        if "operation not permitted" in lower or "permission denied" in lower:
            kind = "namespace_permission_denied"
        elif "no such file or directory" in lower:
            kind = "namespace_path_unavailable"
        elif "unknown option" in lower or "unrecognized option" in lower:
            kind = "namespace_unsupported_option"
        found.append({"kind": kind})
    for marker, kind in (("no api key", "cli_auth_required_offline"),
                         ("not logged in", "cli_auth_required_offline"),
                         ("missing authentication", "cli_auth_required_offline"),
                         ("error while loading shared libraries", "cli_shared_library_unavailable"),
                         ("exec format error", "cli_executable_format_error"),
                         ("permission denied", "cli_permission_denied"),
                         ("no such file or directory", "cli_path_unavailable"),
                         ("failed to deserialize", "cli_deserialization_error"),
                         ("invalid json", "cli_invalid_json")):
        if marker in lower:
            found.append({"kind": kind})
    if "expected" in lower and any(x["kind"] in ("unknown_enum_variant", "invalid_config_value") for x in found):
        variants = sorted(set(re.findall(r"[`'\"]([a-z][a-z0-9_-]*)[`'\"]", line)) & VALUES)
        if variants:
            found.append({"kind": "public_enum_tokens", "values": variants})
    return found


def output_receipt(raw):
    findings, unknown, seen = [], [], set()
    lines = raw.decode("utf-8", "replace").splitlines()
    for line in lines:
        if not line.strip():
            continue
        items = classify_line(line)
        # CLI JSON errors receive the same allowlist, never a raw JSON dump.
        try:
            event = json.loads(line)
            if isinstance(event, dict) and event.get("type") in ("error", "turn.failed"):
                message = event.get("message", event.get("error", {}).get("message", "")
                                    if isinstance(event.get("error"), dict) else "")
                if isinstance(message, str):
                    items += classify_line(message)
        except (ValueError, TypeError):
            pass
        for item in items:
            key = encoded(item)
            if key not in seen and len(findings) < 32:
                findings.append(item)
                seen.add(key)
        if not items and len(unknown) < 32:
            unknown.append(digest(line.encode()))
    return {"bytes": len(raw), "sha256": digest(raw), "lines": len(lines),
            "findings": findings, "unknown_line_sha256": unknown}


def exception_receipt(error):
    name = type(error).__name__
    value = {"kind": "exception", "exception": name if name in EXCEPTIONS else "suppressed"}
    if isinstance(error, OSError) and isinstance(error.errno, int):
        value["errno"] = error.errno
    if name == "Blocked" and str(error) in BLOCKER_CATEGORIES:
        value["category"] = BLOCKER_CATEGORIES[str(error)]
    value["detail_sha256"] = digest(str(error).encode())
    return value


CONTEXT_MARKERS = (("skills_tag", r"<skills_instructions"), ("apps_tag", r"<apps_instructions"),
                   ("skills_phrase", r"available skills"), ("skills_heading", r"###? Skills\b"),
                   ("plugins_phrase", r"available plugins"))


def context_receipt(body, payload, protocol):
    """Only finite categories/locations and hashes; never request text or names."""
    result = {"locations": [], "locations_truncated": False, "privileged_items": 0,
              "scope": "privileged request fields only; marker presence does not prove a file was opened"}
    if not isinstance(body, dict):
        return {**result, "malformed_body": True}
    privileged = [body.get("instructions", "")]
    items = body.get("input", [])
    if not isinstance(items, list):
        items = []
        result["malformed_input"] = True

    def categories(text):
        return [name for name, pattern in CONTEXT_MARKERS if re.search(pattern, text, re.I)]

    def inspect(text, location):
        if not isinstance(text, str):
            return
        markers = []
        for name, pattern in CONTEXT_MARKERS:
            matches = list(itertools.islice(re.finditer(pattern, text, re.I), 1025))
            if matches:
                first = matches[0]
                prefix = text[text.rfind("\n", 0, first.start()) + 1:first.start()]
                markers.append({"category": name, "count": min(len(matches), 1024),
                                "count_capped": len(matches) > 1024,
                                "first_line": text.count("\n", 0, first.start()) + 1,
                                "first_at_line_start": not prefix.strip()})
        if not markers:
            return
        if len(result["locations"]) == 64:
            result["locations_truncated"] = True
            return
        origin = "exact_protocol" if text == protocol else (
            "exact_developer" if text == payload.get("developer") else "cli_added_or_transformed")
        rows = list(itertools.islice(re.finditer(r"(?im)^\s*[-*]\s+[^\n]*\(file:\s*[^\n]*SKILL\.md\)", text), 1025))
        entry = {**location, "markers": markers, "text_bytes": len(text.encode()),
                 "text_sha256": digest(text.encode()), "source_relation": origin,
                 "inventory_rows": min(len(rows), 1024), "inventory_rows_capped": len(rows) > 1024,
                 "skill_path_references": sum(1 for _ in itertools.islice(re.finditer(r"SKILL\.md\b", text, re.I), 1024)),
                 "host_skill_root_references": sum(1 for _ in itertools.islice(re.finditer(r"(?:\.agents|\.codex)/skills\b", text, re.I), 1024)),
                 "tag_bodies": []}
        for name, tag in (("skills_block", "skills_instructions"), ("apps_block", "apps_instructions")):
            for block in itertools.islice(re.finditer(r"<" + tag + r"\b[^>]*>(.*?)</" + tag + r"\s*>", text, re.I | re.S), 4):
                raw = block[1].encode()
                entry["tag_bodies"].append({"category": name, "empty": not block[1].strip(),
                                             "bytes": len(raw), "sha256": digest(raw)})
        result["locations"].append(entry)

    inspect(body.get("instructions"), {"field": "instructions"})
    for index, item in enumerate(items):
        if not isinstance(item, dict) or item.get("role") not in ("system", "developer"):
            continue
        privileged.append(item)
        result["privileged_items"] += 1
        location = {"field": "input", "index": index, "role": item["role"]}
        content = item.get("content")
        if isinstance(content, str):
            inspect(content, {**location, "content": "string"})
        elif isinstance(content, list):
            for part_index, part in enumerate(content):
                if isinstance(part, dict):
                    inspect(part.get("text"), {**location, "content": "text_part", "part_index": part_index})
        # Also classify a match in serialized keys/metadata, without echoing them.
        serialized = json.dumps(item)
        if categories(serialized) and not any(e.get("field") == "input" and e.get("index") == index
                                              for e in result["locations"]):
            inspect(serialized, {**location, "content": "serialized_item"})
    result["frozen_gate_marker_categories"] = categories(json.dumps(privileged))
    return result


def context_observer(adapter, payload, receipts):
    original = adapter.request_surface

    def checked(body, model):
        if len(receipts) < 2:
            try:
                receipts.append(context_receipt(body, payload, adapter.PROTOCOL))
            except Exception as error:
                receipts.append({"diagnostic_error": exception_receipt(error)})
        return original(body, model)  # Preserve all frozen acceptance/rejection behavior.

    return checked


def limits():
    import resource
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    resource.setrlimit(resource.RLIMIT_FSIZE, (LIMIT, LIMIT))
    resource.setrlimit(resource.RLIMIT_NOFILE, (256, 256))


def capture(argv, timeout, *, data=None, env=None):
    """Bound time, disk output and memory; execute argument vectors only."""
    environment = env if env is not None else {
        "PATH": PUBLIC_PATH, "HOME": "/tmp", "LANG": "C.UTF-8",
        "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"}
    started = time.time()
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        try:
            proc = subprocess.Popen(argv, stdin=subprocess.PIPE if data is not None else subprocess.DEVNULL,
                                    stdout=out, stderr=err, env=environment, start_new_session=True,
                                    preexec_fn=limits)
        except OSError as error:
            return {"launch_error": exception_receipt(error), "remote_started": started,
                    "remote_ended": time.time()}, b"", b""
        failure = None
        try:
            proc.communicate(data, timeout=timeout)
        except subprocess.TimeoutExpired:
            failure = "timeout"
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.communicate()
        out.seek(0)
        err.seek(0)
        stdout, stderr = out.read(LIMIT + 1), err.read(LIMIT + 1)
    if len(stdout) >= LIMIT or len(stderr) >= LIMIT:
        failure = failure or "output_limit"
    return {"exit_code": proc.returncode, "failure": failure, "remote_started": started,
            "remote_ended": time.time(), "stdout": output_receipt(stdout), "stderr": output_receipt(stderr)}, stdout, stderr


def adapter_module(path):
    sys.dont_write_bytecode = True
    spec = importlib.util.spec_from_file_location("frozen_ablation_adapter", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def namespace_command(adapter, capsule, mode):
    command = adapter.namespace()
    if "--unshare-all" not in command or "--share-net" in command or "--clearenv" not in command:
        raise Blocked("namespace_not_isolated")
    return command + ["--ro-bind", str(capsule), "/capsule",
                      "--ro-bind", str(Path(adapter.__file__).resolve()), "/adapter.py",
                      "--ro-bind", str(Path(__file__).resolve()), "/diagnostic.py",
                      "/usr/bin/python3", "/diagnostic.py", mode]


def v2_command(command, parent_net, child_mode="_v2inspect"):
    """Instrument the actual frozen cli_namespace command without relaxing it."""
    if (child_mode not in ("_v2inspect", "_contextinspect")
            or command[-3:] != ["/usr/bin/python3", "/adapter.py", "_capture"]
            or "--unshare-all" not in command or "--clearenv" not in command
            or "--share-net" in command or "--share-all" in command):
        raise Blocked("v2_offline_command_not_isolated")
    if any("auth.json" in str(word) for word in command):
        raise Blocked("v2_offline_auth_mount_refused")
    for index, word in enumerate(command):
        if word in ("--bind", "--ro-bind", "--dev-bind"):
            source, target = command[index + 1:index + 3]
            if source in ("/root", "/home") or target in ("/root", "/home/runner", "/home/runner/.codex"):
                raise Blocked("v2_broad_home_bind_refused")
    return command[:-3] + ["--ro-bind", str(Path(__file__).resolve()), "/diagnostic.py",
                           "/usr/bin/python3", "/diagnostic.py", child_mode, parent_net]


def frozen_child_receipt(adapter, payload, url):
    """Observe stdout/stderr before child_cli closes its bounded temporary files."""
    original = adapter.subprocess.Popen
    observed = {"remote_started": time.time()}

    class Process:
        def __init__(self, argv, **kwargs):
            self.streams = {name: kwargs[name] for name in ("stdout", "stderr")}
            self.process = original(argv, **kwargs)

        def __getattr__(self, name):
            return getattr(self.process, name)

        def communicate(self, *args, **kwargs):
            try:
                return self.process.communicate(*args, **kwargs)
            except subprocess.TimeoutExpired:
                observed["failure"] = "timeout"
                raise
            finally:
                if self.process.poll() is not None:
                    observed.update(exit_code=self.process.returncode, remote_ended=time.time())
                    for name, stream in self.streams.items():
                        position = stream.tell()
                        stream.seek(0, os.SEEK_END)
                        total = stream.tell()
                        stream.seek(0)
                        receipt = output_receipt(stream.read(LIMIT))
                        receipt.update(total_bytes=total, truncated=total > LIMIT)
                        observed[name] = receipt
                        stream.seek(position)

    adapter.subprocess.Popen = Process
    try:
        answer = adapter.child_cli(payload, url, True)
        observed["cli_summary"] = {"exit_code": answer.get("exit_code"),
                                    "event_count": len(answer.get("events", [])),
                                    "last_message_present": answer.get("last_message") is not None,
                                    "violations": output_receipt(encoded(answer.get("violations", [])))}
    except Exception as error:
        observed["launcher_error"] = exception_receipt(error)
    finally:
        adapter.subprocess.Popen = original
    return observed


def boundary(parent_net):
    isolated = os.readlink("/proc/self/ns/net") != parent_net
    # Only the empty synthetic home and work directory are inspected.
    clean = not Path("/home/runner").exists() and not any(Path("/work").iterdir())
    if not isolated or not clean:
        raise Blocked("diagnostic_boundary_failed")
    return {"network_namespace_distinct": isolated, "synthetic_home_initially_absent": clean,
            "work_initially_empty": True, "host_auth_mounted": False}


def executable_receipt(path):
    resolved = os.path.realpath(path)
    return {"entry_present": os.path.lexists(path), "target_present": os.path.isfile(path),
            "executable": os.access(path, os.X_OK), "symlink": os.path.islink(path),
            "target_within_standard_bind": any(resolved == p or resolved.startswith(p + "/")
                                                for p in ("/usr", "/bin", "/lib", "/lib64"))}


def cli_path_receipt(adapter, path, registered_source=None):
    """Metadata only, after the frozen adapter's credential-boundary check."""
    receipt = {"path_sha256": digest(str(path).encode())}
    stage = "authorization"
    try:
        path = adapter.cli_path(path)
        receipt["authorized_path"] = True
        stage = "entry"
        entry = path.lstat()
        receipt.update(entry_present=True, symlink=stat.S_ISLNK(entry.st_mode))
        stage = "target"
        resolved = path.resolve(strict=True)
        mode = resolved.stat().st_mode
        receipt.update(target_present=True, regular_file=stat.S_ISREG(mode),
                       readable=os.access(resolved, os.R_OK), executable=os.access(resolved, os.X_OK))
        if registered_source is not None:
            receipt["matches_registered_source"] = str(resolved) == registered_source
        receipt["category"] = ("cli_target_not_regular" if not receipt["regular_file"] else
                               "cli_target_not_readable" if not receipt["readable"] else
                               "cli_target_not_executable" if not receipt["executable"] else
                               "cli_metadata_available")
    except Exception as error:
        receipt["error"] = exception_receipt(error)
        if isinstance(error, FileNotFoundError):
            receipt[stage + "_present"] = False
            receipt["category"] = "cli_" + stage + "_missing"
        elif isinstance(error, PermissionError):
            receipt["category"] = "cli_" + stage + "_permission_denied"
        else:
            receipt["category"] = "cli_" + stage + "_check_failed"
    return receipt


def registered_distribution(adapter, args, plan, report):
    """Keep failed preconditions inspectable; never select a fallback executable."""
    try:
        distribution = adapter.cli_distribution(args.codex, args.cli_root)
        if distribution != plan.get("cli_distribution"):
            raise Blocked("registered_cli_distribution_mismatch")
        return distribution
    except Exception as error:
        registered = plan.get("cli_distribution", {})
        native = registered.get("executables", {}).get(registered.get("entry"), {})
        source = native.get("source")
        binding = {"requested_entry": cli_path_receipt(adapter, args.codex, source)}
        if isinstance(source, str):
            binding["registered_native_entry"] = cli_path_receipt(adapter, source, source)
        report.update(status="blocked", stage="cli_distribution", blocker=exception_receipt(error),
                      namespace_attempted=False, cli_binding=binding,
                      observations=["cli_distribution_precondition_failed", "cli_namespace_not_launched"])
        return None


def child(mode, parent_net=None):
    payload = json.loads(read_public("/capsule/call.json"))
    report = {"boundary": boundary(parent_net or payload.pop("parent_net")), "mode": mode,
              "actual_model_calls": 0, "credential_file_reads_by_controller": 0}
    adapter = adapter_module("/adapter.py")
    if mode in ("_v2inspect", "_contextinspect"):
        report["executable"] = executable_receipt(payload["codex"])
        original = adapter.request_surface
        if mode == "_contextinspect":
            report["context_receipts"] = []
            adapter.request_surface = context_observer(adapter, payload, report["context_receipts"])
        try:
            with adapter.Gate(payload["model"], "cli-auth-route", offline=True) as gate:
                report["cli_exec"] = frozen_child_receipt(adapter, payload, gate.url)
                report["offline_gate"] = {"request_count": gate.requests, "forwarded": gate.forwarded,
                                           "surface_present": gate.surface is not None,
                                           "problem": output_receipt(str(gate.problem).encode()) if gate.problem else None}
                if gate.surface is not None:
                    report["offline_gate"]["surface_sha256"] = digest(adapter.encoded(gate.surface))
                if gate.forwarded:
                    raise Blocked("unexpected_forwarded_request")
        finally:
            adapter.request_surface = original
        return report
    if mode == "_reproduce":
        result, stdout, _ = capture(["/usr/bin/python3", "/adapter.py", "_capture"], payload["timeout"],
                                    env={"PATH": PUBLIC_PATH, "HOME": "/home/runner", "LANG": "C.UTF-8"})
        report["frozen_entrypoint"] = result
        try:
            answer = json.loads(stdout)
            report["frozen_receipt"] = {"valid_json": isinstance(answer, dict),
                                         "request_count": answer.get("requests") if isinstance(answer, dict) else None,
                                         "surface_present": isinstance(answer, dict) and answer.get("surface") is not None}
            if isinstance(answer, dict) and answer.get("problem"):
                report["frozen_receipt"]["problem"] = output_receipt(str(answer["problem"]).encode())
        except ValueError:
            report["frozen_receipt"] = {"valid_json": False}
        return report
    report["executable"] = executable_receipt(payload["codex"])
    home = Path("/home/runner/.codex")
    home.mkdir(parents=True)
    environment = {"PATH": PUBLIC_PATH, "HOME": "/home/runner", "CODEX_HOME": str(home),
                   "LANG": "C.UTF-8", "NO_COLOR": "1"}
    # Same frozen config and exec vector. No auth mount, --share-net or upstream.
    with adapter.Gate(payload["model"], "cli-auth-route", offline=True) as gate:
        config = "developer_instructions = " + json.dumps(payload["developer"]) + "\n" + adapter.cli_config(gate.url, False)
        (home / "config.toml").write_text(config)
        report["config_sha256"] = digest(config.encode())
        argv = [payload["codex"], "exec", "--json", "--ephemeral", "--model", payload["model"],
                "--sandbox", "read-only", "--skip-git-repo-check", "--output-last-message", "/tmp/final.txt", "-"]
        result, _, _ = capture(argv, payload["timeout"], data=payload["prompt"].encode(), env=environment)
        report["cli_exec"] = result
        report["offline_gate"] = {"request_count": gate.requests, "forwarded": gate.forwarded,
                                    "surface_present": gate.surface is not None,
                                    "problem": output_receipt(str(gate.problem).encode()) if gate.problem else None}
        if gate.surface is not None:
            report["offline_gate"]["surface_sha256"] = digest(adapter.encoded(gate.surface))
        if gate.forwarded:
            raise Blocked("unexpected_forwarded_request")
    return report


def run(args):
    if os.name != "posix" or not Path("/proc/self/ns/net").exists():
        raise Blocked("run_on_linux_head_via_ms_offload")
    if not re.fullmatch(r"[0-9a-f]{64}", args.amendment_sha):
        raise Blocked("invalid_amendment_digest")
    raw = read_public(args.state / "amendment.json")
    if digest(raw) != args.amendment_sha:
        raise Blocked("amendment_digest_mismatch")
    plan = json.loads(raw)
    adapter_path = Path(__file__).with_name("ablation_cli.py")
    if digest(read_public(adapter_path)) != plan.get("adapter_sha256"):
        raise Blocked("frozen_adapter_digest_mismatch")
    if not Path(args.codex).is_absolute() or Path(args.codex).name != "codex":
        raise Blocked("explicit_codex_executable_required")
    adapter = adapter_module(adapter_path)
    payload = adapter.capsule(plan, args.role, "Offline capability only.", [{"role": "user", "content": "Return finish."}])
    report = {"schema": 1, "status": "offline_diagnostic_only", "amendment_sha256": args.amendment_sha,
              "adapter_sha256": plan["adapter_sha256"], "diagnostic_sha256": digest(read_public(__file__)),
              "role": args.role, "actual_model_calls": 0, "worker_evaluations": 0,
              "credential_file_reads_by_controller": 0, "state_written": False, "probes": {}}
    if args.mode in ("v2inspect", "contextinspect"):
        distribution = registered_distribution(adapter, args, plan, report)
        if distribution is None:
            return report
        with tempfile.TemporaryDirectory(prefix="ablation-v2-diagnostic-") as temporary:
            runtime = adapter.stage_cli(distribution, Path(temporary) / "distribution")
            original = adapter.execute
            child_mode = "_contextinspect" if args.mode == "contextinspect" else "_v2inspect"

            def observed_execute(command, *, timeout):
                command = v2_command(command, os.readlink("/proc/self/ns/net"), child_mode)
                result, stdout, stderr = capture(command, timeout)
                report["probes"][args.mode] = {"namespace": result}
                try:
                    answer = json.loads(stdout)
                    if (not isinstance(answer, dict) or answer.get("mode") != child_mode
                            or not ("boundary" in answer or "error" in answer)):
                        raise ValueError("invalid diagnostic receipt")
                    report["probes"][args.mode]["diagnostic"] = answer
                except ValueError:
                    pass
                return {"code": result.get("exit_code", -1), "failure": result.get("failure"),
                        "stdout": stdout.decode("utf-8", "replace"), "stderr": stderr.decode("utf-8", "replace")}

            adapter.execute = observed_execute
            try:
                adapter.cli_namespace(payload, args.codex, offline=True, timeout=args.timeout, runtime=runtime)
            except Exception as error:
                report["launcher_error"] = exception_receipt(error)
            finally:
                adapter.execute = original
        report["observations"] = observations(report["probes"])
        return report
    with tempfile.TemporaryDirectory(prefix="ablation-diagnostic-") as temporary:
        folder = Path(temporary)
        (folder / "models.json").write_bytes(adapter.encoded(payload["catalog"]))
        (folder / "base.txt").write_text(adapter.PROTOCOL)
        (folder / "call.json").write_bytes(encoded({**payload, "codex": args.codex, "timeout": args.timeout,
                                                    "parent_net": os.readlink("/proc/self/ns/net")}))
        for mode in ("_reproduce", "_inspect"):
            result, stdout, _ = capture(namespace_command(adapter, folder, mode), args.timeout + 8)
            item = {"namespace": result}
            try:
                answer = json.loads(stdout)
                # Only this trusted diagnostic's structured, already-redacted report.
                if (not isinstance(answer, dict) or answer.get("mode") != mode
                        or not ("boundary" in answer or "error" in answer)):
                    raise ValueError("invalid diagnostic receipt")
                item["diagnostic"] = answer
            except ValueError:
                item["blocker"] = "namespace_diagnostic_receipt_unavailable"
            report["probes"][mode[1:]] = item
    report["observations"] = observations(report["probes"])
    return report


def observations(probes):
    result = []
    for mode, item in probes.items():
        outer = item["namespace"]
        if outer.get("launch_error") or outer.get("failure") or outer.get("exit_code") != 0:
            result.append(mode + "_namespace_or_diagnostic_failed")
        inner = item.get("diagnostic", {})
        if inner.get("error"):
            result.append(mode + "_diagnostic_exception")
        if mode == "reproduce" and inner.get("frozen_receipt", {}).get("valid_json") is False:
            result.append("frozen_entrypoint_returned_no_json")
        if mode in ("inspect", "v2inspect", "contextinspect") and inner:
            executable = inner.get("executable", {})
            if executable.get("target_present") is False:
                result.append("cli_target_unavailable_in_namespace")
                if executable.get("symlink") and executable.get("target_within_standard_bind") is False:
                    result.append("cli_symlink_target_outside_standard_namespace_binds")
            elif executable.get("executable") is False:
                result.append("cli_target_not_executable")
            if inner.get("cli_exec", {}).get("launch_error"):
                result.append("cli_process_launch_failed")
            gate = inner.get("offline_gate", {})
            if gate.get("problem"):
                result.append("offline_request_rejected_by_frozen_gate")
            elif gate.get("request_count") == 1 and gate.get("surface_present"):
                result.append("offline_request_surface_captured_without_inference")
            elif gate.get("request_count") == 0:
                result.append("cli_sent_no_offline_request")
            for receipt in inner.get("context_receipts", []):
                if receipt.get("frozen_gate_marker_categories"):
                    result.append("optional_context_markers_in_privileged_request")
                if any(e.get("inventory_rows", 0) for e in receipt.get("locations", [])):
                    result.append("optional_context_inventory_rows_present")
                if any(e.get("source_relation") in ("exact_protocol", "exact_developer")
                       for e in receipt.get("locations", [])):
                    result.append("optional_context_marker_in_exact_configured_text")
    return result


def self_test():
    import unittest
    from types import SimpleNamespace
    from unittest.mock import patch

    class DiagnosticTests(unittest.TestCase):
        def test_actual_distribution_blocker_is_categorized_without_unknown_details(self):
            adapter_blocked = type("Blocked", (Exception,), {})
            reason = "CLI target or distribution unavailable; no broader mount fallback"
            receipt = exception_receipt(adapter_blocked(reason))
            self.assertEqual(receipt["category"], "cli_distribution_unavailable")
            self.assertEqual(receipt["detail_sha256"],
                             "a29a5fafa62b2c4ce39b7c96318faf7d4aea238f321047229a36074ea4087bd5")
            self.assertNotIn("category", exception_receipt(adapter_blocked(reason + " SECRET_SENTINEL")))
            self.assertNotIn("SECRET_SENTINEL", json.dumps(exception_receipt(Blocked("SECRET_SENTINEL"))))
            self.assertEqual(classify_line("optional skills or plugin inventory was injected"),
                             [{"kind": "optional_context_gate_rejection"}])

        def test_cli_binding_distinguishes_missing_entry_target_and_registered_file_without_reads(self):
            adapter = SimpleNamespace(cli_path=Path)
            with tempfile.TemporaryDirectory() as temporary:
                folder = Path(temporary)
                target, entry = folder / "registered", folder / "codex"
                target.write_bytes(b"SECRET_SENTINEL")
                target.chmod(0o755)
                entry.symlink_to(target)
                with patch.object(Path, "open", side_effect=AssertionError("content read forbidden")):
                    valid = cli_path_receipt(adapter, entry, str(target))
                    missing = cli_path_receipt(adapter, folder / "absent")
                    target.unlink()
                    dangling = cli_path_receipt(adapter, entry)
                self.assertEqual(valid["category"], "cli_metadata_available")
                self.assertTrue(valid["matches_registered_source"])
                self.assertEqual(missing["category"], "cli_entry_missing")
                self.assertFalse(missing["entry_present"])
                self.assertEqual(dangling["category"], "cli_target_missing")
                self.assertTrue(dangling["entry_present"])
                self.assertNotIn("SECRET_SENTINEL", json.dumps([valid, missing, dangling]))
                self.assertNotIn(temporary, json.dumps([valid, missing, dangling]))

        def test_cli_binding_denial_precedes_metadata_access(self):
            def denied(path):
                raise Blocked("CLI path crosses a credential or agent boundary")
            with patch.object(Path, "lstat", side_effect=AssertionError("denied path inspected")):
                receipt = cli_path_receipt(SimpleNamespace(cli_path=denied), "/private/SECRET_SENTINEL/codex")
            self.assertEqual(receipt["error"]["category"], "cli_path_boundary_refused")
            self.assertNotIn("SECRET_SENTINEL", json.dumps(receipt))

        def test_failed_distribution_keeps_receipt_and_never_selects_registered_fallback(self):
            from unittest.mock import Mock
            with tempfile.TemporaryDirectory() as temporary:
                args = SimpleNamespace(codex=str(Path(temporary) / "codex"), cli_root=None)
                plan = {"cli_distribution": {"entry": "bin/codex", "executables": {
                    "bin/codex": {"source": str(Path(temporary) / "registered")}}}}
                frozen = Mock(side_effect=Blocked("CLI target or distribution unavailable; no broader mount fallback"))
                adapter = SimpleNamespace(cli_distribution=frozen, cli_path=Path)
                report = {"actual_model_calls": 0, "worker_evaluations": 0, "probes": {}}
                self.assertIsNone(registered_distribution(adapter, args, plan, report))
                frozen.assert_called_once_with(args.codex, None)
                self.assertEqual(report["blocker"]["category"], "cli_distribution_unavailable")
                self.assertEqual(report["cli_binding"]["requested_entry"]["category"], "cli_entry_missing")
                self.assertFalse(report["namespace_attempted"])
                self.assertEqual(report["probes"], {})
                adapter.cli_distribution = lambda *args: {"changed": True}
                self.assertIsNone(registered_distribution(adapter, args, plan, report))
                self.assertEqual(report["blocker"]["category"], "registered_cli_distribution_mismatch")

        def test_blocked_precondition_returns_nonzero_from_main(self):
            import contextlib
            import io
            output = io.StringIO()
            with patch(__name__ + ".run", return_value={"status": "blocked"}), contextlib.redirect_stdout(output):
                code = main(["--state", "/public/state", "--amendment-sha", "0" * 64])
            self.assertEqual(code, 2)
            self.assertEqual(json.loads(output.getvalue())["status"], "blocked")

        def test_context_locations_and_catalog_shape_never_echo_text(self):
            text = ("<skills_instructions>\n## Skills\n### Available skills\n"
                    "- private-name: SECRET_SENTINEL (file: /private/SECRET_SENTINEL/SKILL.md)\n"
                    "</skills_instructions>")
            body = {"instructions": "fixed", "input": [{"role": "developer", "content": [
                {"type": "input_text", "text": text}]}]}
            receipt = context_receipt(body, {"developer": "fixed developer"}, "fixed")
            self.assertEqual(receipt["privileged_items"], 1)
            entry, = receipt["locations"]
            self.assertEqual((entry["field"], entry["index"], entry["role"], entry["part_index"]),
                             ("input", 0, "developer", 0))
            self.assertEqual(entry["inventory_rows"], 1)
            self.assertEqual(entry["skill_path_references"], 1)
            self.assertFalse(entry["tag_bodies"][0]["empty"])
            self.assertIn("skills_tag", receipt["frozen_gate_marker_categories"])
            for secret in ("SECRET_SENTINEL", "private-name", "/private/"):
                self.assertNotIn(secret, json.dumps(receipt))

        def test_context_inline_reference_and_empty_block_are_distinguished(self):
            reference = "Do not enumerate available skills."
            receipt = context_receipt({"instructions": reference}, {"developer": reference}, "fixed")
            entry, = receipt["locations"]
            self.assertEqual(entry["source_relation"], "exact_developer")
            self.assertFalse(entry["markers"][0]["first_at_line_start"])
            self.assertEqual(entry["inventory_rows"], 0)
            empty = context_receipt({"instructions": "<skills_instructions>\n </skills_instructions>"}, {}, "fixed")
            self.assertTrue(empty["locations"][0]["tag_bodies"][0]["empty"])
            self.assertEqual(empty["frozen_gate_marker_categories"], ["skills_tag"])

        def test_context_ignores_user_markers_and_accounts_for_privileged_metadata(self):
            body = {"input": [{"role": "user", "content": "<skills_instructions> SECRET_SENTINEL"},
                              {"role": "developer", "content": "fixed", "available skills": "SECRET_SENTINEL"}]}
            receipt = context_receipt(body, {}, "fixed")
            self.assertEqual(receipt["privileged_items"], 1)
            entry, = receipt["locations"]
            self.assertEqual((entry["index"], entry["content"]), (1, "serialized_item"))
            self.assertEqual(receipt["frozen_gate_marker_categories"], ["skills_phrase"])
            self.assertNotIn("SECRET_SENTINEL", json.dumps(receipt))

        def test_context_counts_and_locations_are_bounded_and_malformed_inputs_safe(self):
            receipt = context_receipt({"instructions": "available skills " * 1100}, {}, "fixed")
            marker = receipt["locations"][0]["markers"][0]
            self.assertEqual(marker["count"], 1024)
            self.assertTrue(marker["count_capped"])
            receipt = context_receipt({"input": [{"role": "system", "content": "## Skills"}] * 65}, {}, "fixed")
            self.assertEqual(len(receipt["locations"]), 64)
            self.assertTrue(receipt["locations_truncated"])
            self.assertTrue(context_receipt([], {}, "fixed")["malformed_body"])
            self.assertTrue(context_receipt({"input": None}, {}, "fixed")["malformed_input"])

        def test_context_observer_preserves_acceptance_rejection_and_diagnostic_failure(self):
            calls, receipts = [], []

            def frozen(body, model):
                calls.append((body, model))
                if body.get("reject"):
                    raise Blocked("frozen_rejection")
                return body

            adapter = SimpleNamespace(PROTOCOL="fixed", request_surface=frozen)
            observe = context_observer(adapter, {}, receipts)
            body = {"instructions": "fixed"}
            self.assertIs(observe(body, "worker"), body)
            rejected = {"instructions": "available skills", "reject": True}
            with self.assertRaisesRegex(Blocked, "frozen_rejection"):
                observe(rejected, "worker")
            self.assertEqual(calls, [(body, "worker"), (rejected, "worker")])
            self.assertEqual(len(receipts), 2)
            self.assertIs(adapter.request_surface, frozen)
            broken, receipts = {"instructions": object()}, []
            self.assertIs(context_observer(adapter, {}, receipts)(broken, "worker"), broken)
            self.assertIn("diagnostic_error", receipts[0])

        def test_context_observations_separate_marker_and_inventory_evidence(self):
            receipt = context_receipt({"instructions": "available skills"}, {"developer": "available skills"}, "fixed")
            probes = {"contextinspect": {"namespace": {"exit_code": 0}, "diagnostic": {
                "executable": {"target_present": True, "executable": True},
                "offline_gate": {"request_count": 1, "surface_present": False, "forwarded": 0,
                                 "problem": {"bytes": 1}}, "context_receipts": [receipt]}}}
            found = observations(probes)
            self.assertIn("offline_request_rejected_by_frozen_gate", found)
            self.assertIn("optional_context_markers_in_privileged_request", found)
            self.assertIn("optional_context_marker_in_exact_configured_text", found)
            self.assertNotIn("optional_context_inventory_rows_present", found)
            self.assertNotIn("offline_request_surface_captured_without_inference", found)

        def test_v2_instruments_actual_offline_command_only(self):
            command = ["bwrap", "--unshare-all", "--clearenv", "--ro-bind", "/snapshot/bin/codex", "/cli/bin/codex",
                       "--ro-bind", "/public/capsule", "/capsule", "/usr/bin/python3", "/adapter.py", "_capture"]
            actual = v2_command(command, "net:[123]")
            self.assertEqual(actual[:len(command) - 3], command[:-3])
            self.assertEqual(actual[-4:], ["/usr/bin/python3", "/diagnostic.py", "_v2inspect", "net:[123]"])
            self.assertNotIn("--share-net", actual)
            context = v2_command(command, "net:[123]", "_contextinspect")
            self.assertEqual(context[:-2], actual[:-2])
            self.assertEqual(context[-2:], ["_contextinspect", "net:[123]"])
            for extra in (["--share-net"], ["--ro-bind", "/private/auth.json", "/home/runner/.codex/auth.json"],
                          ["--ro-bind", "/root", "/root"], ["--bind", "/home", "/home/runner"]):
                with self.assertRaises(Blocked):
                    v2_command(command[:-3] + extra + command[-3:], "net:[123]")
                with self.assertRaises(Blocked):
                    v2_command(command[:-3] + extra + command[-3:], "net:[123]", "_contextinspect")
            with self.assertRaises(Blocked):
                v2_command(command[:-1] + ["_cli"], "net:[123]")
            with self.assertRaises(Blocked):
                v2_command(command, "net:[123]", "_cli")

        def test_v2_observes_frozen_child_before_stream_close_without_raw_output(self):
            class FakeProcess:
                returncode = 2

                def __init__(self, argv, **kwargs):
                    self.outputs = kwargs

                def communicate(self, *args, **kwargs):
                    self.outputs["stdout"].write(encoded({"type": "error", "message": "unknown field `shell_type`: SECRET_SENTINEL"}))
                    self.outputs["stderr"].write(b'invalid type: string "SECRET_SENTINEL", expected boolean in `tools.update_plan`\n')

                def poll(self):
                    return self.returncode

            adapter = SimpleNamespace(subprocess=SimpleNamespace(Popen=FakeProcess))

            def frozen(payload, url, offline):
                self.assertTrue(offline)
                with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
                    process = adapter.subprocess.Popen(["/cli/bin/codex"], stdout=out, stderr=err)
                    process.communicate(b"fixture", timeout=1)
                return {"exit_code": process.returncode, "events": [], "last_message": None, "violations": []}

            adapter.child_cli = frozen
            result = frozen_child_receipt(adapter, {}, "http://127.0.0.1/offline")
            self.assertEqual(result["exit_code"], 2)
            self.assertIn({"kind": "unknown_schema_field", "field": "shell_type"}, result["stdout"]["findings"])
            self.assertIn({"kind": "configuration_field", "field": "tools.update_plan"}, result["stderr"]["findings"])
            self.assertNotIn("SECRET_SENTINEL", json.dumps(result))
            self.assertFalse(result["stderr"]["truncated"])
            self.assertIs(adapter.subprocess.Popen, FakeProcess)

        def test_v2_child_exception_is_hashed_and_instrumentation_restored(self):
            sentinel = object()
            adapter = SimpleNamespace(subprocess=SimpleNamespace(Popen=sentinel))

            def failing(*args):
                raise ValueError("SECRET_SENTINEL")

            adapter.child_cli = failing
            result = frozen_child_receipt(adapter, {}, "http://127.0.0.1/offline")
            self.assertEqual(result["launcher_error"]["exception"], "ValueError")
            self.assertNotIn("SECRET_SENTINEL", json.dumps(result))
            self.assertIs(adapter.subprocess.Popen, sentinel)

        def test_v2_no_request_is_reported_without_inference_claim(self):
            probes = {"v2inspect": {"namespace": {"exit_code": 0}, "diagnostic": {
                "executable": {"target_present": True, "executable": True},
                "cli_exec": {"exit_code": 2}, "offline_gate": {
                    "request_count": 0, "surface_present": False, "problem": None, "forwarded": 0}}}}
            self.assertEqual(observations(probes), ["cli_sent_no_offline_request"])

        def test_only_known_flag_is_exposed(self):
            value = output_receipt(b"error: unexpected argument '--ephemeral' found\nsecret --account-secret\n")
            self.assertEqual(value["findings"], [{"kind": "unsupported_cli_flag", "flags": ["--ephemeral"]}])
            self.assertNotIn("account-secret", json.dumps(value))

        def test_secrets_and_paths_are_not_echoed_in_known_errors(self):
            for line in ("unknown variant `SECRET_TOKEN`", "unknown field `Authorization`",
                         "FileNotFoundError: [Errno 2] No such file or directory: '/private/SECRET_TOKEN'",
                         "error: unexpected argument '--SECRET_TOKEN' found"):
                self.assertNotIn("SECRET_TOKEN", json.dumps(output_receipt(line.encode())))
            self.assertEqual(classify_line("unknown variant `disabled`"),
                             [{"kind": "unknown_enum_variant", "value": "disabled"}])

        def test_unknown_output_is_hashed(self):
            raw = b"Authorization: Bearer sensitive\nHOME=/private/location\n"
            value = output_receipt(raw)
            self.assertEqual(value["sha256"], digest(raw))
            self.assertEqual(value["unknown_line_sha256"], [digest(x) for x in raw.splitlines()])
            self.assertEqual(value["findings"], [])

        def test_json_schema_error_is_classified_without_raw_message(self):
            value = output_receipt(encoded({"type": "error", "message": "unknown field `shell_type`: sensitive"}))
            self.assertIn({"kind": "unknown_schema_field", "field": "shell_type"}, value["findings"])
            self.assertNotIn("sensitive", json.dumps(value))

        def test_positions_and_errno_survive(self):
            self.assertEqual(classify_line("TOML parse error at line 8, column 2"),
                             [{"kind": "toml_parse_error", "line": 8, "column": 2}])
            value = exception_receipt(FileNotFoundError(errno.ENOENT, "sensitive"))
            self.assertEqual(value["errno"], errno.ENOENT)
            self.assertNotIn("sensitive", json.dumps(value))

        def test_config_type_and_location_are_finite_public_tokens(self):
            findings = classify_line('invalid type: string "sensitive", expected boolean in `tools.update_plan`')
            self.assertIn({"kind": "expected_schema_type", "type": "boolean"}, findings)
            self.assertIn({"kind": "configuration_field", "field": "tools.update_plan"}, findings)
            self.assertNotIn("sensitive", json.dumps(findings))

        def test_receipt_size_is_bounded(self):
            value = output_receipt(b"private text\n" * 1000)
            self.assertEqual(len(value["unknown_line_sha256"]), 32)

        def test_namespace_never_adds_auth_or_shared_network(self):
            class Adapter:
                __file__ = __file__

                @staticmethod
                def namespace():
                    return ["bwrap", "--unshare-all", "--clearenv"]
            command = namespace_command(Adapter, "/capsule-input", "_inspect")
            self.assertNotIn("--share-net", command)
            self.assertFalse(any("auth.json" in word for word in command))
            self.assertEqual(command[-3:], ["/usr/bin/python3", "/diagnostic.py", "_inspect"])
            Adapter.namespace = staticmethod(lambda: ["bwrap", "--unshare-all", "--clearenv", "--share-net"])
            with self.assertRaises(Blocked):
                namespace_command(Adapter, "/capsule-input", "_inspect")

        def test_expected_offline_rejection_is_not_a_launch_failure(self):
            probes = {"inspect": {"namespace": {"exit_code": 0}, "diagnostic": {
                "executable": {"target_present": True, "executable": True},
                "cli_exec": {"exit_code": 1}, "offline_gate": {
                    "request_count": 1, "surface_present": True, "problem": None, "forwarded": 0}}}}
            self.assertEqual(observations(probes), ["offline_request_surface_captured_without_inference"])

        def test_missing_namespace_cli_target_is_distinguished(self):
            probes = {"inspect": {"namespace": {"exit_code": 0}, "diagnostic": {
                "executable": {"target_present": False}, "cli_exec": {"launch_error": {}},
                "offline_gate": {"request_count": 0}}}}
            self.assertIn("cli_target_unavailable_in_namespace", observations(probes))

    return 0 if unittest.TextTestRunner().run(unittest.defaultTestLoader.loadTestsFromTestCase(DiagnosticTests)).wasSuccessful() else 1


def main(argv=None):
    values = list(sys.argv[1:] if argv is None else argv)
    if values and values[0] in ("_reproduce", "_inspect", "_v2inspect", "_contextinspect"):
        try:
            report = child(values[0], values[1] if len(values) > 1 else None)
            code = 0
        except Exception as error:
            report, code = {"mode": values[0], "status": "blocked", "error": exception_receipt(error),
                            "actual_model_calls": 0}, 2
        print(json.dumps(report, sort_keys=True))
        return code
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path)
    parser.add_argument("--amendment-sha")
    parser.add_argument("--codex", default="/usr/local/bin/codex")
    parser.add_argument("--role", choices=("worker", "judge"), default="worker")
    parser.add_argument("--mode", choices=("legacy", "v2inspect", "contextinspect"), default="legacy")
    parser.add_argument("--cli-root", type=Path)
    parser.add_argument("--timeout", type=int, choices=range(5, 61), default=30)
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args(values)
    if args.self_test:
        return self_test()
    if args.state is None or args.amendment_sha is None:
        parser.error("--state and --amendment-sha are required")
    try:
        report = run(args)
        code = 2 if report.get("status") == "blocked" else 0
    except Exception as error:
        report = {"status": "blocked", "actual_model_calls": 0, "worker_evaluations": 0,
                  "blocker": exception_receipt(error)}
        code = 2
    print(json.dumps(report, sort_keys=True))
    return code


if __name__ == "__main__":
    sys.exit(main())
