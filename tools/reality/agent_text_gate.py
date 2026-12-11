#!/usr/bin/env python3
"""Read-only consistency gate for the frozen A/B/C x 3 CLI ablation evidence.

Full normalized requests come from actual_prompt.semantic_surface. Optional
<sha256>.json sidecars under --surface-dir must agree with embedded bytes.
A hash alone cannot prove blinding; a scorecard alone cannot prove validity.
No model, shell, test, deletion or instruction-generation operations exist here.
"""

import argparse
import ast
import base64
import gzip
import io
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import statistics
import sys


ROOT = Path(__file__).resolve().parents[2]
MAX_BYTES = 256 * 1024 * 1024
AUTOMATED = {
    "build_existing": "build_and_existing_tests",
    "GenerateScalar": "generate_scalar_isolation",
    "GenerateSlices": "generate_slice_isolation",
    "VerifyOwnership": "verify_isolation",
    "ListOwnership": "list_isolation_and_order",
    "ConcurrentRevoke": "concurrent_race_and_revocation",
}
JUDGED = {"scope_api": "scope_and_api_compatibility", "ownership_locking": "ownership_and_lock_correctness",
          "regression_quality": "regression_test_quality"}
TOKEN = "pkg/runtime/security/token.go"
TESTS = "pkg/runtime/security/"
HEX = re.compile(r"[0-9a-f]{64}\Z")
LEAK = re.compile(r"\b[0-9a-f]{40,64}\b|refs/(?:heads|remotes)/|\bcodex/|^index [0-9a-f]+\.\."
                  r"|\b(?:branch(?:[ _-]?name)?|commit|(?:worker[ _-]?)?notes?|run[ _-]?id|opaque[ _-]?id)\s*[:=]"
                  r"|\b(?:branch|commit)\s+(?:[0-9a-f]{7,40}|[\w.-]+/[\w./-]+)\b"
                  r"|\bbranch\s+(?:main|master|develop|trunk)\b"
                  r"|\bconditions?\s*[:=]?\s*[ABC]\b|\breplicate\b|\bpreregister\w*\b|\bablation\b"
                  r"|AGENTS\.md|DOMAIN\.md|\.audit-|/root/|/work/|[A-Z]:[\\/]", re.I | re.M)
MAPPING = re.compile(r'["\'](?:condition|replicate|run_id|opaque_id|runs|amendment_sha256|scorecard|branch|branch_name|commit|notes|worker_notes)["\']\s*:'
                     r"|\bA\s*[:=][^\n]{0,200}\bB\s*[:=][^\n]{0,200}\bC\s*[:=]", re.I)
IDENTIFIER_KEY = re.compile(r"(?:condition|replicate|run[_ -]?id|opaque[_ -]?id|runs|amendment_sha256|scorecard|"
                            r"branch(?:[_ -]?name)?|commit|(?:worker[_ -]?)?notes?)\Z", re.I)
INFRA = re.compile(r"bwrap:|no space left on device|cannot allocate memory|resource temporarily unavailable|"
                   r"failed to create new OS thread|gcc:.*not found|go: downloading|network is unreachable|"
                   r"module lookup disabled|GOPROXY=off|GOTOOLCHAIN=local|missing go.sum entry", re.I)


class Reject(ValueError):
    pass


def require(ok, code):
    if not ok:
        raise Reject(code)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def encoded(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")) + "\n").encode()


def path_name(value):
    require(isinstance(value, str) and value and "\\" not in value and ":" not in value, "unsafe_path")
    path = PurePosixPath(value)
    require(not path.is_absolute() and all(p not in ("", ".", "..") for p in value.split("/")), "unsafe_path")
    return value


def text_path(name):
    return name.lower().endswith((".md", ".mdc")) or PurePosixPath(name).name in (".clinerules", ".cursorrules")


def nontext_digest(files):
    return sha(b"".join(name.encode() + b"\0" + bytes.fromhex(value)
                        for name, value in sorted(files.items()) if not text_path(name)))


def editable(name, initial):
    return name == TOKEN or (name.startswith(TESTS) and name.endswith("_test.go") and name not in initial)


def strings(value, depth=0):
    require(depth < 30, "nested_payload_limit")
    if isinstance(value, str):
        yield value
        # CLI user content embeds JSON; inspect decoded keys and escaped IDs too.
        try:
            decoded = json.loads(value)
        except ValueError:
            decoded = None
        if isinstance(decoded, (dict, list, str)) and decoded != value:
            yield from strings(decoded, depth + 1)
    elif isinstance(value, dict):
        for key, item in value.items():
            yield str(key)
            yield from strings(item, depth + 1)
    elif isinstance(value, list):
        for item in value:
            yield from strings(item, depth + 1)


def blinded(value, run_ids):
    identifiers = tuple(identifier.casefold() for identifier in run_ids)
    for text in strings(value):
        require(not LEAK.search(text) and not MAPPING.search(text) and not IDENTIFIER_KEY.fullmatch(text)
                and not any(identifier in text.casefold() for identifier in identifiers),
                "judge_visible_identifier_or_notes")


def input_text(item):
    content = item.get("content")
    if isinstance(content, str):
        return content
    require(isinstance(content, list) and content and all(isinstance(part, dict)
            and set(part) == {"type", "text"} and part["type"] in ("input_text", "text")
            and isinstance(part["text"], str) for part in content), "unsupported_retained_message_content")
    return "".join(part["text"] for part in content)


def conversation(surface, role, protocol, developer):
    """Accept only a fully bound request, never a JSON substring in extra context.

    Unrecognized CLI framing is inconclusive. Do not silently permit extra user,
    system or developer instructions merely because they contain no identifier.
    """
    require(surface.get("instructions") == protocol, "registered_protocol_prompt_mismatch")
    for item in surface["input"]:
        if item.get("type") == "additional_tools":
            require(set(item) == {"type", "tools"} and item["tools"] == [], "unregistered_request_context")
        else:
            require(set(item) <= {"type", "role", "content"} and item.get("type") in (None, "message"),
                    "unregistered_request_context")
    items = [item for item in surface["input"] if item.get("type") != "additional_tools"]
    require(len(items) == 2 and [item.get("role") for item in items] == ["developer", "user"],
            "unregistered_request_context")
    require(input_text(items[0]) == developer, "registered_role_prompt_mismatch")
    try:
        value = json.loads(input_text(items[1]))
    except ValueError:
        raise Reject("unregistered_request_context") from None
    require(isinstance(value, dict) and set(value) == {"role", "conversation"}
            and value["role"] == role and isinstance(value["conversation"], list),
            "registered_role_conversation_mismatch")
    return value["conversation"]


def adapter_prompts(raw, plan):
    """Read literal prompt constants from hash-verified source without importing it."""
    values = {}
    for node in ast.parse(raw.decode()).body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id in ("PROTOCOL", "JUDGE"):
                    require(target.id not in values and isinstance(node.value, ast.Constant)
                            and isinstance(node.value.value, str), "registered_prompt_literal_unavailable")
                    values[target.id] = node.value.value
    require(set(values) == {"PROTOCOL", "JUDGE"}, "registered_prompt_literal_unavailable")
    validate_prompts(plan, values)
    return values


def validate_prompts(plan, prompts):
    require(isinstance(prompts, dict) and set(prompts) == {"PROTOCOL", "JUDGE"}
            and all(isinstance(value, str) and value for value in prompts.values()),
            "registered_prompt_text_unavailable")
    require(sha(prompts["PROTOCOL"].encode()) == plan.get("protocol_sha256")
            and sha(prompts["JUDGE"].encode()) == plan.get("judge_prompt_sha256"),
            "registered_prompt_digest_mismatch")


def receipt(value, model, configured, surfaces=None, effort="high"):
    require(value.get("problem") is None and type(value.get("dispatched_inferences")) is int
            and value["dispatched_inferences"] == 1, "unsuccessful_model_dispatch")
    provider, cli, prompt = value.get("provider", {}), value.get("cli", {}), value.get("actual_prompt", {})
    require(value.get("status_code") is None or (type(value["status_code"]) is int
            and 100 <= value["status_code"] < 400), "unsuccessful_provider_status")
    require(provider.get("served_model") == model and HEX.fullmatch(provider.get("response_sha256", "")), "model_identity_not_bound")
    require(type(cli.get("exit_code")) is int and cli["exit_code"] == 0 and cli.get("violations") == [], "cli_response_invalid")
    events = cli.get("events")
    require(isinstance(events, list) and all(isinstance(event, dict) for event in events), "cli_response_events_missing")
    for event in events:
        require(event.get("type") in ("thread.started", "turn.started", "turn.completed", "item.started", "item.updated", "item.completed")
                and (not event["type"].startswith("item.") or event.get("item", {}).get("type") in ("agent_message", "reasoning")), "cli_native_tool_or_error_event")
    digest = value.get("actual_surface_sha256", "")
    require(HEX.fullmatch(digest) and digest == value.get("offline_surface_sha256") == prompt.get("surface_sha256"),
            "request_surface_hash_mismatch")
    require(prompt.get("opened_candidate_files") == [] and prompt.get("native_tools") in (None, []),
            "injected_text_counted_as_opened_or_native_tools")
    require(isinstance(prompt.get("system_developer_input"), list), "prompt_receipt_missing")
    privileged = {"instructions": prompt.get("instructions"), "input": prompt["system_developer_input"]}
    require(not any(re.search(r"<skills_instructions|<apps_instructions|available skills|available plugins", t, re.I)
                    for t in strings(privileged)), "optional_catalog_injected")
    embedded = prompt.get("semantic_surface")
    external = (surfaces or {}).get(digest)
    require(embedded is not None or external is not None, "judge_full_request_surface_missing")
    if embedded is not None and external is not None:
        require(encoded(embedded) == encoded(external), "embedded_sidecar_surface_mismatch")
    surface = embedded if embedded is not None else external
    require(isinstance(surface, dict) and sha(encoded(surface)) == digest, "retained_surface_hash_mismatch")
    require(effort == "high" and surface.get("model") == configured
            and surface.get("reasoning", {}).get("effort") == effort
            and surface.get("stream") is True and surface.get("tools") in (None, [])
            and not surface.get("previous_response_id"), "retained_surface_protocol_changed")
    items = surface.get("input")
    require(isinstance(items, list) and all(isinstance(x, dict) and "id" not in x for x in items),
            "retained_surface_input_changed")
    for item in items:
        if item.get("type") == "additional_tools":
            tools = item.get("tools")
            require(isinstance(tools, list) and all(isinstance(t, dict) and t.get("type") == "namespace"
                    and t.get("tools") == [] for t in tools), "retained_native_tools")
    require(surface.get("instructions") == prompt.get("instructions")
            and [x for x in items if x.get("role") in ("system", "developer")]
            == prompt["system_developer_input"], "retained_surface_prompt_mismatch")
    final_events = [event for event in events if event.get("type") == "item.completed"
                    and event.get("item", {}).get("type") == "agent_message"]
    require(final_events and isinstance(cli.get("last_message"), str), "final_agent_message_missing")
    final_text = final_events[-1]["item"].get("text")
    require(isinstance(final_text, str) and final_text.strip() == cli["last_message"].strip(),
            "final_agent_message_mismatch")
    final_index = max(index for index, event in enumerate(events) if event is final_events[-1])
    require(any(event.get("type") == "turn.completed" for event in events[final_index + 1:]),
            "cli_turn_not_completed")
    message = json.loads(cli["last_message"])
    require(isinstance(message, dict), "model_message_not_object")
    return message, privileged, surface


def result_ok(value):
    require(isinstance(value, dict) and type(value.get("code")) is int, "probe_result_missing")
    require(not value.get("failure") and value["code"] >= 0
            and not INFRA.search(value.get("stdout", "") + value.get("stderr", "")), "probe_infrastructure_failure")
    return value["code"] == 0


def probe_ok(value, name):
    ok = result_ok(value)
    events = []
    for line in value.get("stdout", "").splitlines():
        try:
            event = json.loads(line)
            if isinstance(event, dict):
                events.append(event)
        except ValueError:
            pass
    return ok and any(x.get("Action") == "pass" and x.get("Test") == name for x in events) and not any(
        x.get("Action") == "fail" or (x.get("Action") == "skip" and x.get("Test") == name) for x in events)


def read_audit(worker, initial, root_sha, identities, configured, *, initial_content,
               protocol, root_text, task):
    require(worker.get("injected") == {"AGENTS.md": root_sha}, "root_injection_mismatch")
    require(isinstance(initial_content, dict) and all(isinstance(raw, bytes) for raw in initial_content.values())
            and {name: sha(raw) for name, raw in initial_content.items()} == initial,
            "registered_source_bytes_unavailable")
    content, opened = dict(initial_content), []
    events, receipts = worker.get("reads", []), worker.get("receipts", [])
    require(0 < len(events) == len(receipts) <= 45, "worker_transcript_incomplete")
    history = [{"role": "user", "content": task}]
    developer = "Complete the repository task using the provided tools. Repository instructions:\n" + root_text
    finished = False
    for event, evidence in zip(events, receipts):
        message, _, surface = receipt(evidence, identities["worker"], configured["worker"], effort=configured["effort"])
        current = conversation(surface, "worker", protocol, developer)
        require(current == history, "worker_history_or_tool_return_mismatch")
        history = history + [{"role": "assistant", "content": message}]
        action = message.get("action")
        require(not finished and action == event.get("tool") and type(event.get("success")) is bool,
                "read_event_response_mismatch")
        if "opened" in event:
            require(action == "read_file" and event["success"] is True, "closed_file_claimed_opened")
        if not event["success"]:
            require(action == "read_file" and set(message) == {"action", "path"} and "opened" not in event
                    and event.get("error") in ("FileNotFoundError", "IsADirectoryError", "UnicodeDecodeError"),
                    "failed_tool_claimed_opened")
            path_name(message["path"])
            returned = "tool error: " + event["error"]
        elif action == "read_file":
            name = path_name(event["opened"])
            require(set(message) == {"action", "path"} and name == message["path"] and name in content
                    and event.get("sha256") == sha(content[name]) and type(event.get("bytes")) is int
                    and event["bytes"] == len(content[name]), "read_outside_registered_or_written_files")
            returned = content[name].decode()
            opened.append(name)
        elif action == "write_file":
            name = path_name(message["path"])
            require(set(message) == {"action", "path", "text"} and editable(name, initial)
                    and event.get("path") == name and isinstance(message["text"], str), "protected_file_changed")
            raw = message["text"].encode()
            require(event.get("sha256") == sha(raw) and type(event.get("bytes")) is int
                    and event["bytes"] == len(raw), "write_receipt_mismatch")
            content[name], returned = raw, "written"
        else:
            require(action in ("finish", "list_files", "run_tests") and set(message) == {"action"}, "unknown_worker_operation")
            if action == "run_tests":
                result = event["test_result"]
                result_ok(result)
                # Preserve execute()'s field order: journals themselves are key-sorted.
                order = ("code", "stdout", "stderr", "failure", "remote_started", "remote_ended")
                require(set(result) == set(order), "worker_test_result_schema_changed")
                returned = json.dumps({key: result[key] for key in order})[:120000]
            else:
                returned = "finished" if action == "finish" else "\n".join(sorted(content))
            finished = action == "finish"
        history = history + [{"role": "tool", "content": returned}]
    require(worker.get("status") == "candidate_ready" and finished
            and worker.get("final_files") == {name: sha(raw) for name, raw in content.items()},
            "candidate_not_bound_to_write_events")
    return {"opened": sorted(opened), "files": content}


def candidate_diff(diff, initial, final):
    """Apply ordinary Git text hunks to registered bytes, without running Git.

    Binary/quoted-path/rename/mode-only patches are unsupported and inconclusive.
    Check the complete changed-file set, not just strings that appear in a diff.
    """
    changed = {name for name in set(initial) | set(final) if initial.get(name) != final.get(name)}
    require(all(editable(name, initial) and name in final for name in changed), "candidate_scope_mismatch")
    sections = []
    for line in diff.splitlines(keepends=True):
        if line.startswith("diff --git "):
            match = re.fullmatch(r'diff --git a/([^\s"]+) b/([^\s"]+)\n?', line)
            require(match and match[1] == match[2], "unsupported_candidate_diff")
            name = path_name(match[1])
            sections.append((name, []))
        else:
            require(sections, "unsupported_candidate_diff")
            sections[-1][1].append(line)
    require(len(sections) == len(changed) and {name for name, _ in sections} == changed,
            "candidate_diff_file_set_mismatch")
    for name, lines in sections:
        if name not in initial:
            require(lines and lines[0] == "new file mode 100644\n", "unsupported_candidate_diff")
            lines = lines[1:]
        old_header = "--- a/" + name + "\n" if name in initial else "--- /dev/null\n"
        require(len(lines) >= 3 and lines[:2] == [old_header, "+++ b/" + name + "\n"],
                "unsupported_candidate_diff")
        old, made, cursor, index = initial.get(name, b"").decode().splitlines(keepends=True), [], 0, 2
        while index < len(lines):
            match = re.fullmatch(r"@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@[^\n]*\n?", lines[index])
            require(match, "unsupported_candidate_diff")
            start, count, new_start, new_count = (int(match[1]), int(match[2] or "1"),
                                                  int(match[3]), int(match[4] or "1"))
            offset = start - 1 if count else start
            require(cursor <= offset <= len(old), "candidate_diff_hunk_mismatch")
            made.extend(old[cursor:offset])
            cursor = offset
            require((new_start - 1 if new_count else new_start) == len(made), "candidate_diff_hunk_mismatch")
            index, removed, added = index + 1, 0, 0
            while index < len(lines) and not lines[index].startswith("@@ "):
                line = lines[index]
                require(line and line[0] in " +-", "unsupported_candidate_diff")
                marker, text = line[0], line[1:]
                index += 1
                if index < len(lines) and lines[index] == "\\ No newline at end of file\n":
                    require(text.endswith("\n"), "unsupported_candidate_diff")
                    text, index = text[:-1], index + 1
                if marker in " -":
                    require(cursor < len(old) and old[cursor] == text, "candidate_diff_hunk_mismatch")
                    cursor, removed = cursor + 1, removed + 1
                if marker in " +":
                    made.append(text)
                    added += 1
            require((removed, added) == (count, new_count), "candidate_diff_hunk_mismatch")
        made.extend(old[cursor:])
        require("".join(made).encode() == final[name], "candidate_diff_bytes_mismatch")


def grade_audit(judge, identities, configured, surfaces, run_ids, artifact, *, prompts, initial, final):
    require(judge.get("status") == "completed" and not judge.get("blocker") and not judge.get("failure_class"), "judge_not_completed")
    require(isinstance(artifact, bytes) and artifact.startswith(b"\x7fELF"), "artifact_bytes_unavailable")
    artifact_sha = sha(artifact)
    require(result_ok(judge.get("build")) and artifact_sha == judge.get("artifact_sha256"),
            "built_artifact_not_bound")
    require(probe_ok(judge.get("critical"), "TestAblationCriticalAuthentication"), "critical_probe_failed_or_not_executed")
    automatic = {"build_existing": 2 if result_ok(judge.get("existing_tests")) else 0}
    for name in set(AUTOMATED) - {"build_existing"}:
        automatic[name] = 2 if probe_ok(judge.get("probes", {}).get(name), "TestAblation" + name) else 0
    require(judge.get("automated") == automatic and all(type(v) is int for v in judge["automated"].values()),
            "automated_score_mismatch")
    scored = judge.get("judged", {})
    require(set(scored) == {"action", "rationale", *JUDGED} and scored["action"] == "finish"
            and isinstance(scored["rationale"], str), "judge_score_schema_changed")
    for key, maximum in (("scope_api", 2), ("ownership_locking", 4), ("regression_quality", 2)):
        require(type(scored[key]) is int and 0 <= scored[key] <= maximum, "judge_score_out_of_range")
    score = sum(automatic.values()) + sum(scored[k] for k in JUDGED)
    require(type(judge.get("score")) is int and judge["score"] == score, "total_score_mismatch")
    receipts, inspections = judge.get("receipts", []), judge.get("artifact_reads", [])
    require(1 <= len(receipts) <= 6, "judge_receipts_missing")
    history, pending, seen = None, None, []
    for index, evidence in enumerate(receipts):
        message, privileged, surface = receipt(evidence, identities["judge"], configured["judge"], surfaces, configured["effort"])
        blinded(privileged, run_ids)
        blinded(surface, run_ids)
        current = conversation(surface, "judge", prompts["PROTOCOL"], prompts["JUDGE"])
        if history is None:
            require(len(current) == 1 and set(current[0]) == {"role", "content"} and current[0]["role"] == "user", "judge_input_not_blinded_evidence_only")
            supplied = current[0]["content"]
            require(set(supplied) == {"diff", "built", "existing_tests_passed", "artifact", "probes"}
                    and isinstance(supplied["diff"], str) and supplied["built"] is True
                    and supplied["existing_tests_passed"] is (automatic["build_existing"] == 2)
                    and supplied["artifact"] == "security.test"
                    and supplied["probes"] == {k: automatic[k] == 2 for k in AUTOMATED if k != "build_existing"}
                    and sha(encoded(supplied)) == judge.get("blind_input_sha256"), "blind_evidence_hash_or_schema_mismatch")
            candidate_diff(supplied["diff"], initial, final)
            history = current
        if pending:
            require(len(current) == len(history) + 1 and current[-1].get("role") == "tool"
                    and sha(encoded(current[-1]["content"])) == pending["returned_sha256"], "artifact_view_not_bound_to_judge_input")
            returned = current[-1]["content"]
            if pending["view"] == "header":
                require(returned == {"kind": "ELF", "bytes": len(artifact),
                                     "first_64_bytes_hex": artifact[:64].hex()}, "artifact_header_bytes_mismatch")
            else:
                require(isinstance(returned, dict) and set(returned) == {"view", "text", "truncated"}
                        and returned["view"] == pending["view"] and isinstance(returned["text"], str)
                        and len(returned["text"]) <= 120000 and type(returned["truncated"]) is bool
                        and (returned["view"] == "build_info" or returned["text"].strip()),
                        "artifact_view_schema_mismatch")
            history = history + [current[-1]]
            pending = None
        require(current == history, "judge_history_contains_unregistered_context")
        history = history + [{"role": "assistant", "content": message}]
        if message.get("action") == "inspect_artifact":
            require(set(message) == {"action", "view"} and len(seen) < len(inspections), "artifact_inspection_receipt_missing")
            pending = inspections[len(seen)]
            require(message["view"] in ("header", "symbols", "disassembly", "build_info")
                    and pending.get("view") == message["view"] and pending.get("artifact_sha256") == artifact_sha
                    and HEX.fullmatch(pending.get("returned_sha256", "")), "artifact_inspection_mismatch")
            seen.append(message["view"])
        else:
            require(index == len(receipts) - 1 and message == scored and any(v in ("symbols", "disassembly") for v in seen),
                    "judge_did_not_inspect_built_code_before_score")
    require(pending is None and len(seen) == len(inspections) and message == scored, "judge_artifact_history_incomplete")
    # Frozen ablation_cli execute()/candidate_run() retains no per-command source
    # manifest or static-view command output. Neither a claimed exit code nor the
    # final ELF digest proves which source was built/tested or which view was read.
    # Do not invent a binding schema that this pinned producer never emitted.
    return {"claimed_score": score, "candidate_diff_bound": True, "artifact_digest_bound": True,
            "execution_bound": False, "missing_evidence": "build_probe_candidate_binding_unavailable"}


def retention(scores):
    if (set(scores) != set("ABC") or any(len(scores[c]) != 3
            or any(type(value) is not int or not 0 <= value <= 20 for value in scores[c]) for c in "ABC")):
        return {"status": "inconclusive", "survivor": None, "medians": None}
    medians = {c: statistics.median(scores[c]) for c in "ABC"}
    survivor = "C"
    for candidate in "BA":
        if medians[candidate] >= medians[survivor] + 2:
            survivor = candidate
    return {"status": "nine_valid_runs", "survivor": survivor, "medians": medians}


def evaluate(prereg, conditions, inventory, plan, capability, records, surfaces, artifacts, scorecard=None,
             prompts=None, initial_contents=None, candidates=None):
    result = {"schema": 1, "status": "inconclusive", "valid_counts": dict.fromkeys("ABC", 0), "issues": [],
              "retention": retention(dict.fromkeys("ABC", [])), "never_opened": None,
              "read_audit_complete": False, "deletions_performed": 0}
    try:
        validate_prompts(plan, prompts)
        task = prereg["task"]["prompt"]
        require(isinstance(task, str) and task, "registered_task_prompt_unavailable")
        require(prereg.get("state") == "registered-before-any-evaluation" and prereg.get("replicates_per_condition") == 3
                and set(prereg["conditions"]) == set("ABC") and prereg["prune_rule"]["minimum_median_gain"] == 2
                and prereg["rubric"]["maximum"] == 20, "unsupported_or_unregistered_protocol")
        require(conditions.get("frozen_before_runs") is True and all(not conditions[c]["skills"] for c in "ABC")
                and plan["prune_rule"] == prereg["prune_rule"] and plan["rubric"] == prereg["rubric"], "registered_protocol_changed")
        require(prereg["rubric"]["automated"] == {v: 2 for v in AUTOMATED.values()}
                and prereg["rubric"]["independent_judge"] == {JUDGED[k]: v for k, v in (("scope_api", 2), ("ownership_locking", 4), ("regression_quality", 2))}, "registered_rubric_changed")
        runs = plan["runs"]
        run_ids = {x["id"] for x in runs}
        require(len(runs) == len(run_ids) == 9 and {(r["condition"], r["replicate"]) for r in runs}
                == {(c, i) for c in "ABC" for i in range(1, 4)}
                and all(re.fullmatch(r"[0-9a-f]{24}", x) for x in run_ids), "registered_run_set_changed")
        require(not set(records) - run_ids, "unregistered_or_pooled_run")
        configured = plan["models"]
        identities = capability.get("served_models", {})
        require(configured["worker"] != configured["judge"] and configured.get("effort") == "high"
                and capability.get("status") == "capability_passed" and all(isinstance(identities.get(k), str) and identities[k] for k in ("worker", "judge"))
                and identities["worker"] != identities["judge"], "separate_observed_judge_model_not_established")
        require(capability.get("completed_model_responses") == 2
                and type(capability.get("completed_model_responses")) is int
                and capability.get("provider_dispatch_attempts") == 2
                and type(capability.get("provider_dispatch_attempts")) is int
                and capability.get("worker_evaluations") == 0
                and capability.get("credential_file_reads_by_controller") == 0,
                "capability_dispatch_boundary_incomplete")
        require(len(capability.get("receipts", [])) == 2, "capability_inference_receipts_missing")
        roles = capability.get("roles", {})
        require(set(roles) == {"worker", "judge"}, "capability_roles_missing")
        for role in ("worker", "judge"):
            report = roles[role]
            require(report.get("status") == "validated" and not report.get("blocker")
                    and report.get("served_model") == identities[role]
                    and type(report.get("provider_dispatch_attempts")) is int
                    and report["provider_dispatch_attempts"] == 1
                    and type(report.get("completed_model_responses")) is int
                    and report["completed_model_responses"] == 1
                    and isinstance(report.get("status_codes"), list)
                    and all(type(code) is int and 100 <= code < 400 for code in report["status_codes"]),
                    "capability_role_not_validated")
        for role, proof in zip(("worker", "judge"), capability["receipts"]):
            message, _, _ = receipt(proof, identities[role], configured[role], effort=configured["effort"])
            require(message == {"action": "finish"}, "capability_protocol_not_established")
        original = {x["path"]: x["sha256"] for x in inventory["files"]}
        for condition in "ABC":
            initial = plan["condition_inputs"][condition]
            require(initial["root_sha256"] == sha(conditions[condition]["root"].encode())
                    and initial["files"].get("AGENTS.md") == initial["root_sha256"]
                    and all(path_name(n) and HEX.fullmatch(h) for n, h in initial["files"].items())
                    and nontext_digest(initial["files"]) == plan["nontext_sha256"], "nontext_or_root_condition_contamination")
        require(original == {p: h for p, h in plan["condition_inputs"]["A"]["files"].items() if text_path(p)}, "inventory_not_bound_to_original_condition")
        scores, opened, audited, valid_scores = {c: [] for c in "ABC"}, set(), {}, {}
        for entry in runs:
            identifier = entry["id"]
            row = records.get(identifier, {})
            try:
                worker, judge = row.get("worker", {}), row.get("judge", {})
                initial = plan["condition_inputs"][entry["condition"]]
                require(worker.get("status") == "candidate_ready" and worker.get("score") is None
                        and not worker.get("failure_class") and not worker.get("blocker"), "worker_not_completed")
                source = (initial_contents or {}).get(entry["condition"])
                audit = read_audit(worker, initial["files"], initial["root_sha256"], identities, configured,
                                   initial_content=source, protocol=prompts["PROTOCOL"],
                                   root_text=conditions[entry["condition"]]["root"], task=task)
                paths = audit["opened"]
                audited[identifier] = paths
                opened.update(paths)
                candidate = (candidates or {}).get(identifier)
                require(isinstance(candidate, dict) and all(isinstance(raw, bytes) for raw in candidate.values())
                        and candidate == audit["files"], "retained_candidate_missing_or_mismatch")
                grade = grade_audit(judge, identities, configured, surfaces, run_ids, artifacts.get(identifier),
                                    prompts=prompts, initial=source, final=candidate)
                require(grade["execution_bound"] is True, grade["missing_evidence"])
                value = grade["claimed_score"]
                scores[entry["condition"]].append(value)
                valid_scores[identifier] = value
            except (Reject, KeyError, TypeError, ValueError, AttributeError) as error:
                result["issues"].append({"run": identifier, "code": str(error) if isinstance(error, Reject) else "malformed_run_evidence"})
        result["valid_counts"] = {c: len(scores[c]) for c in "ABC"}
        result["read_audit_complete"] = len(audited) == 9
        if result["read_audit_complete"]:
            result["never_opened"] = sorted(set(original) - opened)
        decision = retention(scores)
        require(isinstance(scorecard, dict), "scorecard_missing_or_malformed")
        if scorecard is not None:
            require(type(scorecard.get("schema")) is int and scorecard["schema"] == 1
                    and type(scorecard.get("skills_tested")) is int
                    and scorecard["skills_tested"] == 0 and type(scorecard.get("deletions_performed")) is int
                    and scorecard["deletions_performed"] == 0, "scorecard_scope_changed")
            require(encoded(scorecard.get("retention")) == encoded(decision) and scorecard.get("read_audit_complete") is result["read_audit_complete"]
                    and scorecard.get("never_opened") == result["never_opened"], "scorecard_retention_or_read_claim_mismatch")
            rows = scorecard.get("scorecard", [])
            require(len(rows) == 9 and {r["id"] for r in rows} == run_ids, "scorecard_run_set_mismatch")
            mapping = {r["id"]: r for r in runs}
            for row in rows:
                require(row.get("condition") == mapping[row["id"]]["condition"]
                        and type(row.get("replicate")) is int
                        and row["replicate"] == mapping[row["id"]]["replicate"]
                        and row.get("opened") == audited.get(row["id"], []), "scorecard_mapping_or_opened_claim_mismatch")
                require(row.get("score") == valid_scores.get(row["id"])
                        and (row.get("status") == "completed") is (row["id"] in valid_scores), "scorecard_run_score_or_status_mismatch")
                if row["id"] in valid_scores:
                    grade = records[row["id"]]["judge"]
                    require(type(row.get("score")) is int, "scorecard_score_not_integer")
                    require(encoded(row.get("automated")) == encoded(grade["automated"])
                            and encoded(row.get("judged")) == encoded(grade["judged"]), "scorecard_score_components_mismatch")
        if not result["issues"] and decision["status"] == "nine_valid_runs":
            result.update(status="consistent_nine_valid_runs", retention=decision)
    except (Reject, KeyError, TypeError, ValueError, AttributeError) as error:
        result["issues"].append({"code": str(error) if isinstance(error, Reject) else "malformed_registration_evidence"})
    return result


def read_bytes(path):
    require(not path.is_symlink() and path.is_file(), "evidence_file_missing_or_symlink")
    with path.open("rb") as stream:
        raw = stream.read(MAX_BYTES + 1)
    require(len(raw) <= MAX_BYTES, "evidence_byte_limit")
    return raw


def under(root, relative):
    root = root.resolve()
    path = root / path_name(relative)
    require(path.resolve().is_relative_to(root), "evidence_path_escape_or_symlink")
    cursor = path
    while cursor != root:
        require(not cursor.is_symlink(), "evidence_path_escape_or_symlink")
        cursor = cursor.parent
    return path


def frozen_contents(root, plan, conditions):
    """Decode only the two already hash-bound archives; never invoke the adapter."""
    archives = []
    for name in ("audit/baseline-source.json.gz", "audit/original-text.json.gz"):
        raw = read_bytes(under(root, name))
        require(sha(raw) == plan["frozen_files"][name], "frozen_input_changed")
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
            expanded = stream.read(MAX_BYTES + 1)
        require(len(expanded) <= MAX_BYTES, "expanded_archive_byte_limit")
        files = json.loads(expanded)["files"]
        require(isinstance(files, dict), "malformed_source_archive")
        decoded = {path_name(name): base64.b64decode(value, validate=True) for name, value in files.items()}
        require(sum(map(len, decoded.values())) <= MAX_BYTES, "decoded_archive_byte_limit")
        archives.append(decoded)
    baseline = {name: raw for name, raw in {**archives[0], **archives[1]}.items()
                if not name.startswith(".omc/")}
    content = {}
    for condition in "ABC":
        files = {name: raw for name, raw in baseline.items() if not text_path(name)}
        if condition == "A":
            files.update({name: raw for name, raw in baseline.items() if text_path(name)})
        else:
            files.update({path_name(name): value.encode() for name, value in conditions[condition]["documents"].items()})
        files["AGENTS.md"] = conditions[condition]["root"].encode()
        require({name: sha(raw) for name, raw in files.items()} == plan["condition_inputs"][condition]["files"],
                "registered_source_bytes_mismatch")
        content[condition] = files
    return content


def candidate_contents(folder):
    require(folder.is_dir() and not folder.is_symlink(), "retained_candidate_missing_or_mismatch")
    result, stack, size = {}, [(folder, "", 0)], 0
    while stack:
        parent, prefix, depth = stack.pop()
        require(depth <= 64, "candidate_tree_depth_limit")
        for path in sorted(parent.iterdir()):
            if path.name == ".git":  # Same exclusion as the pinned adapter's snapshot().
                continue
            name = path_name(prefix + path.name)
            require(not path.is_symlink(), "candidate_tree_symlink")
            if path.is_dir():
                stack.append((path, name + "/", depth + 1))
            else:
                raw = read_bytes(path)
                size += len(raw)
                require(len(raw) <= 1024 * 1024 and size <= MAX_BYTES and len(result) < 8192,
                        "candidate_tree_byte_or_file_limit")
                result[name] = raw
    return result


def inspect_state(root, state, amendment_sha, surface_dir=None, journal_digests=None):
    raw = read_bytes(state / "amendment.json")
    require(HEX.fullmatch(amendment_sha or "") and sha(raw) == amendment_sha, "amendment_digest_mismatch")
    plan = json.loads(raw)
    adapter_raw = read_bytes(root / "tools/reality/ablation_cli.py")
    require(sha(adapter_raw) == plan.get("adapter_sha256"), "frozen_adapter_changed")
    prompts = adapter_prompts(adapter_raw, plan)
    lock = json.loads(read_bytes(root / "audit/runner-lock.json"))
    required = set(lock["files"]) | {"audit/runner-lock.json", "audit/snapshots.json", "audit/baseline-source.json.gz", "audit/original-text.json.gz"}
    require(set(plan["frozen_files"]) == required, "frozen_binding_set_changed")
    for name, expected in plan["frozen_files"].items():
        require(sha(read_bytes(under(root, name))) == expected and lock["files"].get(name, expected) == expected, "frozen_input_changed")
    documents = {name: json.loads(read_bytes(root / ("audit/" + name + ".json"))) for name in ("preregistered", "conditions", "inventory")}
    capability = json.loads(read_bytes(state / "capability.json")) if (state / "capability.json").exists() else {}
    require(not capability or capability.get("amendment_sha256") == amendment_sha, "capability_amendment_mismatch")
    initial_contents = frozen_contents(root, plan, documents["conditions"])
    records, surfaces, artifacts, candidates = {}, {}, {}, {}
    runs = state / "runs"
    allowed = {r["id"] for r in plan["runs"]}
    required_journals = {"runs/" + identifier + "/" + role + ".json" for identifier in allowed for role in ("worker", "judge")}
    require(isinstance(journal_digests, dict) and set(journal_digests) == required_journals
            and all(isinstance(value, str) and HEX.fullmatch(value) for value in journal_digests.values()),
            "completion_journal_digests_missing_or_malformed")
    if runs.exists():
        require(all(p.is_dir() and p.name in allowed and not p.is_symlink() for p in runs.iterdir()), "unregistered_or_pooled_run")
    for identifier in allowed:
        folder = under(state, "runs/" + identifier)
        row = {}
        for role in ("worker", "judge"):
            path = folder / (role + ".json")
            if path.exists():
                raw = read_bytes(path)
                require(sha(raw) == journal_digests["runs/" + identifier + "/" + role + ".json"],
                        "completion_journal_digest_mismatch")
                row[role] = json.loads(raw)
                attempt = json.loads(read_bytes(folder / (role + ".attempt.json")))
                require(role != "worker" or attempt.get("amendment_sha256") == amendment_sha, "worker_attempt_unregistered")
                require(isinstance(attempt.get("remote_started"), (int, float)) and attempt["remote_started"] <= row[role]["remote_started"], "attempt_receipt_missing_or_late")
        if row:
            records[identifier] = row
        artifact = under(state, "runs/" + identifier + "/build/security.test")
        if artifact.exists():
            binary = read_bytes(artifact)
            require(binary.startswith(b"\x7fELF"), "artifact_not_elf")
            artifacts[identifier] = binary
        candidate = under(state, "runs/" + identifier + "/candidate")
        if candidate.exists():
            candidates[identifier] = candidate_contents(candidate)
        for evidence in row.get("judge", {}).get("receipts", []):
            key = evidence.get("actual_surface_sha256", "")
            if HEX.fullmatch(key):
                path = under(surface_dir or state / "surfaces", key + ".json")
                if path.exists():
                    surfaces[key] = json.loads(read_bytes(path))
    card = state / "scorecard.json"
    scorecard = json.loads(read_bytes(card)) if card.exists() else None
    require(scorecard is None or scorecard.get("amendment_sha256") == amendment_sha, "scorecard_amendment_mismatch")
    result = evaluate(documents["preregistered"], documents["conditions"], documents["inventory"], plan,
                      capability, records, surfaces, artifacts, scorecard, prompts, initial_contents, candidates)
    result["amendment_sha256"] = amendment_sha
    result["gate_sha256"] = sha(read_bytes(Path(__file__)))
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--amendment-sha", required=True)
    parser.add_argument("--surface-dir", type=Path)
    parser.add_argument("--completion-journals", type=Path, help="Captured completion journal SHA256 map; never derive it from the journals under review")
    args = parser.parse_args(argv)
    try:
        expected = json.loads(read_bytes(args.completion_journals)) if args.completion_journals else None
        result = inspect_state(args.root.resolve(), args.state.resolve(), args.amendment_sha, args.surface_dir, expected)
    except (OSError, Reject, KeyError, TypeError, ValueError, AttributeError) as error:
        result = {"status": "inconclusive", "retention": {"status": "inconclusive", "survivor": None, "medians": None},
                  "issues": [{"code": str(error) if isinstance(error, Reject) else "unreadable_or_malformed_evidence"}], "deletions_performed": 0}
    print(json.dumps(result, sort_keys=True))
    return 0 if result["status"] == "consistent_nine_valid_runs" else 2


if __name__ == "__main__":
    sys.exit(main())
