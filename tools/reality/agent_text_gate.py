#!/usr/bin/env python3
"""Read-only consistency gate for the frozen A/B/C x 3 CLI ablation evidence.

Full judge request surfaces, when retained separately, are named <sha256>.json
under --surface-dir (default: STATE/surfaces). A hash alone cannot prove blinding.
No model, shell, test, deletion or instruction-generation operations exist here.
"""

import argparse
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
                  r"|\b(?:branch|commit|(?:worker[ _-]?)?notes?)\s*[:=]"
                  r"|\b(?:branch|commit)\s+(?:[0-9a-f]{7,40}|[\w.-]+/[\w./-]+)\b"
                  r"|\bbranch\s+(?:main|master|develop|trunk)\b"
                  r"|\bconditions?\s*[:=]?\s*[ABC]\b|\breplicate\b|\bpreregister\w*\b|\bablation\b"
                  r"|AGENTS\.md|DOMAIN\.md|\.audit-|/root/|/work/|[A-Z]:[\\/]", re.I | re.M)
MAPPING = re.compile(r'["\'](?:condition|replicate|run_id|opaque_id|runs|amendment_sha256|scorecard|branch|branch_name|commit|notes|worker_notes)["\']\s*:'
                     r"|\bA\s*[:=][^\n]{0,200}\bB\s*[:=][^\n]{0,200}\bC\s*[:=]", re.I)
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
    elif isinstance(value, dict):
        for key, item in value.items():
            yield str(key)
            yield from strings(item, depth + 1)
    elif isinstance(value, list):
        for item in value:
            yield from strings(item, depth + 1)


def blinded(value, run_ids):
    for text in strings(value):
        require(not LEAK.search(text) and not MAPPING.search(text)
                and not any(identifier in text for identifier in run_ids), "judge_visible_identifier_or_notes")


def conversation(surface):
    matches = []
    decoder = json.JSONDecoder()
    for text in strings(surface.get("input", [])):
        for match in re.finditer(r'\{\s*"role"\s*:\s*"judge"\s*,\s*"conversation"\s*:', text):
            try:
                value, _ = decoder.raw_decode(text[match.start():])
            except ValueError:
                continue
            if isinstance(value, dict) and set(value) == {"role", "conversation"}:
                matches.append(value["conversation"])
    require(len(matches) == 1 and isinstance(matches[0], list), "judge_conversation_not_uniquely_visible")
    return matches[0]


def receipt(value, model, configured, surfaces=None):
    require(value.get("problem") is None and type(value.get("dispatched_inferences")) is int
            and value["dispatched_inferences"] == 1, "unsuccessful_model_dispatch")
    provider, cli, prompt = value.get("provider", {}), value.get("cli", {}), value.get("actual_prompt", {})
    require(provider.get("served_model") == model and HEX.fullmatch(provider.get("response_sha256", "")), "model_identity_not_bound")
    require(type(cli.get("exit_code")) is int and cli["exit_code"] == 0 and cli.get("violations") == [], "cli_response_invalid")
    for event in cli.get("events", []):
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
    surface = None
    if surfaces is not None:
        require(digest in surfaces, "judge_full_request_surface_missing")
        surface = surfaces[digest]
        require(sha(encoded(surface)) == digest, "retained_surface_hash_mismatch")
        require(surface.get("model") == configured and surface.get("reasoning", {}).get("effort") == "medium"
                and surface.get("stream") is True and surface.get("tools") in (None, [])
                and not surface.get("previous_response_id"), "retained_surface_protocol_changed")
        require(surface.get("instructions") == prompt.get("instructions")
                and [x for x in surface.get("input", []) if x.get("role") in ("system", "developer")]
                == prompt["system_developer_input"], "retained_surface_prompt_mismatch")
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


def read_audit(worker, initial, root_sha, identities, configured):
    require(worker.get("injected") == {"AGENTS.md": root_sha}, "root_injection_mismatch")
    ledger, opened = dict(initial), []
    events, receipts = worker.get("reads", []), worker.get("receipts", [])
    require(0 < len(events) == len(receipts) <= 45, "worker_transcript_incomplete")
    finished = False
    for event, evidence in zip(events, receipts):
        message, _, _ = receipt(evidence, identities["worker"], configured["worker"])
        action = message.get("action")
        require(not finished and action == event.get("tool") and type(event.get("success")) is bool,
                "read_event_response_mismatch")
        if "opened" in event:
            require(action == "read_file" and event["success"] is True, "closed_file_claimed_opened")
        if not event["success"]:
            require(action == "read_file" and "opened" not in event, "failed_tool_claimed_opened")
            continue
        if action == "read_file":
            name = path_name(event["opened"])
            require(set(message) == {"action", "path"} and name == message["path"] and name in ledger
                    and event.get("sha256") == ledger[name] and type(event.get("bytes")) is int
                    and event["bytes"] >= 0, "read_outside_registered_or_written_files")
            opened.append(name)
        elif action == "write_file":
            name = path_name(message["path"])
            require(set(message) == {"action", "path", "text"} and editable(name, initial)
                    and event.get("path") == name and isinstance(message["text"], str), "protected_file_changed")
            raw = message["text"].encode()
            require(event.get("sha256") == sha(raw) and type(event.get("bytes")) is int
                    and event["bytes"] == len(raw), "write_receipt_mismatch")
            ledger[name] = sha(raw)
        else:
            require(action in ("finish", "list_files", "run_tests") and set(message) == {"action"}, "unknown_worker_operation")
            if action == "run_tests":
                result_ok(event["test_result"])
            finished = action == "finish"
    if worker.get("status") == "candidate_ready":
        require(finished and worker.get("final_files") == ledger, "candidate_not_bound_to_write_events")
    return sorted(opened)


def grade_audit(judge, identities, configured, surfaces, run_ids, artifact):
    require(judge.get("status") == "completed" and not judge.get("blocker") and not judge.get("failure_class"), "judge_not_completed")
    require(result_ok(judge.get("build")) and artifact == judge.get("artifact_sha256") and HEX.fullmatch(artifact or ""),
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
        message, privileged, surface = receipt(evidence, identities["judge"], configured["judge"], surfaces)
        blinded(privileged, run_ids)
        blinded(surface, run_ids)
        current = conversation(surface)
        if history is None:
            require(len(current) == 1 and set(current[0]) == {"role", "content"} and current[0]["role"] == "user", "judge_input_not_blinded_evidence_only")
            supplied = current[0]["content"]
            require(set(supplied) == {"diff", "built", "existing_tests_passed", "artifact", "probes"}
                    and isinstance(supplied["diff"], str) and supplied["built"] is True
                    and supplied["existing_tests_passed"] is (automatic["build_existing"] == 2)
                    and supplied["artifact"] == "security.test"
                    and supplied["probes"] == {k: automatic[k] == 2 for k in AUTOMATED if k != "build_existing"}
                    and sha(encoded(supplied)) == judge.get("blind_input_sha256"), "blind_evidence_hash_or_schema_mismatch")
            history = current
        if pending:
            require(len(current) == len(history) + 1 and current[-1].get("role") == "tool"
                    and sha(encoded(current[-1]["content"])) == pending["returned_sha256"], "artifact_view_not_bound_to_judge_input")
            history = history + [current[-1]]
            pending = None
        require(current == history, "judge_history_contains_unregistered_context")
        history = history + [{"role": "assistant", "content": message}]
        if message.get("action") == "inspect_artifact":
            require(set(message) == {"action", "view"} and len(seen) < len(inspections), "artifact_inspection_receipt_missing")
            pending = inspections[len(seen)]
            require(message["view"] in ("header", "symbols", "disassembly", "build_info")
                    and pending.get("view") == message["view"] and pending.get("artifact_sha256") == artifact
                    and HEX.fullmatch(pending.get("returned_sha256", "")), "artifact_inspection_mismatch")
            seen.append(message["view"])
        else:
            require(index == len(receipts) - 1 and message == scored and any(v in ("symbols", "disassembly") for v in seen),
                    "judge_did_not_inspect_built_code_before_score")
    require(pending is None and len(seen) == len(inspections) and message == scored, "judge_artifact_history_incomplete")
    return score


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


def evaluate(prereg, conditions, inventory, plan, capability, records, surfaces, artifacts, scorecard=None):
    result = {"schema": 1, "status": "inconclusive", "valid_counts": dict.fromkeys("ABC", 0), "issues": [],
              "retention": retention(dict.fromkeys("ABC", [])), "never_opened": None,
              "read_audit_complete": False, "deletions_performed": 0}
    try:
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
        require(configured["worker"] != configured["judge"] and configured.get("effort") == "medium"
                and capability.get("status") == "capability_passed" and all(isinstance(identities.get(k), str) and identities[k] for k in ("worker", "judge"))
                and identities["worker"] != identities["judge"], "separate_observed_judge_model_not_established")
        require(len(capability.get("receipts", [])) == 2, "capability_inference_receipts_missing")
        for role, proof in zip(("worker", "judge"), capability["receipts"]):
            message, _, _ = receipt(proof, identities[role], configured[role])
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
                paths = read_audit(worker, initial["files"], initial["root_sha256"], identities, configured)
                audited[identifier] = paths
                opened.update(paths)
                require(worker.get("status") == "candidate_ready" and worker.get("score") is None
                        and not worker.get("failure_class") and not worker.get("blocker"), "worker_not_completed")
                value = grade_audit(judge, identities, configured, surfaces, run_ids, artifacts.get(identifier))
                scores[entry["condition"]].append(value)
                valid_scores[identifier] = value
            except (Reject, KeyError, TypeError, ValueError, AttributeError) as error:
                result["issues"].append({"run": identifier, "code": str(error) if isinstance(error, Reject) else "malformed_run_evidence"})
        result["valid_counts"] = {c: len(scores[c]) for c in "ABC"}
        result["read_audit_complete"] = len(audited) == 9
        if result["read_audit_complete"]:
            result["never_opened"] = sorted(set(original) - opened)
        decision = retention(scores)
        if scorecard is not None:
            require(scorecard.get("retention") == decision and scorecard.get("read_audit_complete") is result["read_audit_complete"]
                    and scorecard.get("never_opened") == result["never_opened"], "scorecard_retention_or_read_claim_mismatch")
            rows = scorecard.get("scorecard", [])
            require(len(rows) == 9 and {r["id"] for r in rows} == run_ids, "scorecard_run_set_mismatch")
            mapping = {r["id"]: r for r in runs}
            for row in rows:
                require(row.get("condition") == mapping[row["id"]]["condition"]
                        and row.get("replicate") == mapping[row["id"]]["replicate"]
                        and row.get("opened") == audited.get(row["id"], []), "scorecard_mapping_or_opened_claim_mismatch")
                require(row.get("score") == valid_scores.get(row["id"])
                        and (row.get("status") == "completed") is (row["id"] in valid_scores), "scorecard_run_score_or_status_mismatch")
                if row["id"] in valid_scores:
                    grade = records[row["id"]]["judge"]
                    require(row.get("automated") == grade["automated"] and row.get("judged") == grade["judged"], "scorecard_score_components_mismatch")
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


def inspect_state(root, state, amendment_sha, surface_dir=None):
    raw = read_bytes(state / "amendment.json")
    require(HEX.fullmatch(amendment_sha or "") and sha(raw) == amendment_sha, "amendment_digest_mismatch")
    plan = json.loads(raw)
    require(sha(read_bytes(root / "tools/reality/ablation_cli.py")) == plan.get("adapter_sha256"), "frozen_adapter_changed")
    lock = json.loads(read_bytes(root / "audit/runner-lock.json"))
    required = set(lock["files"]) | {"audit/runner-lock.json", "audit/snapshots.json", "audit/baseline-source.json.gz", "audit/original-text.json.gz"}
    require(set(plan["frozen_files"]) == required, "frozen_binding_set_changed")
    for name, expected in plan["frozen_files"].items():
        require(sha(read_bytes(under(root, name))) == expected and lock["files"].get(name, expected) == expected, "frozen_input_changed")
    documents = {name: json.loads(read_bytes(root / ("audit/" + name + ".json"))) for name in ("preregistered", "conditions", "inventory")}
    capability = json.loads(read_bytes(state / "capability.json")) if (state / "capability.json").exists() else {}
    require(not capability or capability.get("amendment_sha256") == amendment_sha, "capability_amendment_mismatch")
    records, surfaces, artifacts = {}, {}, {}
    runs = state / "runs"
    allowed = {r["id"] for r in plan["runs"]}
    if runs.exists():
        require(all(p.is_dir() and p.name in allowed and not p.is_symlink() for p in runs.iterdir()), "unregistered_or_pooled_run")
    for identifier in allowed:
        folder = under(state, "runs/" + identifier)
        row = {}
        for role in ("worker", "judge"):
            path = folder / (role + ".json")
            if path.exists():
                row[role] = json.loads(read_bytes(path))
                attempt = json.loads(read_bytes(folder / (role + ".attempt.json")))
                require(role != "worker" or attempt.get("amendment_sha256") == amendment_sha, "worker_attempt_unregistered")
                require(isinstance(attempt.get("remote_started"), (int, float)) and attempt["remote_started"] <= row[role]["remote_started"], "attempt_receipt_missing_or_late")
        if row:
            records[identifier] = row
        artifact = under(state, "runs/" + identifier + "/build/security.test")
        if artifact.exists():
            binary = read_bytes(artifact)
            require(binary.startswith(b"\x7fELF"), "artifact_not_elf")
            artifacts[identifier] = sha(binary)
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
                      capability, records, surfaces, artifacts, scorecard)
    result["amendment_sha256"] = amendment_sha
    result["gate_sha256"] = sha(read_bytes(Path(__file__)))
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--amendment-sha", required=True)
    parser.add_argument("--surface-dir", type=Path)
    args = parser.parse_args(argv)
    try:
        result = inspect_state(args.root.resolve(), args.state.resolve(), args.amendment_sha, args.surface_dir)
    except (OSError, Reject, KeyError, TypeError, ValueError, AttributeError) as error:
        result = {"status": "inconclusive", "retention": {"status": "inconclusive", "survivor": None, "medians": None},
                  "issues": [{"code": str(error) if isinstance(error, Reject) else "unreadable_or_malformed_evidence"}], "deletions_performed": 0}
    print(json.dumps(result, sort_keys=True))
    return 0 if result["status"] == "consistent_nine_valid_runs" else 2


if __name__ == "__main__":
    sys.exit(main())
