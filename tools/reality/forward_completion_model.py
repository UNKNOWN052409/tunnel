#!/usr/bin/env python3
"""Finite protocol model, not a Go-equivalence or physical-network proof.

Two peers each have outgoing/incoming copies. EOF delivery precedes independent
copy settlement. COMPLETE+FIN is one unbuffered rendezvous; receive starts after
incoming-copy EOF even with outgoing upload idle. A chosen peer may instead fail
its incoming copy after emitting its own EOF. Cancellation atomically settles
pending copies as errors. No payloads, clocks, buffers, framing or Go scheduler
semantics are modeled. Before EOF a zero-payload outgoing source is idle/open.
No stuttering: explore every reachable finite interleaving.
"""
import argparse
import hashlib
import json
from collections import deque
from dataclasses import asdict, dataclass, replace
from pathlib import Path

PENDING, OK, ERROR = 0, 1, 2
VARIANTS = ("fixed", "skip-peer-outcome", "serialized-send-before-receive")
FROZEN_REVIEWED_SOURCE_SHA256 = {
    "pkg/runtime/forward/bridge.go": "cbaa775227bbedb0f1bf1459f6cc0a5b40bb76850d8d5dd0ab691883d4644dbd",
    "pkg/runtime/forward/stream.go": "6c66b68095336b82ffed6e08dcd8852c6cc6e3a9b31dcc3ea3e4d807934d646b",
    "pkg/runtime/forward/completion_integrity_test.go": "cda3f8f92a0bb76e564d348acb3efb2d86e0903324275841938a1f00dc4af1b9",
}


@dataclass(frozen=True)
class State:
    eof: tuple = (False, False)  # directional EOF delivered, not terminal success
    copies: tuple = (PENDING,) * 4  # peer0 out/in, peer1 out/in
    listening: tuple = (False, False)
    sent: tuple = (False, False)
    seen: tuple = (PENDING, PENDING)  # peer terminal: absent/COMPLETE/ERROR
    result: tuple = (PENDING, PENDING)


def put(values, index, value):
    return values[:index] + (value,) + values[index + 1:]


def successors(s, variant="fixed", fault=None):
    if variant not in VARIANTS or fault not in (None, 0, 1):
        raise ValueError("unknown variant/fault")
    for p in (0, 1):
        q, out, inc = 1 - p, 2 * p, 2 * p + 1
        if s.result[p] != PENDING:
            continue
        local = s.copies[out:inc + 1]
        if not s.eof[p] and s.copies[out] == PENDING:
            yield f"p{p}:directional_eof", replace(s, eof=put(s.eof, p, True))
        if s.eof[p] and s.copies[out] == PENDING:
            yield f"p{p}:outgoing_ok", replace(s, copies=put(s.copies, out, OK))
        if s.copies[inc] == PENDING:
            if fault == p and s.eof[p]:
                yield f"p{p}:late_copy_error", replace(s, copies=put(s.copies, inc, ERROR))
            elif fault != p and s.eof[q]:
                yield f"p{p}:incoming_ok", replace(s, copies=put(s.copies, inc, OK))
        serial = variant == "serialized-send-before-receive"
        if s.copies[inc] == OK and not s.listening[p] and s.seen[p] == PENDING:
            if not serial or s.sent[p]:
                yield f"p{p}:await_terminal", replace(s, listening=put(s.listening, p, True))
        terminal = ERROR if ERROR in local else OK if local == (OK, OK) else PENDING
        # No mailbox: a send settles only together with an already active receiver.
        if terminal and not s.sent[p] and s.listening[q] and s.result[q] == PENDING:
            yield f"p{p}:send_{'error' if terminal == ERROR else 'complete'}_to_p{q}", replace(
                s, sent=put(s.sent, p, True), listening=put(s.listening, q, False),
                seen=put(s.seen, q, terminal))
        failed = s.seen[p] == ERROR or (ERROR in local and s.sent[p])
        if failed:
            copies = tuple(ERROR if i in (out, inc) and v == PENDING else v
                           for i, v in enumerate(s.copies))
            yield f"p{p}:return_error", replace(s, copies=copies,
                listening=put(s.listening, p, False), result=put(s.result, p, ERROR))
        if local == (OK, OK) and not failed:
            # Mutant returns on local copies alone, omitting the peer-outcome wait.
            if variant == "skip-peer-outcome" or (s.sent[p] and s.seen[p] == OK):
                yield f"p{p}:return_success", replace(s, result=put(s.result, p, OK))


def violations(s):
    failures = []
    for p in (0, 1):
        if s.result[p] != OK:
            continue
        q = 1 - p
        if s.copies[2 * p:2 * p + 2] != (OK, OK):
            failures.append("success_without_local_copy_ok")
        if s.seen[p] != OK or not s.sent[q]:
            failures.append("success_without_peer_terminal_complete")
        if ERROR in s.copies[2 * q:2 * q + 2]:
            failures.append("success_despite_peer_copy_error")
    return sorted(set(failures))


def replay(actions, variant="fixed", fault=None):
    state = State()
    for action in actions:
        choices = dict(successors(state, variant, fault))
        if action not in choices:
            raise ValueError(f"disabled action: {action}")
        state = choices[action]
    return state


def explore(variant="fixed", fault=None):
    initial = State()
    parents, pending = {initial: None}, deque([initial])
    edges = unsafe = deadlocks = terminals = successes = errors = 0
    witnesses = {}

    def witness(kind, state):
        if kind in witnesses:
            return
        actions, cursor = [], state
        while parents[cursor] is not None:
            cursor, action = parents[cursor]
            actions.append(action)
        witnesses[kind] = {"steps": list(reversed(actions)), "state": asdict(state)}

    while pending:
        state = pending.popleft()
        moves = list(successors(state, variant, fault))
        edges += len(moves)
        problems = violations(state)
        unsafe += bool(problems)
        for problem in problems:
            witness(problem, state)
        if all(state.result):
            terminals += 1
            successes += state.result == (OK, OK)
            errors += state.result == (ERROR, ERROR)
        elif not moves:
            deadlocks += 1
            witness("nonterminal_deadlock", state)
        for p in (0, 1):
            if state.seen[p] == ERROR and state.copies[2 * p] == PENDING and not state.eof[p]:
                witness("late_error_received_while_upload_idle", state)
        for action, target in moves:
            if target not in parents:
                parents[target] = state, action
                pending.append(target)
    return {"variant": variant, "fault_peer": fault, "states": len(parents), "edges": edges,
            "unsafe_states": unsafe, "deadlocks": deadlocks, "terminal_states": terminals,
            "both_success": successes, "both_error": errors, "witnesses": witnesses}


def current_source_check(root, frozen=FROZEN_REVIEWED_SOURCE_SHA256):
    if root is None:
        return {"status": "not_checked", "actual_source_sha256": {}}
    actual, unavailable = {}, []
    for path in frozen:
        try:
            actual[path] = hashlib.sha256((Path(root) / path).read_bytes()).hexdigest()
        except OSError:
            unavailable.append(path)
    status = "unavailable" if unavailable else "match" if actual == frozen else "mismatch"
    return {"status": status, "actual_source_sha256": actual, "unavailable": unavailable}


def receipt(source_root=None):
    cases = [explore(variant, fault) for variant in VARIANTS for fault in (None, 0, 1)]
    fixed = cases[:3]
    accepted = all(not c["unsafe_states"] and not c["deadlocks"] and c["terminal_states"]
                   for c in fixed)
    accepted = bool(accepted and fixed[0]["both_success"] and all(
        c["both_error"] and "late_error_received_while_upload_idle" in c["witnesses"]
        for c in fixed[1:]) and cases[3]["unsafe_states"] and cases[6]["deadlocks"]
        and all("success_despite_peer_copy_error" in c["witnesses"] for c in cases[4:6]))
    here = Path(__file__).resolve()
    pins = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
            for p in (here, here.with_name("test_forward_completion_model.py"))}
    check = current_source_check(source_root)
    return {"schema": "forward-completion-finite-model/v1",
            "accepted": accepted and check["status"] in ("not_checked", "match"),
            "model_accepted": accepted, "current_source_check": check,
            "scope": __doc__, "go_equivalence_proven": False,
            "frozen_reviewed_source_sha256": FROZEN_REVIEWED_SOURCE_SHA256,
            "model_sha256": pins, "cases": cases}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", type=Path, help="Hash current Go files; mismatch/missing exits 2 (inconclusive).")
    report = receipt(parser.parse_args().source_root)
    print(json.dumps(report, indent=2, sort_keys=True))
    if report["current_source_check"]["status"] in ("mismatch", "unavailable"):
        raise SystemExit(2)  # Source identity inconclusive, irrespective of model result.
    raise SystemExit(0 if report["accepted"] else 1)
