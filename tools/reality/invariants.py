"""Finite mux models, not a proof of Go: python3 tools/reality/invariants.py.

No subprocesses, network probes, or Go execution. stdout is one raw JSON receipt.
One model byte is one DATA/CRD frame; capacity is measured in those frames.
The receipt supplies source hashes, actual graph counts and replayable witnesses.
"""

from __future__ import annotations

import argparse
from collections import Counter, deque
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import sys
import time
import traceback
from typing import Any, Iterable, Optional

ROOT = Path(__file__).resolve().parents[2]
CHANNEL = "pkg/runtime/tunnel/channel.go"
GO_PROPERTIES = "pkg/runtime/tunnel/stream_properties_test.go"
REVIEWED_SHA256 = {
    CHANNEL: "ea9e5321393a7d8733c985c5bbc77036d13dd5937df645415487a1e07235945b",
    GO_PROPERTIES: "fd368bfbb8fc12cb997e6adfbe1d852c950b2b35b742aa48e42cff0fd3d95ff0",
}
INITIAL_HISTORY_COMMIT = "998b7aa462d23c1fe056ac0927ae528cde3c4e05"
GO_TESTS = (
    "TestReceiveCreditIsReturnedOnlyAfterConsumption",
    "TestRecycledChannelRejectsPreviousGenerationFrames",
    "TestHalfCloseAndChannelReusePreserveStreamIsolation",
    "TestChannelCloseDoesNotWaitForWritablePeer",
    "TestWriteAndFlushDeadlineChangesInterruptBlockedOperations",
    "TestSimultaneousChannelOpenUsesSeparateIdentifiers",
    "TestMalformedFrameCannotAllocateAdvertisedPayload",
    "TestFrameWriterPreservesBytesAcrossPartialWrites",
)
SCOPE = {
    "claim": "bounded_MODEL_proof_only; no Go-program equivalence proof",
    "decomposition": "Credit, generation isolation and queue/wakeup graphs are separate; their composition is not proved.",
    "credit": {
        "active": "A negotiated, open direction before FIN/RST/shutdown, with protocol-conforming peers.",
        "equation": "sender_credit + queued_DATA + receiver_buffer + pending_credits = advertised_window",
        "queued_DATA": "reserved + data_queue + wire_data; includes a writer blocked before enqueue and a frame in flight",
        "pending_credits": "credit_reserved + credit_queue + wire_credit; includes consumed bytes blocked before CRD enqueue",
        "receiver_equation": "receiver_credit + receiver_buffer = advertised_window",
        "abstraction": "Unit-byte frames; one outstanding writer reservation and reader credit reservation. Tokens are indistinguishable.",
        "not_proved": "Arbitrary chunk sizes, byte contents/order, Go atomic interleavings, locks, FIN draining and abort accounting.",
        "peer_assumption": "Authenticated peers can still forge in-range CRD. Conservation assumes honest credit production; range checks alone do not prove it.",
    },
    "generations": "One recycled ID, generations 1 then 2, at most one delayed frame of each CRD/DATA/FIN/RST kind; old-frame production is abstracted, not composed with the credit graph. Adversarial delayed delivery overapproximates wire ordering.",
    "wakeup": "Close/cancel makes every represented waiter completion enabled. At most two scheduled completion steps suffice (one reader and one mutex-serialized writer/flush), assuming the scheduler runs them; no wall-clock or universal fairness proof.",
    "queue": "Finite data/control frame queues, one in-flight frame per credit-model direction. Capacity guards and saturated-reset shutdown are modeled; not Go heap/RSS or goroutine bounds.",
    "excluded": [
        "64-bit generation exhaustion, SYN/ACK negotiation, concurrent ID allocation and generation-array indexing",
        "Go memory model/data races, mutex ordering, OS/TLS/network behavior and session lifecycle composition",
        "Exact frame-size arithmetic, allocation behavior, hardware faults and real deadline duration",
        "Unbounded windows/capacities, arbitrary executions beyond these finite graphs, or scaling proof to Go queue capacity 256",
    ],
    "path_counting": "Cycles permit infinitely many walks. Counts are reachable states, examined edges and one shortest discovery path per state, not all execution walks.",
}


def canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class Step:
    action: str
    state: Any


@dataclass(frozen=True)
class CreditState:
    sender_credit: int
    receiver_credit: int
    reserved: int = 0
    data_queue: int = 0
    wire_data: int = 0
    receiver_buffer: int = 0
    credit_reserved: int = 0
    credit_queue: int = 0
    wire_credit: int = 0


class CreditModel:
    name = "credit_partition"

    def __init__(self, window: int, capacity: int = 2, mutation: str = "none"):
        if not 1 <= window <= 8 or not 1 <= capacity <= 4:
            raise ValueError("credit bounds: window 1..8, queue capacity 1..4")
        if mutation not in ("none", "credit_on_arrival"):
            raise ValueError("unknown credit mutation")
        self.window, self.capacity, self.mutation = window, capacity, mutation
        self.initial = CreditState(window, window)
        self.parameters = {"window": window, "queue_capacity": capacity, "mutation": mutation}

    def transitions(self, s: CreditState) -> Iterable[Step]:
        if s.sender_credit and not s.reserved:
            yield Step("reserve_DATA", replace(s, sender_credit=s.sender_credit - 1, reserved=1))
        if s.reserved and s.data_queue < self.capacity:
            yield Step("enqueue_DATA", replace(s, reserved=0, data_queue=s.data_queue + 1))
        if s.data_queue and not s.wire_data:
            yield Step("transmit_DATA", replace(s, data_queue=s.data_queue - 1, wire_data=1))
        if s.wire_data:
            early = int(self.mutation == "credit_on_arrival")
            yield Step("deliver_DATA", replace(s, wire_data=0,
                receiver_credit=s.receiver_credit - 1, receiver_buffer=s.receiver_buffer + 1,
                credit_reserved=s.credit_reserved + early))
        if s.receiver_buffer and not s.credit_reserved:
            yield Step("consume", replace(s, receiver_buffer=s.receiver_buffer - 1,
                receiver_credit=s.receiver_credit + 1, credit_reserved=1))
        if s.credit_reserved and s.credit_queue < self.capacity:
            yield Step("enqueue_CRD", replace(s, credit_reserved=0, credit_queue=s.credit_queue + 1))
        if s.credit_queue and not s.wire_credit:
            yield Step("transmit_CRD", replace(s, credit_queue=s.credit_queue - 1, wire_credit=1))
        if s.wire_credit:
            yield Step("deliver_CRD", replace(s, wire_credit=0, sender_credit=s.sender_credit + 1))

    def check(self, before: Optional[CreditState], step: Step) -> list[str]:
        s, w, failures = step.state, self.window, []
        total = (s.sender_credit + s.reserved + s.data_queue + s.wire_data +
                 s.receiver_buffer + s.credit_reserved + s.credit_queue + s.wire_credit)
        if total != w:
            failures.append("credit_conservation")
        if not 0 <= s.sender_credit <= w or not 0 <= s.receiver_credit <= w:
            failures.append("active_credit_bounds")
        if s.receiver_credit + s.receiver_buffer != w:
            failures.append("receiver_credit_partition")
        if not 0 <= s.receiver_buffer <= w:
            failures.append("bounded_receiver_buffer")
        if not (0 <= s.data_queue <= self.capacity and 0 <= s.credit_queue <= self.capacity):
            failures.append("bounded_frame_queues")
        if any(getattr(s, field) not in (0, 1) for field in
               ("reserved", "wire_data", "credit_reserved", "wire_credit")):
            failures.append("bounded_io_reservations")
        if before is not None:
            old_pending = before.credit_reserved + before.credit_queue + before.wire_credit
            new_pending = s.credit_reserved + s.credit_queue + s.wire_credit
            if new_pending > old_pending and step.action != "consume":
                failures.append("credits_without_consumption")
            if step.action == "consume" and new_pending - old_pending != before.receiver_buffer - s.receiver_buffer:
                failures.append("consumption_credit_mismatch")
        return failures

    @staticmethod
    def observations(s: CreditState) -> dict[str, int]:
        values = asdict(s)
        values["queued_DATA"] = s.reserved + s.data_queue + s.wire_data
        values["pending_credits"] = s.credit_reserved + s.credit_queue + s.wire_credit
        return values


KINDS = ("CRD", "DATA", "FIN", "RST")


@dataclass(frozen=True)
class GenerationState:
    phase: int = 0  # 0 old active, 1 absent, 2 recycled active, 3 recycled closed
    generation: int = 1
    delayed: int = 0
    sender_credit: int = 0
    receiver_buffer: int = 0
    remote_fin: bool = False
    connection_open: bool = True


def current_projection(s: GenerationState) -> tuple:
    return (s.phase, s.generation, s.sender_credit, s.receiver_buffer,
            s.remote_fin, s.connection_open)


class GenerationModel:
    name = "recycled_generation_isolation"

    def __init__(self, window: int, mutation: str = "none"):
        if not 1 <= window <= 8 or mutation not in ("none",) + tuple("untagged_" + k for k in KINDS):
            raise ValueError("generation bounds/mutation invalid")
        self.window, self.mutation = window, mutation
        self.initial = GenerationState(sender_credit=window)
        self.parameters = {"window": window, "incarnations": 2, "id_count": 1, "mutation": mutation}

    def dispatch_frame(self, s: GenerationState, kind: str, generation: int) -> GenerationState:
        if kind not in KINDS:
            raise ValueError("unknown modeled frame kind")
        if s.phase != 2 or not s.connection_open:
            return s
        if generation != s.generation and self.mutation != "untagged_" + kind:
            return s
        if kind == "CRD":
            if s.sender_credit + 1 > self.window:
                return replace(s, phase=3, connection_open=False)
            return replace(s, sender_credit=s.sender_credit + 1)
        if kind == "DATA":
            if s.remote_fin or s.receiver_buffer == self.window:
                return replace(s, phase=3, connection_open=False)
            return replace(s, receiver_buffer=s.receiver_buffer + 1)
        if kind == "FIN":
            return replace(s, remote_fin=True)
        return replace(s, phase=3)

    def transitions(self, s: GenerationState) -> Iterable[Step]:
        if not s.connection_open:
            return
        if s.phase == 0:
            for index, kind in enumerate(KINDS):
                bit = 1 << index
                if not s.delayed & bit:
                    yield Step("hold_old_" + kind, replace(s, delayed=s.delayed | bit))
            yield Step("retire_old_generation", replace(s, phase=1, sender_credit=0))
        if s.phase == 1:
            yield Step("recycle_ID", replace(s, phase=2, generation=2, sender_credit=self.window,
                                               receiver_buffer=0, remote_fin=False))
        if s.phase == 2:
            # Outgoing credit and incoming buffer belong to opposite stream directions.
            if s.sender_credit:
                yield Step("send_current_DATA", replace(s, sender_credit=s.sender_credit - 1))
            if s.sender_credit < self.window:
                yield Step("receive_current_CRD", self.dispatch_frame(s, "CRD", s.generation))
            if s.receiver_buffer < self.window and not s.remote_fin:
                yield Step("receive_current_DATA", self.dispatch_frame(s, "DATA", s.generation))
            if s.receiver_buffer:
                yield Step("consume_current_DATA", replace(s, receiver_buffer=s.receiver_buffer - 1))
            if not s.remote_fin:
                yield Step("current_FIN", self.dispatch_frame(s, "FIN", s.generation))
            yield Step("current_RST", self.dispatch_frame(s, "RST", s.generation))
            yield Step("close_current", replace(s, phase=3))
        if s.phase in (2, 3):
            for index, kind in enumerate(KINDS):
                bit = 1 << index
                if not s.delayed & bit:
                    continue
                after = replace(s, delayed=s.delayed & ~bit)
                after = self.dispatch_frame(after, kind, 1)
                yield Step("inject_stale_" + kind, after)

    def check(self, before: Optional[GenerationState], step: Step) -> list[str]:
        s, failures = step.state, []
        if before is not None and step.action.startswith("inject_stale_"):
            if current_projection(before) != current_projection(s):
                failures.append("stale_generation_changed_current_channel")
        if s.phase == 2 and not (0 <= s.sender_credit <= self.window and 0 <= s.receiver_buffer <= self.window):
            failures.append("active_credit_or_buffer_bounds")
        return failures

    @staticmethod
    def observations(s: GenerationState) -> dict[str, int]:
        return {"sender_credit": s.sender_credit, "receiver_buffer": s.receiver_buffer,
                "delayed_frames": s.delayed.bit_count(), "generation": s.generation}


WAITERS = ((1, "read"), (2, "write_credit"), (4, "write_queue"), (8, "flush"), (16, "read_credit_queue"))
ALL_WAITERS = 31
WRITERS = 14
READERS = 17


@dataclass(frozen=True)
class QueueState:
    data_queue: int = 0
    control_queue: int = 0
    waiting: int = 0
    notified: int = 0
    closed: bool = False
    mux_closed: bool = False


class QueueModel:
    name = "bounded_queues_and_close_wakeup"

    def __init__(self, capacity: int = 2, mutation: str = "none"):
        choices = ("none", "unbounded_queue") + tuple("cancel_no_wake_" + name for _, name in WAITERS)
        if not 1 <= capacity <= 4 or mutation not in choices:
            raise ValueError("queue bounds/mutation invalid")
        self.capacity, self.mutation = capacity, mutation
        self.initial = QueueState()
        self.parameters = {"queue_capacity": capacity, "mutation": mutation}

    def transitions(self, s: QueueState) -> Iterable[Step]:
        if not s.closed:
            if s.data_queue < self.capacity or self.mutation == "unbounded_queue":
                yield Step("enqueue_DATA", replace(s, data_queue=s.data_queue + 1))
            if s.control_queue < self.capacity:
                yield Step("enqueue_control", replace(s, control_queue=s.control_queue + 1))
            if not s.waiting & READERS:
                yield Step("block_read", replace(s, waiting=s.waiting | 1))
                if s.control_queue == self.capacity:
                    yield Step("block_read_credit_queue", replace(s, waiting=s.waiting | 16))
            if not s.waiting & WRITERS:
                yield Step("block_write_credit", replace(s, waiting=s.waiting | 2))
                if s.data_queue == self.capacity:
                    yield Step("block_write_queue", replace(s, waiting=s.waiting | 4))
                yield Step("block_flush", replace(s, waiting=s.waiting | 8))
            saturated = s.control_queue == self.capacity
            yield Step("Close", replace(s, closed=True, notified=ALL_WAITERS,
                control_queue=s.control_queue + int(not saturated), mux_closed=saturated))
            notified = ALL_WAITERS
            for bit, name in WAITERS:
                if self.mutation == "cancel_no_wake_" + name:
                    notified &= ~bit
            yield Step("cancel", replace(s, closed=True, mux_closed=True, notified=notified))
        if not s.mux_closed:
            if s.data_queue:
                yield Step("drain_DATA", replace(s, data_queue=s.data_queue - 1))
            if s.control_queue:
                yield Step("drain_control", replace(s, control_queue=s.control_queue - 1))
        for bit, name in WAITERS:
            ready = bool(s.notified & bit)
            if not s.closed and bit == 4 and s.data_queue < self.capacity:
                ready = True
            if not s.closed and bit == 16 and s.control_queue < self.capacity:
                ready = True
            if s.waiting & bit and ready:
                yield Step("complete_" + name, replace(s, waiting=s.waiting & ~bit))

    def check(self, before: Optional[QueueState], step: Step) -> list[str]:
        s, failures = step.state, []
        if not 0 <= s.data_queue <= self.capacity or not 0 <= s.control_queue <= self.capacity:
            failures.append("queue_capacity_exceeded")
        if s.closed and s.waiting & ~s.notified:
            failures.append("closed_waiter_has_no_enabled_completion")
        if before is not None and step.action.startswith("complete_"):
            if before.waiting.bit_count() - s.waiting.bit_count() != 1:
                failures.append("completion_rank_did_not_decrease")
        return failures

    @staticmethod
    def observations(s: QueueState) -> dict[str, int]:
        return {"data_queue": s.data_queue, "control_queue": s.control_queue,
                "blocked_operations": s.waiting.bit_count(), "mux_shutdown": int(s.mux_closed)}


def trace_to(parents: dict, state: Any, final: Optional[Step] = None) -> list[dict]:
    path = []
    while True:
        previous, action = parents[state]
        path.append({"action": action, "state": asdict(state)})
        if previous is None:
            break
        state = previous
    path.reverse()
    if final is not None:
        path.append({"action": final.action, "state": asdict(final.state)})
    return path


def replay_witness(model: Any, trace: list[dict]) -> list[str]:
    """Reject fabricated action/state receipts; return the final oracle violations."""
    if not trace or trace[0] != {"action": "initial", "state": asdict(model.initial)}:
        raise ValueError("witness initial state mismatch")
    current, failures = model.initial, model.check(None, Step("initial", model.initial))
    for entry in trace[1:]:
        candidates = [step for step in model.transitions(current)
                      if step.action == entry["action"] and asdict(step.state) == entry["state"]]
        if len(candidates) != 1:
            raise ValueError("witness contains a nonexistent or ambiguous transition")
        step = candidates[0]
        failures = model.check(current, step)
        current = step.state
    return failures


def explore(model: Any, max_states: int = 200000) -> dict:
    """BFS to a fixpoint or first counterexample; budget exhaustion is never proof."""
    if max_states < 1:
        raise ValueError("max_states must be positive")
    initial = model.initial
    parents = {initial: (None, "initial")}
    depth = {initial: 0}
    frontier = deque([initial])
    actions, maxima = Counter(), Counter()
    digest = hashlib.sha256()
    transitions = revisits = expanded = 0
    frontier_peak = 1
    max_depth = 0
    counterexample = None
    status = "bounded_MODEL_no_counterexample"
    initial_failures = model.check(None, Step("initial", initial))
    if initial_failures:
        status = "counterexample"
        counterexample = {"violations": initial_failures, "steps": 0,
                          "trace": trace_to(parents, initial)}
    while frontier and counterexample is None and status != "incomplete":
        state = frontier.popleft()
        expanded += 1
        for key, value in model.observations(state).items():
            maxima[key] = max(maxima[key], value)
        for step in model.transitions(state):
            transitions += 1
            actions[step.action] += 1
            digest.update(canonical([asdict(state), step.action, asdict(step.state)]))
            digest.update(b"\n")
            failures = model.check(state, step)
            if failures:
                trace = trace_to(parents, state, step)
                if replay_witness(model, trace) != failures:
                    raise ValueError("counterexample failed transition replay")
                counterexample = {"violations": failures, "steps": len(trace) - 1,
                                  "trace": trace, "replayed": True}
                status = "counterexample"
                break
            if step.state in parents:
                revisits += 1
                continue
            if len(parents) >= max_states:
                status = "incomplete"
                break
            parents[step.state] = (state, step.action)
            depth[step.state] = depth[state] + 1
            max_depth = max(max_depth, depth[step.state])
            frontier.append(step.state)
            frontier_peak = max(frontier_peak, len(frontier))
    exhaustive = status == "bounded_MODEL_no_counterexample" and not frontier
    return {
        "model": model.name, "parameters": model.parameters, "status": status,
        "exhaustive": exhaustive, "states_discovered": len(parents),
        "states_expanded": expanded, "transitions_examined": transitions,
        "edges_to_seen_states": revisits, "shortest_discovery_paths": len(parents),
        "max_shortest_discovery_depth": max_depth, "frontier_peak": frontier_peak,
        "max_states_budget": max_states, "transition_counts": dict(sorted(actions.items())),
        "observed_maxima": dict(sorted(maxima.items())), "graph_sha256": digest.hexdigest(),
        "counterexample": counterexample,
    }


def guard_probe(window: int, mutation: str = "none") -> dict:
    """Finite guards, including uint32 boundaries; terminal counters may be invalid."""
    if not 1 <= window <= 8 or mutation not in ("none", "missing_credit_guard", "missing_data_guard"):
        raise ValueError("guard probe bounds/mutation invalid")
    counts = Counter()
    counterexample = None
    violations_seen = {}
    forged_credit_counterexample = None
    amounts = sorted(set(range(window + 2)) | {2**31 - 1, 2**31, 2**32 - 1})
    for kind in ("CRD", "DATA"):
        for available in range(window + 1):
            for amount in amounts:
                counts["cases"] += 1
                if kind == "CRD":
                    rejected = amount == 0 or amount > window or available + amount > window
                    if mutation == "missing_credit_guard":
                        rejected = False
                    after = available + amount
                else:
                    rejected = amount > available
                    if mutation == "missing_data_guard":
                        rejected = False
                    after = available - amount
                counts["rejected" if rejected else "active"] += 1
                if kind == "CRD" and available == 0 and amount == 1 and not rejected:
                    forged_credit_counterexample = {
                        "claim_refuted": "conservation without protocol-conforming credit generation",
                        "classification": "guard-policy counterexample, not a trace of the honest-peer model or an executed Go probe",
                        "window": window, "before": {"sender_credit": 0, "queued_DATA": window, "receiver_buffer": 0, "pending_credits": 0},
                        "injected_current_generation_CRD": 1,
                        "after": {"sender_credit": after, "queued_DATA": window, "receiver_buffer": 0, "pending_credits": 0},
                        "guard_accepts": True, "partition_after": window + after}
                # A mathematical range oracle, separate from the modeled guards.
                if not rejected and (not 0 <= after <= window or kind == "CRD" and amount == 0):
                    violation = "active_credit_bounds" if not 0 <= after <= window else "zero_CRD_accepted"
                    witness = {"kind": kind, "before": available, "amount": amount,
                               "after": after, "connection_active": True, "violation": violation}
                    violations_seen.setdefault(violation, witness)
                    if counterexample is None:
                        counterexample = witness
    return {"model": "wire_guard_probe", "window": window, "mutation": mutation,
            "status": "counterexample" if counterexample else "bounded_MODEL_no_counterexample",
            "exhaustive": True, "counts": dict(counts), "amounts_checked": amounts,
            "counterexample": counterexample, "counterexamples_by_violation": violations_seen,
            "unconditional_conservation_counterexample": forged_credit_counterexample}


def source_snapshot(repo: Path) -> tuple[dict, dict]:
    records, texts = {}, {}
    for name in (CHANNEL, GO_PROPERTIES, "tools/reality/invariants.py", "tools/reality/test_invariants.py"):
        try:
            data = (repo / name).read_bytes()
            text = data.decode("utf-8-sig")
            texts[name] = text
            records[name] = {"sha256": sha256(data), "bytes": len(data)}
        except (OSError, UnicodeError) as error:
            records[name] = {"error": type(error).__name__}
    return records, texts


def regression_links(texts: dict, records: dict) -> list[dict]:
    text = texts.get(GO_PROPERTIES, "")
    links = []
    for name in GO_TESTS:
        match = re.search(r"(?m)^func " + re.escape(name) + r"\(", text)
        line = text.count("\n", 0, match.start()) + 1 if match else None
        links.append({"test": name, "present": match is not None, "path": GO_PROPERTIES,
            "line": line, "link": GO_PROPERTIES + ("#L" + str(line) if line else ""),
            "source_sha256": records.get(GO_PROPERTIES, {}).get("sha256"),
            "execution": "required; not executed by this tool"})
    return links


def history_receipt(repo: Path, texts: dict, records: dict) -> dict:
    """Read-only local metadata; a Git-less cluster snapshot remains supported."""
    result = {"initial_snapshot_observed_during_authoring": INITIAL_HISTORY_COMMIT,
              "fix_commit_verified": False,
              "limitation": "Only an initial commit was observed in local HEAD history. Regression links identify working-tree tests, not verified historical fix commits."}
    issue = texts.get(CHANNEL, "").find("FCTR-019")
    if issue >= 0:
        line = texts[CHANNEL].count("\n", 0, issue) + 1
        result["existing_issue_reference"] = {"issue": "FCTR-019", "link": CHANNEL + "#L" + str(line),
            "source_sha256": records.get(CHANNEL, {}).get("sha256")}
    try:
        gitdir = repo / ".git"
        if gitdir.is_file():
            marker = gitdir.read_text(encoding="utf-8").strip()
            if not marker.startswith("gitdir: "):
                raise ValueError("unrecognized gitdir marker")
            gitdir = (repo / marker[8:]).resolve()
        head = (gitdir / "HEAD").read_text(encoding="ascii").strip()
        if head.startswith("ref: "):
            reference = head[5:]
            target = (gitdir / reference).resolve()
            if gitdir.resolve() not in target.parents:
                raise ValueError("HEAD reference escapes git directory")
            head = target.read_text(encoding="ascii").strip()
        result["checkout_head"] = head if re.fullmatch(r"[0-9a-f]{40,64}", head) else None
        result["git_metadata_available"] = result["checkout_head"] is not None
    except (OSError, UnicodeError, ValueError):
        result["git_metadata_available"] = False
    return result


def run_models(windows: tuple[int, ...], capacities: tuple[int, ...], max_states: int) -> dict:
    if not windows or not capacities or any(not 1 <= w <= 8 for w in windows) or any(not 1 <= c <= 4 for c in capacities) or max_states < 1:
        raise ValueError("nonempty finite bounds and a positive state budget are required")
    positives, controls, probes = [], [], []
    for window in windows:
        for capacity in capacities:
            positives.append(explore(CreditModel(window, capacity), max_states))
        positives.append(explore(GenerationModel(window), max_states))
        controls.append(explore(CreditModel(window, capacities[0], "credit_on_arrival"), max_states))
        for kind in KINDS:
            controls.append(explore(GenerationModel(window, "untagged_" + kind), max_states))
        probes.append(guard_probe(window))
        for mutation in ("missing_credit_guard", "missing_data_guard"):
            probes.append(guard_probe(window, mutation))
    for capacity in capacities:
        positives.append(explore(QueueModel(capacity), max_states))
        for _, name in WAITERS:
            controls.append(explore(QueueModel(capacity, "cancel_no_wake_" + name), max_states))
        controls.append(explore(QueueModel(capacity, "unbounded_queue"), max_states))
    positive_probes = [p for p in probes if p["mutation"] == "none"]
    negative_probes = [p for p in probes if p["mutation"] != "none"]
    model_pass = all(p["exhaustive"] and p["status"] == "bounded_MODEL_no_counterexample" for p in positives)
    controls_falsified = all(p["status"] == "counterexample" and p["counterexample"]["replayed"] for p in controls)
    probes_pass = all(p["counterexample"] is None for p in positive_probes)
    probe_controls_falsified = all(p["counterexample"] is not None for p in negative_probes)
    return {"positive_models": positives, "negative_controls": controls, "wire_guard_probes": probes,
        "summary": {"positive_cases": len(positives), "positive_cases_exhausted": sum(p["exhaustive"] for p in positives),
            "negative_controls": len(controls), "negative_controls_falsified": sum(p["status"] == "counterexample" for p in controls),
            "states_discovered": sum(p["states_discovered"] for p in positives + controls),
            "transitions_examined": sum(p["transitions_examined"] for p in positives + controls),
            "guard_probe_cases": sum(p["counts"]["cases"] for p in probes),
            "all_positive_models_exhausted_without_counterexample": model_pass,
            "all_negative_controls_falsified": controls_falsified,
            "normal_guard_probes_pass": probes_pass,
            "guard_mutations_falsified": probe_controls_falsified,
            "bounded_MODEL_pass": model_pass and controls_falsified and probes_pass and probe_controls_falsified}}


def build_receipt(repo: Path = ROOT, windows: tuple[int, ...] = tuple(range(1, 9)),
                  capacities: tuple[int, ...] = (1, 2), max_states: int = 200000,
                  expected_channel_sha256: Optional[str] = None) -> tuple[dict, int]:
    if not windows or any(not 1 <= w <= 8 for w in windows) or not capacities or any(not 1 <= c <= 4 for c in capacities):
        raise ValueError("windows must be 1..8 and queue capacities 1..4")
    if max_states < 1:
        raise ValueError("max_states must be positive")
    if expected_channel_sha256 is not None and re.fullmatch(r"[0-9a-fA-F]{64}", expected_channel_sha256) is None:
        raise ValueError("expected channel SHA-256 must be 64 hexadecimal characters")
    start_wall = datetime.now(timezone.utc).isoformat()
    start = time.perf_counter()
    before, texts = source_snapshot(repo)
    links = regression_links(texts, before)
    results = run_models(windows, capacities, max_states)
    after, _ = source_snapshot(repo)
    source_present = all("sha256" in record for record in before.values())
    stable = source_present and before == after
    actual_sha = before[CHANNEL].get("sha256")
    executing_model_sha = sha256(Path(__file__).read_bytes())
    executing_model_matches = before["tools/reality/invariants.py"].get("sha256") == executing_model_sha
    expected_matches = expected_channel_sha256 is None or actual_sha == expected_channel_sha256.lower()
    evidence_complete = source_present and executing_model_matches and all(link["present"] for link in links)
    model_pass = results["summary"]["bounded_MODEL_pass"]
    go_pattern = "^(" + "|".join(GO_TESTS) + ")$"
    go_argv = ["go", "test", "-race", "-count=20", "-timeout=180s", "-run", go_pattern, "./pkg/runtime/tunnel"]
    go_command = "go test -race -count=20 -timeout=180s -run '" + go_pattern + "' ./pkg/runtime/tunnel"
    code = 0 if model_pass and stable and expected_matches and evidence_complete else 1
    if not stable or not expected_matches or not evidence_complete:
        code = 2
    receipt = {
        "schema_version": 1, "artifact": "fabric_mux_bounded_MODEL_receipt",
        "status": "bounded_MODEL_pass" if code == 0 else ("source_evidence_incomplete" if code == 2 else "MODEL_failed_or_incomplete"),
        "provenance": {"started_at": start_wall, "finished_at": datetime.now(timezone.utc).isoformat(),
            "duration_seconds": time.perf_counter() - start, "hostname": socket.gethostname(),
            "pid": os.getpid(), "python_version": sys.version, "executor": "this Python process; no distributed execution is claimed"},
        "scope": SCOPE, "bounds": {"windows": list(windows), "queue_capacities": list(capacities),
            "max_states_per_graph": max_states, "depth_limit": None, "minimum_python": "3.10"},
        "source_binding": {"before": before, "after": after, "unchanged_at_capture_points": stable,
            "reviewed_authoring_snapshot": REVIEWED_SHA256,
            "matches_authoring_snapshot": {name: before[name].get("sha256") == digest for name, digest in REVIEWED_SHA256.items()},
            "expected_channel_sha256": expected_channel_sha256, "expected_matches": expected_matches,
            "executing_model_sha256": executing_model_sha, "executing_model_matches_snapshot": executing_model_matches,
            "meaning": "Hashes bind this receipt to source bytes, not Go/model equivalence. Before/after captures cannot exclude transient changes between reads."},
        "history": history_receipt(repo, texts, before), "regression_links": links,
        "go_validation": {"executed": False, "required_real_tests": list(GO_TESTS),
            "argv": go_argv, "cluster_command": "ms-offload " + json.dumps(go_command),
            "additional_scenarios_not_established_by_reviewed_test_file": [
                "Close/session cancellation joins blocked read, zero-credit Write, full-queue Write and Flush completion concurrently",
                "Current-generation zero/overlarge CRD, valid-length CRD overflow and DATA receive-credit underflow fail closed",
                "Snapshot conservation across Go reservation/enqueue/write/read/consume/credit boundaries under the race detector",
                "Generation exhaustion, stale SYN/ACK and repeated recycled IDs under duplex saturation",
                "Allocation and goroutine bounds with saturated data/control queues and many channels",
            ], "meaning": "The above Go tests and additional scenarios are required program evidence; Python results cannot replace them."},
        "results": results,
    }
    return receipt, code


class JSONArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        raise ValueError(message)


def main(argv: Optional[list[str]] = None, stdout: Any = None) -> int:
    stdout = sys.stdout if stdout is None else stdout
    parser = JSONArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=ROOT)
    parser.add_argument("--min-window", type=int, default=1)
    parser.add_argument("--max-window", type=int, default=8)
    parser.add_argument("--queue-capacity", type=int, action="append", dest="capacities")
    parser.add_argument("--max-states", type=int, default=200000)
    parser.add_argument("--expect-channel-sha256")
    try:
        args = parser.parse_args(argv)
        if not 1 <= args.min_window <= args.max_window <= 8:
            raise ValueError("window interval must lie in 1..8")
        capacities = tuple(sorted(set(args.capacities or (1, 2))))
        receipt, code = build_receipt(args.repo, tuple(range(args.min_window, args.max_window + 1)),
            capacities, args.max_states, args.expect_channel_sha256)
    except (ValueError, OSError) as error:
        receipt, code = {"schema_version": 1, "artifact": "fabric_mux_bounded_MODEL_receipt",
            "status": "configuration_or_io_error", "error": str(error), "go_executed": False}, 2
    except Exception as error:
        receipt, code = {"schema_version": 1, "artifact": "fabric_mux_bounded_MODEL_receipt",
            "status": "model_execution_error", "error_type": type(error).__name__,
            "error": str(error), "traceback": traceback.format_exc(), "go_executed": False}, 1
    stdout.write(json.dumps(receipt, sort_keys=True, separators=(",", ":")) + "\n")
    return code


if __name__ == "__main__":
    raise SystemExit(main())
