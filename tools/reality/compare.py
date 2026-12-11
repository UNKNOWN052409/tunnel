#!/usr/bin/env python3
"""Fail-closed, offline comparator for network.py version-1 public artifacts.

Usage: compare.py REPORT --security-report CHECK --build-receipt BUILD
The default preregistration is reality/preregistered-architectures.json. REPORT
must have its original plan.json and tasks/*.json siblings. Nothing is executed,
imported from network.py, fetched, or inferred from a scorecard.

CHECK uses check.py's public shape: command (full, uncached, race-enabled Go test
argv), hostname, started_at, source_receipt (path -> SHA256), and result containing
code/stdout/stderr. Its source_receipt must include the measured lab sources;
older checks recording only pkg/runtime sources cannot establish this gate.

BUILD is a trusted operator build receipt, not an authenticity proof: schema=1,
kind="fabric-reality-build", hostname, started_at, ended_at, command (argv),
result.code=0, source_sha256, executable_sha256 and pki_helper_sha256. The three
hashes must match REPORT.inputs. network.py currently explicitly reports unknown
source/binary correspondence; a successful run alone cannot repair that gap.
Missing companion receipts block promotion, but observed samples remain visible.

All five paired replicates of every registered condition, the independent oracle,
security, and all four recovery controls are mandatory. Natural task reruns,
chunk retries, connection reacquisitions and resumed caches block promotion.
Intentional retries in separate recovery controls are required, not discarded.
Byte thresholds apply to each paired replicate's measured received application
bodies, including discovery metadata. Uploads are reported separately. H3's
reference is H1 query in the SAME topology: timed full fetch plus local query,
not the untimed reference preparation or a different same-host experiment.
Only median duration is compared. No percentile interpolation or samples are
invented. All arithmetic for decision boundaries uses integers.

Exit 0: complete admissible evidence (which can still reject both hypotheses).
Exit 1: blocked/malformed evidence. H1 is always retained; this program does not
claim that an unverified H1 was proved safe, or that bodies are wire bytes.
"""
from __future__ import annotations

import argparse
import datetime as dt
import functools
import hashlib
import ipaddress
import json
import math
from pathlib import Path, PurePosixPath
import random
import re
import stat
import sys


ROOT = Path(__file__).resolve().parents[2]
SIZE = 33_554_432
CHUNK = 262_144
SEED = 20261207
DOMAIN = b"FABRIC realitylab dataset v1;seed=20261207"
MODE = "real-network executable hypothesis harness"
BODY_PROVENANCE = (
    "client transport Reader counts and response Body.Read counts, including metadata and failed attempts; "
    "excludes HTTP headers, TLS records, TCP/IP framing and retransmissions; does not prove bytes reached the peer"
)
CHECKPOINT_FATAL = "one or more hypotheses failed correctness, deadline or checkpoint completion; inspect raw run results"
MAX_FILE = 32 << 20
MAX_TASK = 12 << 20
HEX = re.compile(r"[0-9a-f]{64}\Z")
TAILS = (ipaddress.ip_network("100.64.0.0/10"),
         ipaddress.ip_network("fd7a:115c:a1e0::/48"))
RULES = {
    "H2": "Keep for full retrieval only if all correctness/security/recovery gates pass AND median elapsed <= 0.87 * H1 AND requester body bytes <= 1.10 * H1; else retain simpler H1 default",
    "H3": "Keep for remote query only if all result equivalence/security/cancellation gates pass AND requester body bytes <= 0.10 * local-materialization baseline AND median elapsed <= local reference pipeline; full transfer cannot claim query savings",
    "no_winner": "Keep verified H1 baseline; report rejected hypotheses rather than force integration",
}
GATES = ("preregistration", "report", "plan", "oracle", "provenance",
         "raw_measurements", "replicates", "security", "recovery")


class Invalid(ValueError):
    """An evidence boundary failed; no partial record is an accepted sample."""


def need(condition, message):
    if not condition:
        raise Invalid(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False).encode("utf-8")


def ordered(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()


def equal(a, b):
    return canonical(a) == canonical(b)


def integer(value, minimum=0, maximum=(1 << 63) - 1):
    need(type(value) is int and minimum <= value <= maximum, "invalid integer measurement")
    return value


def sha256(value):
    need(isinstance(value, str) and HEX.fullmatch(value), "missing/invalid SHA256")
    return value


def timestamp(value):
    need(isinstance(value, str) and 1 <= len(value) <= 80, "missing timestamp")
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise Invalid("invalid timestamp") from exc
    need(parsed.tzinfo is not None, "timestamp lacks timezone")
    return parsed


def json_object(data):
    def pairs(items):
        result = {}
        for key, value in items:
            need(key not in result, "duplicate JSON key")
            result[key] = value
        return result

    def constant(value):
        raise Invalid("non-finite JSON number: " + value)

    value = json.loads(data, object_pairs_hook=pairs, parse_constant=constant)
    need(isinstance(value, dict), "expected JSON object")
    reject_fixture(value)
    return value


def reject_fixture(value):
    """Reject explicit fixture provenance, never interpret fixture data as a run."""
    if isinstance(value, dict):
        for key, item in value.items():
            if key in ("synthetic", "simulated", "fake", "fixture", "dry_run"):
                need(item in (False, None, ""), "synthetic/fixture evidence is not a measurement")
            if key in ("mode", "sample_origin", "measurement_origin") and isinstance(item, str):
                need(not re.search(r"synthetic|simulat|fixture|fake|dry[-_ ]?run", item, re.I),
                     "synthetic/fixture evidence is not a measurement")
            reject_fixture(item)
    elif isinstance(value, list):
        for item in value:
            reject_fixture(item)
    elif isinstance(value, float):
        need(math.isfinite(value), "non-finite JSON number")


def read_json(file, limit=MAX_FILE):
    file = Path(file)
    info = file.lstat()
    need(stat.S_ISREG(info.st_mode) and not file.is_symlink(), "evidence must be a regular unlinked file")
    need(0 < info.st_size <= limit, "evidence file size limit")
    with file.open("rb") as stream:
        data = stream.read(limit + 1)
    need(len(data) == info.st_size and len(data) <= limit, "evidence changed/oversized during read")
    return json_object(data), digest(data)


@functools.lru_cache(maxsize=1)
def oracle():
    """Reconstruct only the prescribed dataset/oracle, never benchmark samples."""
    data = hashlib.shake_256(DOMAIN).digest(SIZE)
    object_sha = digest(data)
    delete = bytes(b for b in range(256) if not 31 <= b <= 197)
    selected, matched, byte_sum, chunks = hashlib.sha256(), 0, 0, []
    for offset in range(0, SIZE, CHUNK):
        chunk = data[offset:offset + CHUNK]
        chunks.append(digest(chunk))
        filtered = chunk.translate(None, delete)
        selected.update(filtered)
        matched += len(filtered)
        byte_sum += sum(filtered)
    plan = {"version": 1, "operation": "byte-stats", "object_sha256": object_sha,
            "min_byte": 31, "max_byte": 197}
    value = {"version": 1, "object_sha256": object_sha,
             "plan_sha256": digest(ordered(plan)), "total_bytes": SIZE,
             "matched_bytes": matched, "sum": byte_sum,
             "selected_sha256": selected.hexdigest()}
    return {"sha256": object_sha,
            "manifest": {"version": 1, "object_sha256": object_sha,
                         "etag": '"' + object_sha + '"', "size": SIZE,
                         "chunk_size": CHUNK, "chunk_sha256": chunks},
            "query": {"value": value, "digest": digest(ordered(value))}}


def preregistration(value):
    need(value.get("schema") == 1 and type(value.get("schema")) is int, "unsupported preregistration schema")
    need(type(value.get("replicates")) is int and value["replicates"] == 5, "preregistration requires five replicates")
    need(equal(value.get("prune_rule"), RULES), "unrecognized/changed preregistered thresholds")
    need([v.get("id") for v in value.get("conditions", [])] == ["H1", "H2", "H3"], "unrecognized conditions")
    need(equal([{k: v.get(k) for k in ("id", "bytes")} for v in value.get("workloads", [])],
               [{"id": "full", "bytes": SIZE}, {"id": "query", "bytes": SIZE}]), "wrong preregistered workload")
    need(value.get("order") == "seeded random permutation for each replicate; no dropping slow successful samples",
         "unrecognized replicate policy")


def planned_tasks(phases):
    rng, tasks = random.Random(SEED), []
    for phase in phases:
        if phase == "recovery":
            continue
        for replicate in range(1, 6):
            conditions = [(w, h) for w in ("full", "query") for h in ("H1", "H2", "H3")]
            rng.shuffle(conditions)
            for ordinal, (workload, hypothesis) in enumerate(conditions, 1):
                tasks.append({"id": "%s-%s-r%02d-%s" % (phase, workload, replicate, hypothesis),
                              "phase": phase, "replicate": replicate, "ordinal": ordinal,
                              "workload": workload, "hypothesis": hypothesis,
                              "seed": rng.randrange(1, 1 << 62)})
    return tasks


def recovery_tasks():
    return [{"id": "recovery-" + control + "-H2", "phase": "recovery", "replicate": 1,
             "ordinal": 2 if control == "resume" else 1, "hypothesis": "H2",
             "workload": "full", "control": control, "seed": SEED}
            for control in ("drop", "timeout", "checkpoint", "resume")]


def tail(value):
    try:
        address = ipaddress.ip_address(value)
        return any(address.version == net.version and address in net for net in TAILS)
    except ValueError:
        return False


def endpoint(value, mode):
    ip, port = value["ip"], integer(value["port"], 20000, 45000)
    need(tail(ip) if mode == "direct" else ip == "127.0.0.1", "endpoint has unknown transport provenance")
    return ("[" + ip + "]" if ":" in ip else ip) + ":" + str(port)


def peer(value):
    need(isinstance(value, dict) and tail(value.get("ip", "")) and
         type(value.get("port")) is int and value["port"] == 2222,
         "remote SSH peer is not observed Tailscale port 2222")


def process_identity(value):
    need(isinstance(value, dict), "missing observed process identity")
    for key in ("pid", "start_ticks"):
        integer(value.get(key), 1)
    integer(value.get("uid"))
    sha256(value.get("command_sha256"))
    need(isinstance(value.get("boot_id"), str) and
         re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", value["boot_id"]),
         "missing process boot identity")


def same_process(left, right):
    process_identity(left)
    process_identity(right)
    return all(left[k] == right[k] for k in ("pid", "start_ticks", "uid", "boot_id", "command_sha256"))


def check_topology(topology, report):
    mode, phase = report["data_transport"], topology["phase"]
    need(mode in ("direct", "ssh-forward") and topology.get("data_transport") == mode, "mixed/unknown topology transport")
    need(phase in ("network", "baseline", "recovery"), "unknown topology phase")
    need(topology.get("same_host") is (phase == "baseline"), "local/remote scope mislabeled")
    need(topology.get("physical_path_independence") is None, "unproved physical path independence claim")
    head = sha256(report["head_probe"].get("host_identity_sha256"))
    need(head != digest(b"|"), "unknown HEAD identity")
    need(topology["client"].get("host_identity_sha256") == head, "requester host identity mismatch")
    servers = topology.get("servers")
    need(isinstance(servers, list) and 2 <= len(servers) <= 4, "missing bounded server placement")
    placement, identities, authorities = [], set(), set()
    for server in servers:
        worker = server["worker"]
        identity = sha256(server.get("origin_host_identity_sha256"))
        need(identity != digest(b"|"), "unknown origin identity")
        local = phase == "baseline"
        need((worker.get("local") is True and worker.get("key") == "HEAD" and identity == head)
             if local else (worker.get("local") is not True and worker.get("key") != "HEAD" and identity != head),
             "remote origin is actually requester-local or local baseline is remote")
        address = endpoint({"ip": server["ip"], "port": server["port"]}, mode)
        need(address not in authorities, "duplicate application endpoint")
        authorities.add(address)
        identities.add(identity)
        ready = server["readiness"]
        need(ready.get("status") == 200 and ready.get("certificate_verified") is True and
             ready.get("tls_version") == "TLSv1.3", "missing verified TLS readiness")
        sha256(ready.get("certificate_der_sha256"))
        tls_name = server.get("tls_server_name")
        need(isinstance(tls_name, str) and tail(tls_name), "TLS identity is not an observed Tailscale address")
        if mode == "direct":
            need(tls_name == server["ip"], "direct TLS identity differs from socket address")
        elif local:
            need(tls_name in report["head_probe"]["tailscale_ips"], "local TLS identity was not observed on HEAD")
        else:
            need(tls_name == server["ssh_control_peer"]["ip"], "forward TLS identity differs from observed remote SSH peer")
        need(ready.get("endpoint") == {"ip": server["ip"], "port": server["port"], "server_name": tls_name}
             and ready.get("tls_server_name") == tls_name, "readiness endpoint/TLS name mismatch")
        timestamp(ready.get("ended_at"))
        if not local:
            peer(server.get("ssh_control_peer"))
        if mode == "ssh-forward" and not local:
            process_identity(server.get("remote_process_identity"))
            need(server.get("remote_process_live_at_readiness") is True, "unprobed forwarded server process")
            forward = server["forward"]
            observed = forward["observed"]
            need(observed.get("authenticated") is True and observed.get("strict_host_key_checking") is True,
                 "SSH forwarding trust not verified")
            need(equal(observed.get("ssh_control_peer"), server.get("ssh_control_peer")), "forward peer mismatch")
            need(observed.get("expected_remote_host_identity_sha256") == identity and
                 forward.get("origin_host_identity_sha256") == identity, "forward origin identity mismatch")
            need(observed.get("local_bind") == address and observed.get("remote_target") ==
                 endpoint({"ip": "127.0.0.1", "port": server["remote_port"]}, mode), "forward bind/target mismatch")
            process_identity(forward.get("pid_identity"))
            need(same_process(observed.get("pid_identity"), forward["pid_identity"]), "forward process identity mismatch")
        else:
            need(not server.get("forward"), "unexpected data forward in direct/local topology")
        placement.append({"worker_key": worker["key"], "ip": server["remote_bind"], "tls_server_name": tls_name,
                          "faults": server["spec"]["faults"], "origin_host_identity_sha256": identity,
                          "ssh_control_peer": server.get("ssh_control_peer")})
    expected_id = digest(canonical({"phase": phase, "placement": placement, "data_transport": mode,
                                   "executable_sha256": report["inputs"]["executable_sha256"]}))[:24]
    need(topology.get("id") == expected_id, "logical topology digest mismatch")
    need(topology.get("distinct_origin_host_identities") == len(identities), "origin count mismatch")
    if phase in ("network", "baseline"):
        need(not topology.get("controlled_faults") and all(not s["spec"]["faults"] for s in servers),
             "controlled faults in natural measurements")
    return "local-single-host" if phase == "baseline" else ("remote-ssh-forward" if mode == "ssh-forward" else "remote-tailscale-tls")


def check_raw(record, task, topology, expected):
    need(type(record.get("version")) is int and record["version"] == 1 and equal(record.get("task"), task),
         "raw task differs from registered workload/order/seed")
    need(record.get("passed") is True and record.get("validation_errors") == [], "failed raw task")
    control = task.get("control")
    checkpoint, resumed = control == "checkpoint", control == "resume"
    natural = task["phase"] != "recovery"
    need(record.get("expected_checkpoint_exit") is checkpoint, "unexpected checkpoint classification")
    need(record.get("data_transport") == topology["data_transport"] and record.get("topology_id") == topology["id"],
         "raw topology/transport mismatch")
    need(re.fullmatch(r"[0-9a-f]{16}", record.get("attempt_id", "")) and
         record.get("process_name") == "client-" + record["attempt_id"], "missing client attempt identity")
    start = timestamp(record.get("orchestrator_started_at"))
    need(timestamp(record.get("orchestrator_ended_at")) >= start, "orchestrator timestamps reversed")
    raw = record["raw"]
    need(raw.get("name") == record["process_name"], "raw process name mismatch")
    process_identity(raw.get("pid"))
    exit_info = raw["exit"]
    need(same_process(exit_info.get("pid_identity"), raw["pid"]), "client exit process identity mismatch")
    need(not exit_info.get("termination_reason"), "client terminated before normal completion")
    need(timestamp(exit_info.get("ended_at")) >= timestamp(exit_info.get("started_at")), "process timestamps reversed")
    for key in ("stdout", "stderr", "watchdog.log"):
        text, metadata = raw[key], raw["raw_streams"][key]
        need(isinstance(text, str), "missing raw process stream")
        encoded = text.encode("utf-8")
        need(metadata.get("truncated") is False and integer(metadata.get("captured_bytes")) == len(encoded) and
             metadata.get("captured_sha256") == digest(encoded), "corrupt/truncated raw process stream")
    events = [json_object(line) for line in raw["stdout"].splitlines()]
    need(equal(events, record.get("events")), "parsed event copy differs from raw stdout")
    expected_events = ["independent_local_reference", "run"] + (["fatal"] if checkpoint else [])
    need([e.get("event") for e in events] == expected_events,
         "expected one reference/run, plus the intentional fatal event only for checkpoint")
    reference, run_event = events[:2]
    need(run_event.get("mode") == "prototype" and run_event.get("pid") == raw["pid"]["pid"] and
         type(run_event.get("seed")) is int and run_event["seed"] == task["seed"] and
         type(run_event.get("replicate")) is int and run_event["replicate"] == 1 and
         type(run_event.get("ordinal")) is int and run_event["ordinal"] == 1 and
         run_event.get("randomized_order") == [task["hypothesis"]],
         "CLI process/seed/isolated run does not match the registered task")
    result = run_event["result"]
    need(result.get("mode") == "prototype", "unrecognized result producer")
    if checkpoint:
        need(events[2].get("mode") == "prototype" and events[2].get("error") == CHECKPOINT_FATAL,
             "checkpoint contains an unexpected fatal error")
    need(equal(result, record.get("result")), "result copy differs from raw stdout")
    need(reference.get("object_sha256") == expected["sha256"] and
         reference.get("included_in_hypothesis_timing") is False, "independent object reference missing")
    integer(reference.get("elapsed_ns"), 1)
    need(result.get("hypothesis") == task["hypothesis"] and result.get("workload") == task["workload"], "wrong workload execution")
    need(equal(result.get("manifest"), expected["manifest"]), "wrong object/chunk manifest")
    elapsed = integer(result.get("elapsed_ns"), 1)
    need(timestamp(result.get("ended_at")) >= timestamp(result.get("started_at")), "result timestamps reversed")
    if checkpoint:
        need(type(exit_info.get("returncode")) is int and exit_info["returncode"] != 0 and result.get("correct") is False and
             "verified chunk checkpoint" in result.get("error", ""), "checkpoint is not an intentional verified stop")
        cache = exit_info["cache"]
        need(cache.get("completed_chunks") == 8 and cache.get("writer_lock_exists") is False and
             cache.get("object_sha256") == expected["sha256"], "checkpoint cache not verified/released")
        sha256(cache.get("resume_manifest_sha256"))
    else:
        need(type(exit_info.get("returncode")) is int and exit_info["returncode"] == 0 and
             result.get("correct") is True and not result.get("error"), "client correctness/exit failed")
        need(result.get("data_sha256") == expected["sha256"], "object digest differs from independent oracle")
        if task["workload"] == "query":
            need(equal(result.get("query"), expected["query"]) and equal(reference.get("query"), expected["query"]),
                 "query is not bit-identical to independent local oracle")
        else:
            need(equal(exit_info.get("full_artifact"), {"bytes": SIZE, "sha256": expected["sha256"]}),
                 "missing exact published full artifact")
    endpoints = record["endpoints"]
    mode = topology["data_transport"]
    addresses = {endpoint(e, mode) for e in endpoints}
    server_addresses = {endpoint({"ip": s["ip"], "port": s["port"]}, mode) for s in topology["servers"]}
    need(len(addresses) == len(endpoints) and addresses == server_addresses, "task used wrong registered endpoints")
    registered_names = {endpoint({"ip": s["ip"], "port": s["port"]}, mode): s["tls_server_name"] for s in topology["servers"]}
    need(all(e.get("server_name") == registered_names[endpoint(e, mode)] for e in endpoints) and
         record.get("tls_server_names") == [e["server_name"] for e in endpoints], "task TLS identity binding missing/wrong")
    checks = result.get("endpoints")
    need(isinstance(checks, list) and len(checks) == len(addresses) and
         {c.get("endpoint") for c in checks} == {"https://" + a for a in addresses} and
         all(c.get("eligible") is True and not c.get("error") for c in checks), "eligible endpoint probes incomplete")
    if mode == "ssh-forward" and task["phase"] != "baseline":
        observations = record["data_path_observations_before_timed_run"]
        by_name = {o["forward_name"]: o for o in observations}
        need(len(by_name) == len(observations) == len(topology["servers"]), "missing live SSH forward probes")
        for server in topology["servers"]:
            observed = by_name[server["forward"]["name"]]
            need(timestamp(observed["observed_at"]) <= start and
                 same_process(observed.get("pid_identity"), server["forward"]["pid_identity"]) and
                 same_process(observed.get("remote_server_process_identity"), server["remote_process_identity"]) and
                 equal(observed.get("ssh_control_peer"), server["ssh_control_peer"]) and
                 observed.get("origin_host_identity_sha256") == server["origin_host_identity_sha256"],
                 "forward was not probed live with matching remote provenance")
    requests = result.get("requests")
    need(isinstance(requests, list) and 1 <= len(requests) <= 392, "missing/excessive raw requests")
    uploads = downloads = data_bytes = actual_retries = 0
    chunks, manifest_peers, operations, failed = [], [], [], []
    for request in requests:
        operation = request.get("operation")
        need(operation in ("manifest", "object", "chunk", "query", "query-full"), "unknown executed operation")
        need(request.get("endpoint") in {"https://" + a for a in addresses}, "unregistered request endpoint")
        attempt = integer(request.get("attempt"), 1, 3)
        actual_retries += int(operation == "chunk" and attempt > 1)
        integer(request.get("elapsed_ns"), 1)
        need(timestamp(request.get("ended_at")) >= timestamp(request.get("started_at")), "request timing provenance missing")
        up = integer(request.get("request_body_bytes_read_by_transport"))
        down = integer(request.get("response_body_bytes_read"))
        uploads += up
        downloads += down
        if operation in ("object", "chunk", "query-full"):
            data_bytes += down
        if operation == "chunk":
            integer(request.get("chunk"), 0, 127)
            need(down <= CHUNK, "oversized chunk response")
            chunks.append(request)
        elif operation == "manifest":
            manifest_peers.append(request["endpoint"])
        else:
            operations.append(operation)
        successful = request.get("status") == 200 and not request.get("error")
        if request.get("status") == 200:
            need(request.get("tls_version") == 772 and request.get("certificate_verified") is True and
                 request.get("remote_address") in addresses, "successful response lacks verified TLS1.3/peer")
            need(request["endpoint"] == "https://" + request["remote_address"], "TLS peer differs from targeted origin")
            if "tls_server_name" in request:
                need(request["tls_server_name"] == registered_names[request["remote_address"]], "measured TLS identity differs from registered remote origin")
        if natural or control in ("checkpoint", "resume"):
            need(successful and attempt == 1 and integer(request.get("connection_acquisitions"), 1) == 1,
                 "failed/retried request in an unretried measurement")
            faults = json_object(request.get("server_declared_controlled_faults", "null"))
            need(not any(faults.get(k, 0) for k in ("delay_before_body_ns", "delay_per_write_ns", "drop_after_bytes", "drop_first_data_requests"))
                 and faults.get("corrupt_chunk") is None, "controlled/corrupt response in natural measurement")
        if not successful:
            failed.append(request)
    need(sorted(manifest_peers) == sorted("https://" + a for a in addresses), "discovery requests missing/duplicated")
    need(downloads <= SIZE * 3 + (2 << 20) and uploads <= 64 << 10, "body budget exceeded")
    counters = result["bytes"]
    need(integer(counters.get("response_body_bytes_read")) == downloads and
         integer(counters.get("request_body_bytes_read_by_transport")) == uploads and
         integer(result.get("data_response_body_bytes")) == data_bytes, "aggregate counters disagree with actual requests")
    need(counters.get("provenance") == BODY_PROVENANCE, "unknown application byte provenance")
    need(counters.get("tls_wire_bytes") is None and counters.get("ip_wire_bytes") is None,
         "application body counts cannot establish wire bytes")
    retries = integer(result.get("retries"), 0, 256)
    need(retries == actual_retries, "retry counter disagrees with requests")
    reacquisitions = integer(result.get("http_transport_connection_reacquisitions"), 0, 392)
    need(reacquisitions == sum(integer(r.get("connection_acquisitions"), 0) - 1
                              for r in requests if r.get("connection_acquisitions", 0) > 1),
         "connection reacquisition accounting mismatch")
    if natural or control in ("checkpoint", "resume"):
        need(retries == reacquisitions == 0, "retry/resend hidden inside a comparison sample")
    integer(result.get("peak_concurrent_chunk_requests"), 0, 4)
    integer(result.get("chunk_buffer_budget_bytes"), 0, 8 << 20)
    need(integer(result.get("resumed_chunks"), 0, 128) == (8 if resumed else 0), "unexpected warm/resumed cache")
    if task["hypothesis"] == "H2":
        need(not operations, "H2 used a different workload operation")
        good = [r for r in chunks if r.get("status") == 200 and not r.get("error")]
        count = 8 if checkpoint else 120 if resumed else 128
        need(len(good) == count and len({r["chunk"] for r in good}) == count and
             all(r["response_body_bytes_read"] == CHUNK for r in good), "missing/duplicate/short verified chunks")
        need(integer(result.get("newly_verified_chunks"), 0, 128) == count, "verified chunk count mismatch")
        if not checkpoint and not resumed:
            need({r["chunk"] for r in good} == set(range(128)), "full object chunks missing")
    else:
        expected_operation = "query" if task["hypothesis"] == "H3" and task["workload"] == "query" else "query-full" if task["hypothesis"] == "H3" else "object"
        need(not chunks and operations == [expected_operation], "wrong workload operation (full/query substitution)")
    minimum = 8 * CHUNK if checkpoint else SIZE - 8 * CHUNK if resumed else SIZE
    if not (task["hypothesis"] == "H3" and task["workload"] == "query"):
        need(data_bytes >= minimum and (not natural or data_bytes == SIZE), "object bytes were not actually transferred")
    else:
        need(data_bytes == 0 and 0 < downloads < SIZE, "H3 query is actually a full-object transfer")
    if control in ("drop", "timeout"):
        need(retries > 0 and failed, "recovery did not exercise a failed path and retry")
        if control == "drop":
            need(any(r.get("operation") == "chunk" and 0 < r["response_body_bytes_read"] < CHUNK and r.get("error") for r in failed),
                 "no actual mid-transfer partial chunk failure")
        else:
            need(any(re.search(r"deadline|timeout|timed out", r.get("error", ""), re.I) for r in failed),
                 "no observed deadline failure")
    return {"task_id": task["id"], "replicate": task["replicate"], "elapsed_ns": elapsed,
            "response_body_bytes": downloads, "request_body_bytes": uploads,
            "data_response_body_bytes": data_bytes, "retries": retries,
            "attempt_id": record["attempt_id"]}


def _receipt_timestamp(value):
    if type(value) in (int, float) and math.isfinite(value):
        return dt.datetime.fromtimestamp(value, dt.timezone.utc)
    return timestamp(value)


def _check_task_source_receipt(value, source):
    receipt = value.get("source_receipt")
    need(isinstance(receipt, dict), "task receipt source map missing")
    # The harness and module metadata are pinned independently; they are not Go inputs
    # in the recorded wave09 build map. Every lab/PKI Go file is required below.
    uncompiled = {"go.mod", "tools/reality/network.py"}
    for item in source["files"]:
        if item["path"] in uncompiled:
            continue
        need(receipt.get(item["path"]) == item["sha256"],
             "wave09 build/race receipt source mismatch: " + item["path"])
    need({"cmd/fabric-lab/main.go", "tools/reality/pki.go"} <= set(receipt),
         "wave09 build source map omitted lab or PKI entrypoint")
    need(any(path.startswith("internal/realitylab/") for path in receipt),
         "wave09 receipt omitted realitylab implementation")


def receipt_ok(value, inputs, source=None):
    # Accept either the comparator's explicit receipt schema or the native task
    # receipts, but verify the latter's real argv/results and per-file source map.
    if value.get("mode") == "build-lab":
        need(type(value.get("schema_version")) is int and value["schema_version"] == 1,
             "unrecognized wave09 build receipt")
        need(value.get("hostname") and source is not None, "wave09 build provenance missing")
        started, ended = _receipt_timestamp(value.get("started_at")), _receipt_timestamp(value.get("ended_at"))
        need(ended >= started, "wave09 build timestamps reversed")
        _check_task_source_receipt(value, source)
        results = value.get("results")
        need(isinstance(results, list), "wave09 build results missing")
        def successful_build(target):
            for item in results:
                argv = item.get("command") if isinstance(item, dict) else None
                if (type(item.get("code")) is int and item["code"] == 0 and isinstance(argv, list)
                        and "build" in argv and argv[-1] == target and all(isinstance(v, str) for v in argv)):
                    return item
            return None
        lab = successful_build("./cmd/fabric-lab")
        helper = successful_build("./tools/reality/pki.go")
        need(lab is not None and helper is not None, "wave09 lab/helper builds did not both pass")
        binary = value.get("binary")
        need(isinstance(binary, dict) and binary.get("sha256") == inputs["executable_sha256"],
             "wave09 binary hash differs from measured executable")
        need(sha256(inputs.get("pki_helper_sha256")), "wave09 PKI helper hash missing")
        return
    need(type(value.get("schema")) is int and value["schema"] == 1 and
         value.get("kind") == "fabric-reality-build", "unrecognized build receipt")
    for field in ("source_sha256", "executable_sha256", "pki_helper_sha256"):
        need(sha256(value.get(field)) == inputs[field], "build receipt does not bind measured " + field)
    need(value.get("hostname") and isinstance(value.get("command"), list) and value["command"] and
         all(isinstance(v, str) and v for v in value["command"]), "build execution provenance missing")
    need(timestamp(value.get("ended_at")) >= timestamp(value.get("started_at")), "build receipt timestamps missing/reversed")
    need(type(value["result"].get("code")) is int and value["result"]["code"] == 0, "build receipt failed")


def security_ok(value, source):
    if value.get("mode") in ("partition", "lab"):
        need(type(value.get("schema_version")) is int and value["schema_version"] == 1 and
             value.get("hostname") and isinstance(value.get("source_receipt"), dict),
             "wave09 race receipt provenance missing")
        _receipt_timestamp(value.get("started_at"))
        _check_task_source_receipt(value, source)
        results = value.get("results")
        need(isinstance(results, list), "wave09 race results missing")
        matching = []
        for item in results:
            argv = item.get("command") if isinstance(item, dict) else None
            if not isinstance(argv, list) or len(argv) < 6 or Path(argv[0]).name not in ("go", "go.exe") or argv[1] != "test":
                continue
            package = any(a == "./internal/realitylab" or a.endswith("/internal/realitylab") for a in argv[2:])
            uncached_race = "-race" in argv and ("-count=1" in argv or any(
                argv[i:i + 2] == ["-count", "1"] for i in range(len(argv) - 1)))
            if package and uncached_race:
                matching.append(item)
        need(len(matching) == 1, "wave09 receipt must contain one unfiltered realitylab race-test invocation")
        item = matching[0]
        argv, result = item["command"], item
        need(not any(a.split("=", 1)[0] in ("-run", "-skip", "-list", "-bench", "-c", "-short", "-args", "-exec", "-toolexec",
                                                   "-test.run", "-test.skip", "-test.list", "-test.bench", "-test.short") for a in argv),
             "filtered/compile-only wave09 race check cannot establish all gates")
        need(type(result.get("code")) is int and result["code"] == 0 and
             isinstance(result.get("stdout"), str) and isinstance(result.get("stderr"), str),
             "wave09 realitylab race check failed/missing output")
        need(re.search(r"(?m)^ok\s+\S*/internal/realitylab\s+[^\n]+$", result["stdout"]) and
             not re.search(r"FAIL|DATA RACE|\(cached\)|\[no tests to run\]", result["stdout"] + result["stderr"]),
             "wave09 realitylab package did not really pass")
        return
    argv = value.get("command")
    need(value.get("hostname") and value.get("started_at") is not None and isinstance(argv, list) and
         all(isinstance(a, str) for a in argv), "security execution provenance missing")
    need(len(argv) >= 5 and Path(argv[0]).name in ("go", "go.exe") and argv[1] == "test" and "-race" in argv and
         ("-count=1" in argv or any(argv[i:i + 2] == ["-count", "1"] for i in range(len(argv) - 1))),
         "security check must be uncached Go race tests")
    need(not any(a.split("=", 1)[0] in ("-run", "-skip", "-list", "-bench", "-c", "-short", "-args", "-exec", "-toolexec",
                                            "-test.run", "-test.skip", "-test.list", "-test.bench", "-test.short") for a in argv),
         "filtered/compile-only security check cannot establish all gates")
    timestamp(value["started_at"])
    need("./internal/realitylab" in argv or "./..." in argv, "security check did not cover hypothesis implementation")
    result = value["result"]
    need(type(result.get("code")) is int and result["code"] == 0 and
         isinstance(result.get("stdout"), str) and isinstance(result.get("stderr"), str), "security check failed/missing output")
    need(re.search(r"(?m)^ok\s+\S*/internal/realitylab\s+[^\n]+$", result["stdout"]) and
         not re.search(r"FAIL|DATA RACE|\(cached\)|\[no tests to run\]", result["stdout"] + result["stderr"]),
         "security package did not really pass")
    receipt = value.get("source_receipt")
    need(isinstance(receipt, dict), "security source receipt missing")
    for item in source["files"]:
        if item["path"] == "go.mod" or item["path"] == "tools/reality/network.py":
            continue
        need(receipt.get(item["path"]) == item["sha256"], "security check used unknown/stale source: " + item["path"])


def _safe_source_file_sha(relative):
    path = ROOT / relative
    info = path.lstat()
    need(stat.S_ISREG(info.st_mode) and not path.is_symlink() and info.st_size <= (8 << 20),
         "registered source is missing, linked or oversized: " + relative)
    return digest(path.read_bytes())


# Historical wave09 remains an exact, separate timing contract.
WAVE09_TIMING = {
    "setup_timeout_seconds": 15,
    "setup_timeout_scope": "TCP dial, TLS handshake, and response-header wait",
    "whole_http_exchange_body_timeout_seconds": 180,
    "body_timeout_scope": "complete request/response exchange including response body; compiled ClientConfig default",
    "cli_run_timeout_seconds": 180,
    "cli_run_timeout_scope": "per-hypothesis command context, including full response processing",
    "experiment_wall_deadline_seconds": 10800,
    "recovery_setup_timeout_seconds": 1,
    "recovery_server_delay_seconds": 3,
}
WAVE11_AMENDMENT_ID = "wave11-independent-discovery"
WAVE11_TIMING = {
    **{k: v for k, v in WAVE09_TIMING.items() if k != "recovery_setup_timeout_seconds"},
    "setup_timeout_scope": "TCP dial, TLS handshake, and response-header wait",
    "recovery_setup_timeout_seconds": 15,
    "recovery_request_timeout_seconds": 1,
    "recovery_body_timeout_seconds": 180,
    "recovery_setup_timeout_scope": "manifest discovery including TLS and metadata bodies",
    "recovery_request_timeout_scope": "data TCP dial, TLS handshake, and response-header wait",
}
CURRENT_AMENDMENT_ID = "chunk-attempt-budget-v1"
CURRENT_TIMING = {**WAVE11_TIMING,
    "chunk_attempt_timeout_seconds": 15,
    "chunk_attempt_timeout_scope": "total per H2 chunk attempt including connection setup and response body; not idle progress; shorter body/caller deadlines win",
}
WAVE11_SNAPSHOT_EXTRA = (
    "tools/reality/cohort.py", "tools/reality/cohort_current.py",
    "tools/reality/compare.py", "tools/reality/test_compare.py",
    "tools/reality/test_cohort_current.py", "tools/reality/task.py", "tools/reality/test_task.py",
    "reality/preregistered-architectures.json",
)
CURRENT_SNAPSHOT_EXTRA = (*WAVE11_SNAPSHOT_EXTRA, "tools/reality/test_network_setup_timeout.py")
CURRENT_PIN_FIELDS = {
    "base_preregistration_sha256", "source_inventory_sha256", "binary_source_files",
    "binary_source_sha256", "executable_sha256", "pki_helper_sha256",
    "build_receipt_sha256", "security_receipt_sha256", "driver_sha256",
    "comparator_sha256", "cohort_driver_sha256", "current_cohort_driver_sha256",
    "decision_rules_sha256", "snapshot_sha256",
}
CURRENT_AMENDMENT_FIELDS = {
    "schema_version", "kind", "amendment_id", "registered_at",
    "base_preregistration_sha256", "decision_rules", "cohort", "timing", "security",
    "pins", "network_scope", "previous_failed_cohort", "compiled_client_defaults", "snapshot",
}
CURRENT_NETWORK_SCOPE = {
    "data_transport": "ssh-forward",
    "tls": "verified TLS1.3 inside strict authorized SSH forwarding",
    "physical_path_independence": None, "wire_bytes": None,
    "ssh_overhead": "double encryption and forwarding overhead remain confounds",
}


def compiled_client_timeout_defaults(source, root=None, *, include_chunk=True):
    """Extract actual ClientConfig defaults from the build-pinned client.go.

    SetupTimeout's zero value inherits RequestTimeout; this is distinct from
    the recovery command's explicit 15s setup override and 1s request override.
    """
    name = "internal/realitylab/client.go"
    items = [f for f in source["files"] if f["path"] == name]
    need(len(items) == 1, "ClientConfig default source missing/duplicate")
    path = (ROOT if root is None else Path(root)) / name
    info = path.lstat()
    need(stat.S_ISREG(info.st_mode) and not path.is_symlink() and 0 < info.st_size <= (8 << 20),
         "ClientConfig default source linked/oversized")
    raw = path.read_bytes()
    need(len(raw) == info.st_size and digest(raw) == items[0]["sha256"], "ClientConfig default source changed from build inventory")
    text = raw.decode("utf-8")
    code = re.sub(r'/\*.*?\*/|//[^\n]*', lambda m: re.sub(r'[^\n]', ' ', m[0]), text, flags=re.S)
    defaults = {}
    for field in (("RequestTimeout", "BodyTimeout", "ChunkTimeout") if include_chunk else ("RequestTimeout", "BodyTimeout")):
        pattern = (r'if\s+(?P<var>[A-Za-z_]\w*)\.' + field + r'\s*==\s*0\s*\{\s*'
                   r'(?P=var)\.' + field + r'\s*=\s*(?P<expression>(?P<n>[1-9][0-9]*)\s*\*\s*time\.(?P<unit>Second|Minute))\s*;?\s*\}')
        matches = list(re.finditer(pattern, code))
        need(len(matches) == 1, "cannot establish unique compiled " + field + " default from frozen source")
        match = matches[0]
        defaults[field] = {"seconds": int(match["n"]) * (60 if match["unit"] == "Minute" else 1),
            "source_path": name, "source_sha256": items[0]["sha256"],
            "line": text.count("\n", 0, match.start("expression")) + 1,
            "expression": text[match.start("expression"):match.end("expression")]}
    setup = list(re.finditer(r'(?P<local>[A-Za-z_]\w*)\s*:=\s*(?P<cfg>[A-Za-z_]\w*)\.SetupTimeout\s*'
        r'if\s+(?P=local)\s*==\s*0\s*\{\s*(?P=local)\s*=\s*(?P<expression>(?P=cfg)\.RequestTimeout)\s*;?\s*\}', code))
    need(len(setup) == 1, "cannot establish zero SetupTimeout inheritance from frozen source")
    match = setup[0]
    defaults["SetupTimeout"] = {"configured_zero_seconds": 0, "inherits": "RequestTimeout",
        "effective_default_seconds": defaults["RequestTimeout"]["seconds"], "source_path": name,
        "source_sha256": items[0]["sha256"], "line": text.count("\n", 0, match.start("expression")) + 1,
        "expression": text[match.start("expression"):match.end("expression")]}
    if include_chunk:
        cli_name = "cmd/fabric-lab/main.go"
        cli_items = [f for f in source["files"] if f["path"] == cli_name]
        need(len(cli_items) == 1, "chunk CLI default source missing/duplicate")
        cli_path = (ROOT if root is None else Path(root)) / cli_name
        cli_info = cli_path.lstat()
        need(stat.S_ISREG(cli_info.st_mode) and not cli_path.is_symlink() and 0 < cli_info.st_size <= (8 << 20),
             "chunk CLI default source linked/oversized")
        cli_raw = cli_path.read_bytes()
        need(len(cli_raw) == cli_items[0]["bytes"] and digest(cli_raw) == cli_items[0]["sha256"],
             "chunk CLI source differs from frozen inventory")
        cli_code = re.sub(r'/\*.*?\*/|//[^\n]*', '', cli_raw.decode("utf-8"), flags=re.S)
        need(len(re.findall(r'chunkTimeout\s*:=\s*f\.Duration\(\s*"chunk-timeout"\s*,\s*15\s*\*\s*time\.Second\s*,', cli_code)) == 1 and
             len(re.findall(r'ChunkTimeout\s*:\s*\*chunkTimeout\b', cli_code)) == 1,
             "chunk CLI must default to 15s and pass the flag into ClientConfig")
        defaults["ChunkTimeoutCLI"] = {"seconds": 15, "source_path": cli_name, "source_sha256": cli_items[0]["sha256"]}
    return defaults


def _current_amendment_ok(value, report, prereg_checksum):
    need(set(value) == CURRENT_AMENDMENT_FIELDS, "unknown/missing wave11 amendment fields")
    pins = value.get("pins")
    need(isinstance(pins, dict) and set(pins) == CURRENT_PIN_FIELDS, "unknown/missing wave11 pin fields")
    need(pins["current_cohort_driver_sha256"] == _safe_source_file_sha("tools/reality/cohort_current.py") and
         pins["decision_rules_sha256"] == digest(canonical(RULES)), "wave11 driver/rules binding mismatch")
    chunk_budget = value["amendment_id"] == CURRENT_AMENDMENT_ID
    expected_defaults = compiled_client_timeout_defaults(report["source"], include_chunk=chunk_budget)
    need(equal(value.get("compiled_client_defaults"), expected_defaults) and
         expected_defaults["SetupTimeout"]["configured_zero_seconds"] == 0 and
         expected_defaults["SetupTimeout"]["inherits"] == "RequestTimeout" and
         expected_defaults["SetupTimeout"]["effective_default_seconds"] == 15 and
         expected_defaults["RequestTimeout"]["seconds"] == 15 and expected_defaults["BodyTimeout"]["seconds"] == 180,
         "wave11 compiled setup/data defaults are missing, stale or unsupported")
    if chunk_budget:
        need(expected_defaults["ChunkTimeout"]["seconds"] == 15 and expected_defaults["ChunkTimeoutCLI"]["seconds"] == 15,
             "compiled chunk-attempt/CLI default differs from 15s")
    snapshot = value.get("snapshot")
    need(isinstance(snapshot, dict) and set(snapshot) == {"path", "files", "sha256"} and
         isinstance(snapshot["path"], str) and bool(snapshot["path"]), "wave11 frozen snapshot receipt missing")
    files = snapshot["files"]
    need(isinstance(files, list) and all(isinstance(f, dict) and set(f) == {"path", "bytes", "sha256"} for f in files),
         "unknown/missing wave11 snapshot file fields")
    need(files == sorted(files, key=lambda f: f["path"]) and len({f["path"] for f in files}) == len(files),
         "wave11 snapshot inventory is not canonical/unique")
    by_path = {f["path"]: f for f in files}
    source_by_path = {f["path"]: f for f in report["source"]["files"]}
    need(set(by_path) == set(source_by_path) | set(CURRENT_SNAPSHOT_EXTRA if chunk_budget else WAVE11_SNAPSHOT_EXTRA), "wave11 frozen snapshot coverage mismatch")
    for name, entry in by_path.items():
        integer(entry["bytes"], 1, 8 << 20); sha256(entry["sha256"])
        if name in source_by_path:
            need(equal(entry, source_by_path[name]), "wave11 snapshot/source inventory mismatch: " + name)
        else:
            need(entry["sha256"] == _safe_source_file_sha(name), "wave11 frozen code/preregistration changed: " + name)
    need(by_path["reality/preregistered-architectures.json"]["sha256"] == prereg_checksum and
         digest(canonical(files)) == snapshot["sha256"] == pins["snapshot_sha256"], "wave11 snapshot aggregate/base mismatch")
    need(equal(value.get("network_scope"), CURRENT_NETWORK_SCOPE) and
         equal(value.get("previous_failed_cohort"), {"mutable": False, "reused": False}), "wave11 changed network scope or reused old evidence")
    security = value.get("security")
    need(isinstance(security, dict) and set(security) == {"race_receipt_sha256", "command", "required_result"} and
         security["race_receipt_sha256"] == pins["security_receipt_sha256"] and
         security["required_result"] == "uncached unfiltered Go race run; internal/realitylab including deadline properties passed" and
         isinstance(security["command"], list) and security["command"], "wave11 race registration missing/changed")
    compiled = sorted((f for f in report["source"]["files"] if f["path"] not in ("go.mod", "tools/reality/network.py")), key=lambda f: f["path"])
    need(equal(pins["binary_source_files"], compiled), "wave11 compiled source inventory is incomplete")


def timing_amendment_ok(value, checksum, report, plan, prereg_checksum, build_checksum, security_checksum):
    need(type(value.get("schema_version")) is int and value["schema_version"] == 1 and
         value.get("kind") == "fabric-architecture-timing-amendment" and
         value.get("amendment_id") in ("wave09-deadline-split", WAVE11_AMENDMENT_ID, CURRENT_AMENDMENT_ID), "unrecognized timing amendment")
    current = value["amendment_id"] in (WAVE11_AMENDMENT_ID, CURRENT_AMENDMENT_ID)
    chunk_budget = value["amendment_id"] == CURRENT_AMENDMENT_ID
    registered = timestamp(value.get("registered_at"))
    need(registered <= timestamp(report.get("started_at")) <= timestamp(plan.get("registered_at")),
         "timing amendment was registered after experiment start/plan")
    need(checksum == report.get("timing_amendment_sha256") == report.get("inputs", {}).get("timing_amendment_sha256"),
         "timing amendment file/report/input hash mismatch")
    need(value.get("base_preregistration_sha256") == prereg_checksum and
         equal(value.get("decision_rules"), RULES), "timing amendment changed base registration or winner rules")
    cohort = value.get("cohort")
    need(equal(cohort, {"phases": ["network", "baseline", "recovery"], "natural_and_baseline_tasks": 60,
         "recovery_tasks": 4, "replicates_per_condition": 5, "dataset_bytes": SIZE, "seed": SEED}),
         "timing amendment changed the registered task cohort")
    timing = value.get("timing")
    need(equal(timing, CURRENT_TIMING if chunk_budget else (WAVE11_TIMING if current else WAVE09_TIMING)),
         "timing amendment has unexpected timeout ownership/budget")
    need(report.get("data_transport") == "ssh-forward" and report.get("inputs", {}).get("request_timeout_seconds") == 15 and
         report.get("inputs", {}).get("run_timeout_seconds") == 180 and
         report.get("inputs", {}).get("timing_policy", {}).get("experiment_wall_deadline_seconds") == 10800,
         "report did not use the amended bounded timing configuration")
    pins = value.get("pins")
    need(isinstance(pins, dict) and pins.get("base_preregistration_sha256") == prereg_checksum and
         pins.get("source_inventory_sha256") == report.get("source", {}).get("sha256") and
         pins.get("executable_sha256") == report.get("inputs", {}).get("executable_sha256") and
         pins.get("pki_helper_sha256") == report.get("inputs", {}).get("pki_helper_sha256") and
         pins.get("build_receipt_sha256") == build_checksum and
         pins.get("security_receipt_sha256") == security_checksum,
         "timing amendment does not pin this source/binary/build/race cohort")
    files = pins.get("binary_source_files")
    need(isinstance(files, list) and files, "binary source SHA list missing")
    source_by_path = {item["path"]: item for item in report["source"]["files"]}
    need(files == sorted(files, key=lambda item: item["path"]), "binary source SHA list is not canonical")
    for item in files:
        need(isinstance(item, dict) and set(item) == {"path", "bytes", "sha256"} and
             item["path"] in source_by_path and item["path"] not in ("go.mod", "tools/reality/network.py") and
             equal(item, source_by_path[item["path"]]), "binary source list differs from measured source inventory")
    need(pins.get("binary_source_sha256") == digest(canonical(files)), "compiled Go source aggregate SHA mismatch")
    need(pins.get("driver_sha256") == _safe_source_file_sha("tools/reality/network.py") and
         pins.get("comparator_sha256") == _safe_source_file_sha("tools/reality/compare.py") and
         pins.get("cohort_driver_sha256") == _safe_source_file_sha("tools/reality/cohort.py"),
         "registered experiment code SHA changed")
    need(report.get("inputs", {}).get("timing_policy") == timing, "timing policy absent from preregistered task fingerprint")
    if chunk_budget:
        need(type(report["inputs"].get("chunk_timeout_seconds")) is int and report["inputs"]["chunk_timeout_seconds"] == 15,
             "explicit chunk budget absent/changed in task input fingerprint")
    if current:
        _current_amendment_ok(value, report, prereg_checksum)


def check_chunk_command(record, task, seconds):
    """Bind current task timing to the captured argv and observed /proc command."""
    need(type(seconds) is int and seconds == 15, "current cohort requires total chunk-attempt15")
    timing = {"request_timeout": "1s" if task.get("control") == "timeout" else "15s", "chunk_timeout": "15s"}
    if task.get("control") == "timeout":
        timing["setup_timeout"] = "15s"
    need(equal(record.get("client_timeout_spec"), timing) and
         record.get("client_timeout_sha256") == digest(canonical(timing)), "task timeout fingerprint differs from registration")
    raw = record["raw"]
    spec, command = raw.get("spec"), raw.get("command")
    need(isinstance(spec, dict) and all(spec.get(k) == v for k, v in timing.items()) and
         ("setup_timeout" in spec) == ("setup_timeout" in timing), "captured task timing differs from registration")
    need(isinstance(command, dict), "captured client command missing")
    argv = command.get("argv")
    need(isinstance(argv, list) and len(argv) >= 2 and Path(argv[0]).name == "fabric-lab" and argv[1] == "run" and
         all(isinstance(a, str) and a and "\0" not in a for a in argv), "invalid captured client argv")
    checksum = digest(b"\0".join(a.encode("utf-8") for a in argv) + b"\0")
    need(command.get("sha256") == checksum == raw["pid"].get("command_sha256"),
         "captured argv differs from observed client command")
    for flag, value in (("--chunk-timeout", "15s"), ("--request-timeout", timing["request_timeout"]),
                        ("--run-timeout", "180s"), ("--attempts", "3"), ("--concurrency", "4"),
                        ("--hypothesis", task["hypothesis"]), ("--workload", task["workload"]), ("--seed", str(task["seed"]))):
        positions = [i for i, a in enumerate(argv) if a == flag or a.startswith(flag + "=")]
        need(len(positions) == 1 and argv[positions[0]:positions[0] + 2] == [flag, value],
             "missing/changed/duplicate client flag: " + flag)
    setup_positions = [i for i, a in enumerate(argv) if a == "--setup-timeout" or a.startswith("--setup-timeout=")]
    need((len(setup_positions) == 1 and argv[setup_positions[0]:setup_positions[0] + 2] == ["--setup-timeout", "15s"])
         if "setup_timeout" in timing else not setup_positions, "changed discovery timeout override")


def median5(samples, field):
    need(len(samples) == 5 and {integer(s["replicate"], 1, 5) for s in samples} == set(range(1, 6)),
         "five distinct replicates required")
    return sorted(integer(s[field], 1) for s in samples)[2]


def threshold_decision(h1_full, h2_full, h1_query, h3_query):
    """Pure arithmetic; callers must separately establish all evidence gates."""
    h1_ns, h2_ns = median5(h1_full, "elapsed_ns"), median5(h2_full, "elapsed_ns")
    local_ns, h3_ns = median5(h1_query, "elapsed_ns"), median5(h3_query, "elapsed_ns")
    def body_pairs(candidate, baseline, numerator):
        left, right = ({s["replicate"]: s for s in values} for values in (candidate, baseline))
        return all(integer(left[r]["response_body_bytes"], 1) * 100 <=
                   numerator * integer(right[r]["response_body_bytes"], 1) for r in range(1, 6))
    h2_time, h2_body = h2_ns * 100 <= 87 * h1_ns, body_pairs(h2_full, h1_full, 110)
    h3_time, h3_body = h3_ns <= local_ns, body_pairs(h3_query, h1_query, 10)
    return {"H2": {"duration_pass": h2_time, "body_pass": h2_body, "thresholds_pass": h2_time and h2_body,
                   "median_elapsed_ns": h2_ns, "H1_median_elapsed_ns": h1_ns},
            "H3": {"duration_pass": h3_time, "body_pass": h3_body, "thresholds_pass": h3_time and h3_body,
                   "median_elapsed_ns": h3_ns, "local_pipeline_median_elapsed_ns": local_ns}}


def _compare(report_file, preregistered=None, *, security_report=None, build_receipt=None, timing_amendment=None):
    output = {"schema_version": 1, "status": "blocked", "default": "H1", "preserve_H1": True,
              "selected": {"full": "H1", "query": "H1"}, "winners": [], "H1_verified": False,
              "gates": {g: False for g in GATES}, "errors": [], "cohorts": [], "decisions": [],
              "scope": {"bytes": "HEAD requester application response bodies including metadata; uploads separately recorded; not wire/SSH/operator-last-mile bytes",
                        "query_baseline": "same-topology H1 full-fetch plus local query inside timed Run; independent reference setup excluded",
                        "physical_path_independence": None, "production_integration": False}}
    errors = output["errors"]
    def check(gate, function):
        try:
            result = function()
            output["gates"][gate] = True
            return result
        except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError, RecursionError) as exc:
            errors.append({"gate": gate, "reason": str(exc) or type(exc).__name__})
            return None
    prereg = Path(preregistered) if preregistered is not None else ROOT / "reality/preregistered-architectures.json"
    def load_prereg():
        value, checksum = read_json(prereg)
        preregistration(value)
        output["preregistration_sha256"] = checksum
    check("preregistration", load_prereg)
    report_file = Path(report_file)
    base = report_file.parent
    def load_report():
        report, checksum = read_json(report_file)
        output["report_sha256"] = checksum
        need(type(report.get("version")) is int and report["version"] == 1 and report.get("mode") == MODE, "unrecognized report producer/schema")
        need(report.get("data_transport") in ("direct", "ssh-forward"), "missing/unknown data transport")
        need(report.get("status") == "complete" and report.get("all_preregistered_tasks_passed") is True and
             report.get("complete_comparison_cohorts") is True and report.get("cleanup_complete_for_current_stages") is True,
             "report incomplete/failed/cleanup pending")
        need(report.get("errors") == [] and report.get("failed_attempts") == [] and
             report.get("missing_completed_task_ids") == [], "report contains failed/missing attempts")
        timestamp(report.get("started_at")); timestamp(report.get("ended_at"))
        return report
    report = check("report", load_report)
    if report is None:
        output["errors"] = sorted(errors, key=canonical)
        return output
    inputs = report["inputs"] if isinstance(report.get("inputs"), dict) else {}
    def load_plan():
        plan, checksum = read_json(base / "plan.json")
        need(checksum == report.get("preregistration_sha256"), "task plan checksum mismatch")
        phases = inputs.get("phases")
        need(isinstance(phases, list) and len(phases) == 3 and set(phases) == {"network", "baseline", "recovery"}, "network/baseline/recovery phases all required")
        need(type(inputs.get("reps")) is int and inputs["reps"] == 5 and inputs.get("seed") == SEED and
             inputs.get("data_transport") == report["data_transport"], "wrong replicate/seed/transport inputs")
        need(plan.get("input_fingerprint") == digest(canonical(inputs)) and type(plan.get("version")) is int and plan["version"] == 1 and
             plan.get("replicates_per_condition") == 5 and plan.get("seed") == SEED and
             plan.get("data_transport") == report["data_transport"], "plan/input binding mismatch")
        tasks = planned_tasks(phases)
        need(equal(plan.get("tasks"), tasks), "missing/modified/reordered preregistered tasks")
        timestamp(plan.get("registered_at"))
        return plan, {t["id"]: t for t in tasks + recovery_tasks()}
    planned = check("plan", load_plan)
    def check_oracle():
        expected = oracle()
        dataset = report["dataset"]
        need(dataset.get("bytes") == SIZE and dataset.get("seed") == SEED and dataset.get("sha256") == expected["sha256"] and
             inputs.get("dataset_sha256") == expected["sha256"], "wrong prescribed high-entropy dataset")
        need(equal(dataset.get("manifest"), expected["manifest"]), "dataset manifest differs from independent oracle")
        supplied = dataset["query_oracle"]
        need(equal({"value": supplied.get("value"), "digest": supplied.get("digest")}, expected["query"]), "query oracle corrupted")
        return expected
    expected = check("oracle", check_oracle)
    def provenance():
        source = report["source"]
        need(digest(canonical(source["files"])) == sha256(source.get("sha256")) == inputs.get("source_sha256"), "source inventory hash mismatch")
        names = set()
        for item in source["files"]:
            name = item["path"]
            need(isinstance(name, str) and name not in names and not PurePosixPath(name).is_absolute() and
                 ".." not in PurePosixPath(name).parts and "\\" not in name, "source inventory path/duplicate")
            names.add(name); integer(item.get("bytes"), 1, 8 << 20); sha256(item.get("sha256"))
        need({"go.mod", "cmd/fabric-lab/main.go", "tools/reality/network.py", "tools/reality/pki.go",
              "internal/realitylab/run.go", "internal/realitylab/security.go", "internal/realitylab/realitylab_test.go"} <= names,
             "incomplete source inventory/security test binding")
        need(report["executable"].get("sha256") == sha256(inputs.get("executable_sha256")), "executable hash mismatch")
        sha256(inputs.get("pki_helper_sha256"))
        need(build_receipt is not None, "source/binary correspondence unknown: build receipt required")
        receipt, checksum = read_json(build_receipt)
        receipt_ok(receipt, inputs, report["source"])
        output["build_receipt_sha256"] = checksum
    check("provenance", provenance)
    def check_security():
        need(security_report is not None, "security receipt missing; verified TLS requests alone are not negative security tests")
        security, checksum = read_json(security_report)
        security_ok(security, report["source"])
        output["security_report_sha256"] = checksum
    check("security", check_security)
    if planned is None or expected is None:
        output["errors"] = sorted(errors, key=canonical)
        return output
    plan, tasks = planned
    if report.get("timing_amendment_sha256") is not None or timing_amendment is not None or "chunk_timeout_seconds" in inputs:
        output["gates"]["timing_amendment"] = False
        def check_timing_amendment():
            need(timing_amendment is not None, "report declares a timing amendment but its sidecar was not supplied")
            amendment, checksum = read_json(timing_amendment)
            need("preregistration_sha256" in output, "base preregistration did not validate")
            timing_amendment_ok(amendment, checksum, report, plan, output["preregistration_sha256"],
                                output.get("build_receipt_sha256"), output.get("security_report_sha256"))
            if amendment.get("amendment_id") in (WAVE11_AMENDMENT_ID, CURRENT_AMENDMENT_ID):
                current_build, _ = read_json(build_receipt)
                current_race, _ = read_json(security_report)
                need(current_build.get("mode") == "build-lab" and current_race.get("mode") == "lab" and
                     current_build.get("pki_helper", {}).get("sha256") == inputs["pki_helper_sha256"],
                     "wave11 requires native lab/build receipts and measured PKI output hash")
                for receipt in (current_build, current_race):
                    need(type(receipt.get("exit_code")) is int and receipt["exit_code"] == 0 and not receipt.get("exception"),
                         "wave11 native receipt failed/incomplete")
                    for file in report["source"]["files"]:
                        if file["path"] != "tools/reality/network.py":
                            need(receipt["source_receipt"].get(file["path"]) == file["sha256"], "wave11 native source map mismatch")
                registered_command = amendment["security"]["command"]
                need(sum(item.get("command") == registered_command and type(item.get("code")) is int and item["code"] == 0
                         for item in current_race["results"]) == 1, "wave11 registered race argv differs from actual receipt")

            output["timing_amendment_sha256"] = checksum
        check("timing_amendment", check_timing_amendment)
    records, groups, topologies, scopes = {}, {}, {}, {}
    raw_errors = []
    for topology in report.get("topologies", []):
        try:
            scope = check_topology(topology, report)
            key = topology["id"]
            need(key not in topologies, "duplicate topology ID")
            topologies[key], scopes[key] = topology, scope
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            raw_errors.append("topology: " + str(exc))
    entries, seen_ids, seen_files, seen_attempts = report.get("results"), set(), set(), set()
    if not isinstance(entries, list):
        raw_errors.append("raw task index missing")
        entries = []
    for entry in entries:
        task_id = entry.get("task_id", "unknown") if isinstance(entry, dict) else "unknown"
        try:
            need(isinstance(entry, dict) and task_id in tasks, "unrecognized raw task")
            need(task_id not in seen_ids, "retried/duplicate measured task")
            seen_ids.add(task_id)
            relative = entry["file"]
            need(isinstance(relative, str) and re.fullmatch(r"tasks/[a-zA-Z0-9_-]+\.json", relative), "raw task path escaped tasks directory")
            need(relative not in seen_files, "duplicate raw task file")
            seen_files.add(relative)
            task_file = base / relative
            need(task_file.parent.resolve() == (base / "tasks").resolve() and not (base / "tasks").is_symlink(), "linked raw task directory")
            record, checksum = read_json(task_file, MAX_TASK)
            need(checksum == sha256(entry.get("sha256")), "raw task checksum mismatch")
            need(entry.get("passed") is True and entry.get("attempt_id") == record.get("attempt_id") and
                 entry.get("topology_id") == record.get("topology_id"), "raw task index differs from record")
            need(record["attempt_id"] not in seen_attempts, "process attempt reused across samples")
            seen_attempts.add(record["attempt_id"])
            topology = topologies[record["topology_id"]]
            task = tasks[task_id]
            need(topology["phase"] == task["phase"], "task was measured in wrong topology phase")
            need(timestamp(record["orchestrator_started_at"]) >= timestamp(plan["registered_at"]), "task predates preregistration")
            if "chunk_timeout_seconds" in inputs:
                check_chunk_command(record, task, inputs.get("chunk_timeout_seconds"))
            sample = check_raw(record, task, topology, expected)
            sample["raw_task_sha256"] = checksum
            records[task_id] = record
            if task["phase"] != "recovery":
                key = (record["topology_id"], task["phase"], task["workload"], task["hypothesis"])
                groups.setdefault(key, []).append(sample)
        except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError) as exc:
            raw_errors.append(str(task_id) + ": " + str(exc))
    try:
        disk_files = {"tasks/" + p.name for p in (base / "tasks").iterdir() if p.name.endswith(".json")}
        need(disk_files == seen_files, "unindexed/missing raw task files (possible hidden retry)")
    except (OSError, ValueError) as exc:
        raw_errors.append(str(exc))
    if set(records) != set(tasks):
        raw_errors.append("missing valid tasks: " + ",".join(sorted(set(tasks) - set(records))))
    output["gates"]["raw_measurements"] = not raw_errors
    errors.extend({"gate": "raw_measurements", "reason": error} for error in sorted(set(raw_errors)))
    for key, samples in sorted(groups.items()):
        samples.sort(key=lambda s: s["replicate"])
        output["cohorts"].append({"topology_id": key[0], "phase": key[1], "workload": key[2],
                                  "hypothesis": key[3], "scope": scopes[key[0]], "samples": samples,
                                  "complete_five_replicates": len(samples) == 5 and {s["replicate"] for s in samples} == set(range(1, 6))})
    def replicate_gate():
        need(len(groups) == 12, "all 12 network/local condition cohorts required")
        for samples in groups.values():
            median5(samples, "elapsed_ns")
        for phase in ("network", "baseline"):
            ids = {key[0] for key in groups if key[1] == phase}
            need(len(ids) == 1, "replicates span changed/multiple topologies")
            topology_id = next(iter(ids))
            def cohort(workload, hypothesis):
                return groups[(topology_id, phase, workload, hypothesis)]
            decision = threshold_decision(cohort("full", "H1"), cohort("full", "H2"),
                                          cohort("query", "H1"), cohort("query", "H3"))
            output["decisions"].append({"phase": phase, "topology_id": topology_id,
                                        "scope": scopes[topology_id], "hypotheses": decision})
    check("replicates", replicate_gate)
    def recovery_gate():
        need(all(t["id"] in records for t in recovery_tasks()), "all four real recovery controls required")
        before, after = records["recovery-checkpoint-H2"], records["recovery-resume-H2"]
        need(before.get("cache_name") and before["cache_name"] == after.get("cache_name") and
             before["topology_id"] == after["topology_id"], "resume did not use checkpoint cache/topology")
        before_chunks = {r["chunk"] for r in before["result"]["requests"] if r["operation"] == "chunk"}
        after_chunks = {r["chunk"] for r in after["result"]["requests"] if r["operation"] == "chunk"}
        need(not (before_chunks & after_chunks) and before_chunks | after_chunks == set(range(128)), "checkpoint/resume chunk coverage wrong")
        need(timestamp(after["orchestrator_started_at"]) >= timestamp(before["orchestrator_ended_at"]), "resume predates checkpoint")
        for control in ("drop", "timeout"):
            record = records["recovery-" + control + "-H2"]
            faults = topologies[record["topology_id"]]["controlled_faults"]
            need(equal(faults, {"drop_bytes": 32768, "drop_first": 128} if control == "drop" else {"delay": "3s"}),
                 "wrong controlled recovery workload")
    check("recovery", recovery_gate)
    admissible = all(output["gates"].values())
    output["H1_verified"] = admissible
    if admissible:
        output["status"] = "no_winner"
        network = next(d for d in output["decisions"] if d["phase"] == "network")
        for hypothesis, workload in (("H2", "full"), ("H3", "query")):
            if network["hypotheses"][hypothesis]["thresholds_pass"]:
                output["winners"].append(hypothesis)
                output["selected"][workload] = hypothesis
        if output["winners"]:
            output["status"] = "eligible"
    output["errors"] = sorted(errors, key=canonical)
    return output


def compare(report_file, preregistered=None, *, security_report=None, build_receipt=None, timing_amendment=None):
    """Return a conservative decision even when nested public data is malformed."""
    try:
        return _compare(report_file, preregistered, security_report=security_report, build_receipt=build_receipt,
                        timing_amendment=timing_amendment)
    except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError, OverflowError, RecursionError) as exc:
        return {"schema_version": 1, "status": "blocked", "default": "H1", "preserve_H1": True,
                "selected": {"full": "H1", "query": "H1"}, "winners": [], "H1_verified": False,
                "gates": {gate: False for gate in GATES}, "cohorts": [], "decisions": [],
                "errors": [{"gate": "input", "reason": str(exc) or type(exc).__name__}]}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("report", help="public network.py report.json, with plan.json and tasks siblings")
    parser.add_argument("--preregistered", default=str(ROOT / "reality/preregistered-architectures.json"))
    parser.add_argument("--security-report", help="full source-bound check.py lab race-test receipt")
    parser.add_argument("--build-receipt", help="trusted source/binary/helper SHA256 build receipt described above")
    parser.add_argument("--timing-amendment", help="source/build-bound preregistered timing sidecar for amended cohorts")
    args = parser.parse_args(argv)
    try:
        result = compare(args.report, args.preregistered, security_report=args.security_report,
                         build_receipt=args.build_receipt, timing_amendment=args.timing_amendment)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError, RecursionError) as exc:
        result = {"schema_version": 1, "status": "blocked", "default": "H1", "preserve_H1": True,
                  "selected": {"full": "H1", "query": "H1"}, "winners": [], "H1_verified": False,
                  "errors": [{"gate": "input", "reason": str(exc) or type(exc).__name__}]}
    print(canonical(result).decode())
    return 1 if result["status"] == "blocked" else 0


if __name__ == "__main__":
    sys.exit(main())
