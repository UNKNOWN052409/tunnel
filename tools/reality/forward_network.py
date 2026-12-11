#!/usr/bin/env python3
"""External VPS fabric CLI benchmark; execute only on HEAD through ms-offload.

Uses prebuilt .reality-input/bin/fabric and fabric-pki; never invokes Go or a shell.
Requires Python 3.10+, Linux /proc, authorized registries and strict SSH :2222.
PKI helper protocol is pki.go version 1 with explicit per-host client_auth support;
only the head leaf requests clientAuth. A verified-build fabric SHA256 is required.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import hashlib
import inspect
import ipaddress
import json
import math
import os
from pathlib import Path
import random
import re
import resource
import selectors
import shlex
import shutil
import signal
import socket
import ssl
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parent))
import network as hubble

VERSION = 1
SIZES = (1024, 1048576)
REPS = 5
WATCHDOG_SECONDS = 1200
MAX_LOG = 4 << 20
MAX_BINARY = 128 << 20
MAX_QUEUE = 65536
MAX_CONNECTIONS = 2
COUNTERS = ("accepted_streams", "rejected_streams", "active_streams", "completed_streams",
            "failed_streams", "active_sessions", "rejected_sessions", "dial_attempts",
            "dial_failures", "authenticated_sessions", "session_reconnects",
            "bytes_to_upstream", "bytes_from_upstream")
MONOTONIC = tuple(k for k in COUNTERS if k not in ("active_streams", "active_sessions"))
CANCEL = threading.Event()


class Failure(RuntimeError):
    """Only fixed codes, never subprocess stderr or credentials, enter reports."""


def require(condition, code):
    if not condition:
        raise Failure(code)


def utc():
    return hubble.utc()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def endpoint(ip, port, *, zero=False):
    address = ipaddress.ip_address(ip)
    require(not address.is_unspecified and not address.is_multicast, "endpoint_not_unicast")
    require(type(port) is int and (0 if zero else 1) <= port <= 65535, "endpoint_port_bounds")
    return ("[" + str(address) + "]" if address.version == 6 else str(address)) + ":" + str(port)


def split_endpoint(value):
    require(isinstance(value, str) and len(value) <= 128, "endpoint_format")
    if value.startswith("["):
        host, sep, port = value[1:].partition("]:")
    else:
        host, sep, port = value.rpartition(":")
    require(bool(sep) and port.isascii() and port.isdigit(), "endpoint_format")
    normalized = str(ipaddress.ip_address(host))
    endpoint(normalized, int(port))
    return normalized, int(port)


def owned(root, owner):
    return hubble.owned_root(root, owner)


def private_file(file, *, executable=False, limit=MAX_BINARY):
    file = Path(file)
    info = file.lstat()
    require(stat.S_ISREG(info.st_mode) and not file.is_symlink() and 0 < info.st_size <= limit,
            "input_not_bounded_regular_file")
    require(info.st_uid == os.getuid(), "input_owner_mismatch")
    if executable:
        require(os.access(file, os.X_OK), "input_not_executable")
    else:
        require(stat.S_IMODE(info.st_mode) == 0o600, "credential_mode_not_0600")
    return file


def freeze(source, target, mode=0o700):
    source, target = Path(source), Path(target)
    info = source.lstat()
    require(stat.S_ISREG(info.st_mode) and not source.is_symlink() and 0 < info.st_size <= MAX_BINARY, "snapshot_input_bounds")
    if mode == 0o700:
        private_file(source, executable=True)
    expected = hubble.file_sha(source)
    with source.open("rb") as src, target.open("xb") as dst:
        shutil.copyfileobj(src, dst, 1 << 20)
        dst.flush()
        os.fsync(dst.fileno())
    os.chmod(target, mode)
    require(hubble.file_sha(target) == expected, "input_changed_during_snapshot")
    return expected


def summary(samples):
    values = sorted(samples)
    if not values:
        return {"n": 0, "p50_seconds": None, "p95_seconds": None, "p99_seconds": None}
    require(all(math.isfinite(v) and v >= 0 for v in values), "invalid_timing_sample")
    return {"n": len(values), **{
        "p%d_seconds" % int(p * 100): values[max(0, math.ceil(p * len(values)) - 1)]
        for p in (.50, .95, .99)},
        "method": "nearest rank on observed complete round trips; with n=5 p95=p99=maximum",
        "population_tail_estimate": False}


def plan(seed):
    rng = random.Random(seed)
    rows = []
    for size in SIZES:
        for rep in range(REPS):
            payload_seed = rng.getrandbits(64)
            routes = ["direct", "forward"]
            rng.shuffle(routes)
            for route in routes:
                rows.append({"id": "%s-%d-%d" % (route, size, rep + 1), "route": route,
                             "payload_bytes": size, "replicate": rep + 1, "payload_seed": payload_seed})
    return rows


def payload(size, seed):
    require(type(size) is int and 0 < size <= (1 << 20), "payload_bounds")
    return random.Random(seed).randbytes(size)


def integrity(sent, received, expected, sent_sha, received_sha, expected_sha, eof):
    return bool(eof and sent == received == expected and sent_sha == received_sha == expected_sha)


def exchange(address, data, timeout, stop=CANCEL):
    """One TCP stream, no retry. Count successful send()/recv() bytes until EOF."""
    started_at = utc()
    started = time.perf_counter_ns()
    deadline = time.monotonic() + timeout
    sent = received = 0
    tx, rx = hashlib.sha256(), hashlib.sha256()
    eof = half_closed = False
    error = None
    observed = {}
    sock = None
    try:
        require(not stop.is_set(), "cancelled")
        sock = socket.create_connection(address, timeout=min(timeout, 5))
        observed = {"local_socket": list(sock.getsockname()), "peer_socket": list(sock.getpeername())}
        sock.setblocking(False)
        with selectors.DefaultSelector() as poll:
            poll.register(sock, selectors.EVENT_READ | selectors.EVENT_WRITE)
            while not eof:
                if stop.is_set():
                    raise Failure("cancelled")
                if time.monotonic() >= deadline:
                    raise TimeoutError()
                if sent == len(data) and not half_closed:
                    sock.shutdown(socket.SHUT_WR)
                    half_closed = True
                    poll.modify(sock, selectors.EVENT_READ)
                for _, mask in poll.select(min(.2, max(0, deadline - time.monotonic()))):
                    if mask & selectors.EVENT_WRITE and sent < len(data):
                        try:
                            n = sock.send(memoryview(data)[sent:sent + MAX_QUEUE])
                            require(n > 0, "zero_byte_send")
                            tx.update(data[sent:sent + n])
                            sent += n
                        except BlockingIOError:
                            pass
                    if mask & selectors.EVENT_READ:
                        try:
                            part = sock.recv(MAX_QUEUE)
                        except BlockingIOError:
                            continue
                        if not part:
                            eof = True
                            break
                        received += len(part)
                        rx.update(part)
                        require(received <= len(data), "extra_reply_bytes")
    except (OSError, Failure) as exc:
        error = str(exc) if isinstance(exc, Failure) else type(exc).__name__
    finally:
        if sock is not None:
            sock.close()
    elapsed = (time.perf_counter_ns() - started) / 1e9
    expected_sha = digest(data)
    ok = error is None and integrity(sent, received, len(data), tx.hexdigest(), rx.hexdigest(), expected_sha, eof)
    if not ok and error is None:
        error = "payload_or_eof_mismatch"
    return {"started_at": started_at, "status": "ok" if ok else "failed", "error_code": error,
            "sent_bytes": sent, "received_bytes": received, "expected_bytes": len(data),
            "sent_sha256": tx.hexdigest(), "received_sha256": rx.hexdigest(), "expected_sha256": expected_sha,
            "eof_observed": eof, "write_half_closed": half_closed, "roundtrip_seconds": elapsed,
            "timing_scope": "TCP connect through full-duplex transfer, write half-close and reply EOF; includes incremental hashing; excludes payload generation and final hash comparison",
            "byte_provenance": "successful Python socket.send/recv return counts; application bytes, not wire bytes",
            "attempts": 1, **observed}


def prefix_stream(address, data, timeout):
    sock = socket.create_connection(address, timeout=min(timeout, 5))
    sock.settimeout(timeout)
    sent = received = 0
    rx = hashlib.sha256()
    try:
        while sent < len(data):
            n = sock.send(data[sent:])
            require(n > 0, "prefix_zero_send")
            sent += n
        while received < len(data):
            part = sock.recv(min(MAX_QUEUE, len(data) - received))
            require(bool(part), "prefix_truncated")
            rx.update(part)
            received += len(part)
        require(rx.hexdigest() == digest(data), "prefix_integrity")
        return sock, {"sent_bytes": sent, "received_bytes": received,
                      "sha256": rx.hexdigest(), "write_half_closed": False}
    except BaseException:
        sock.close()
        raise


def terminated_stream(sock, timeout):
    sock.settimeout(timeout)
    started = time.monotonic()
    try:
        extra = sock.recv(1)
        return {"terminated": not extra, "observation": "EOF" if not extra else "unexpected_extra_byte",
                "additional_received_bytes": len(extra), "wait_seconds": time.monotonic() - started}
    except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError) as exc:
        return {"terminated": True, "observation": type(exc).__name__, "additional_received_bytes": 0,
                "wait_seconds": time.monotonic() - started}
    except OSError as exc:
        return {"terminated": False, "observation": type(exc).__name__, "additional_received_bytes": 0,
                "wait_seconds": time.monotonic() - started}


def telemetry(file, role):
    records, issues = [], []
    file = Path(file)
    if not file.exists():
        return {"snapshots": [], "issues": [], "captured_bytes": 0}
    with file.open("rb") as stream:
        data = stream.read(MAX_LOG + 1)
    if len(data) > MAX_LOG:
        issues.append("log_limit")
    complete, _, fragment = data[:MAX_LOG].rpartition(b"\n")
    previous = None
    for raw in complete.splitlines():
        if len(raw) > 16384:
            issues.append("line_limit")
            continue
        try:
            event = json.loads(raw)
            s = event["stats"]
            require(event["event"] in ("ready", "snapshot", "stopped"), "unknown_event")
            require(type(s["schema_version"]) is int and s["schema_version"] == 1 and s["role"] == role and
                    s["provenance"] == "fabric.forward/actual-writes-and-lifecycle", "telemetry_schema")
            for key in ("timestamp", "started_at"):
                require(isinstance(s[key], str) and len(s[key]) <= 64 and
                        dt.datetime.fromisoformat(re.sub(r"\.([0-9]{1,9})(?=Z|[+-])",
                            lambda m: "." + m[1].ljust(6, "0")[:6], s[key]).replace("Z", "+00:00")).tzinfo is not None,
                        "telemetry_timestamp")
            for key in ("listen", "target"):
                split_endpoint(s[key])
            for key in COUNTERS:
                require(type(s[key]) is int and 0 <= s[key] < (1 << 64), "telemetry_counter")
            require(s["active_streams"] <= 2 and s["active_sessions"] <= 2, "admission_limit")
            require(s["accepted_streams"] == s["completed_streams"] + s["failed_streams"] + s["active_streams"],
                    "stream_accounting")
            require(s["dial_failures"] <= s["dial_attempts"], "dial_accounting")
            if previous:
                require(all(s[k] >= previous[k] for k in MONOTONIC), "counter_regression")
            # Only schema-checked values leave private logs; unknown fields/stderr never do.
            clean = {k: s[k] for k in ("schema_version", "timestamp", "started_at", "provenance", "role", "listen", "target", *COUNTERS)}
            records.append({"event": event["event"], "stats": clean})
            previous = clean
        except (KeyError, TypeError, ValueError, Failure):
            issues.append("invalid_json_snapshot")
    return {"snapshots": records, "issues": issues, "captured_bytes": min(len(data), MAX_LOG),
            "truncated": len(data) > MAX_LOG, "partial_line_bytes": len(fragment), "raw_stderr_included": False}


def pki_preflight(root, ip):
    """Real in-memory TLS 1.3 handshake verifies SAN, CA and client EKU; no process."""
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.minimum_version = ssl.TLSVersion.TLSv1_3
    server.verify_mode = ssl.CERT_REQUIRED
    server.load_verify_locations(str(root / "ca.pem"))
    server.load_cert_chain(str(root / "server.pem"), str(root / "server.key"))
    client = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=str(root / "ca.pem"))
    client.minimum_version = ssl.TLSVersion.TLSv1_3
    client.load_cert_chain(str(root / "client.pem"), str(root / "client.key"))
    si, so, ci, co = (ssl.MemoryBIO() for _ in range(4))
    ss = server.wrap_bio(si, so, server_side=True)
    cs = client.wrap_bio(ci, co, server_side=False, server_hostname=ip)
    done = [False, False]
    for _ in range(256):
        for index, connection in enumerate((cs, ss)):
            if not done[index]:
                try:
                    connection.do_handshake()
                    done[index] = True
                except (ssl.SSLWantReadError, ssl.SSLWantWriteError):
                    pass
        if co.pending:
            si.write(co.read())
        if so.pending:
            ci.write(so.read())
        if all(done):
            require(cs.version() == ss.version() == "TLSv1.3", "pki_tls_version")
            return {"verified": True, "tls_version": cs.version(), "transport": "MemoryBIO preflight, not the external data path",
                    "server_name": ip, "server_peer_der_sha256": digest(cs.getpeercert(binary_form=True)),
                    "client_peer_der_sha256": digest(ss.getpeercert(binary_form=True))}
    raise Failure("pki_handshake_did_not_finish")


def server_identity_specs(spec, wrong_name):
    require(spec.get("role") == "client" and hubble.is_tail(spec.get("server_name", "")) and
            hubble.is_tail(wrong_name) and wrong_name != spec["server_name"], "identity_control_names")
    return {**spec, "server_name": wrong_name}, dict(spec)


def corrected_identity_spec(arm, ready):
    spec = arm["cli"]
    _, corrected = server_identity_specs(spec, arm["correct_server_name"])
    require(ready["target"] == spec["server"] and split_endpoint(ready["listen"])[0] == "127.0.0.1",
            "identity_control_endpoint_changed")
    corrected["listen"] = ready["listen"]  # Reuse the actual first epoch's ephemeral listener.
    corrected["server_name"] = arm["correct_server_name"]
    return corrected


def replace_identity_client(root, arm, current, epochs, start_cli):
    require(len(epochs) == 1 and current is epochs[0] and current["child"].poll() is None,
            "identity_control_epoch_state")
    ready = ready_snapshot({"epochs": [process_record(root, current, "client")]})
    require(ready is not None, "identity_control_client_not_ready")
    spec = corrected_identity_spec(arm, ready)
    cli_argv(root, spec)
    stop_process(current)  # Reaped before another CLI can be launched; SSH stays unchanged.
    require(current["returncode"] == 0, "identity_control_client_stop")
    start_cli(spec)


def server_identity_probe(root, address, server_name, timeout, stop=CANCEL):
    """One verified external TLS handshake; only a name/IP mismatch is rejection evidence."""
    split_endpoint(endpoint(*address))
    require(hubble.is_tail(server_name) and math.isfinite(timeout) and 0 < timeout <= 5,
            "identity_probe_bounds")
    context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=str(root / "ca.pem"))
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.check_hostname = True
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_cert_chain(str(root / "client.pem"), str(root / "client.key"))
    deadline = time.monotonic() + timeout
    result = {"status": "failed", "server_name": server_name, "endpoint": list(address), "attempts": 1,
              "application_bytes_sent": 0, "transport": "external TLS through the existing data endpoint",
              "error_type": None, "verify_code": None}
    try:
        require(not stop.is_set(), "cancelled")
        with socket.create_connection(address, timeout=timeout) as raw:
            result.update(local_socket=list(raw.getsockname()), peer_socket=list(raw.getpeername()))
            remaining = deadline - time.monotonic()
            require(remaining > 0, "identity_probe_deadline")
            raw.settimeout(remaining)
            with context.wrap_socket(raw, server_hostname=server_name):
                result["error_code"] = "wrong_server_identity_accepted"
    except (ssl.CertificateError, ssl.SSLCertVerificationError) as exc:
        code = getattr(exc, "verify_code", None)
        result.update(error_type=type(exc).__name__, verify_code=code if type(code) is int else None)
        # OpenSSL distinguishes hostname mismatch (62) and IP-address mismatch (64).
        if type(code) is int and code in (62, 64):
            result.update(status="rejected", error_code="server_identity_mismatch")
        else:
            result["error_code"] = "other_certificate_verification_failure"
    except (OSError, Failure) as exc:
        result.update(error_type=type(exc).__name__,
                      error_code=str(exc) if isinstance(exc, Failure) else type(exc).__name__)
    require(not stop.is_set(), "cancelled")
    return result


def validate_server_identity_rejection(probe, attempt, epoch, before, after):
    require(probe.get("status") == "rejected" and probe.get("error_code") == "server_identity_mismatch" and
            probe.get("error_type") in ("CertificateError", "SSLCertVerificationError") and
            type(probe.get("verify_code")) is int and probe["verify_code"] in (62, 64),
            "identity_control_certificate_attribution")
    require(attempt.get("status") == "failed" and attempt.get("attempts") == 1 and
            attempt.get("received_bytes") == 0 and
            ((attempt.get("eof_observed") and attempt.get("error_code") == "payload_or_eof_mismatch") or
             attempt.get("error_code") in ("ConnectionResetError", "ConnectionAbortedError", "BrokenPipeError")),
            "identity_control_stream_not_rejected")
    capture = epoch["telemetry"]
    require(epoch["returncode"] == 0 and not epoch["alive"] and not capture["issues"] and
            not capture.get("partial_line_bytes") and capture["snapshots"] and
            capture["snapshots"][-1]["event"] == "stopped", "identity_control_final_client_telemetry")
    stats = capture["snapshots"][-1]["stats"]
    expected = {"dial_attempts": 1, "dial_failures": 1, "accepted_streams": 1, "failed_streams": 1,
                "completed_streams": 0, "active_streams": 0, "authenticated_sessions": 0,
                "active_sessions": 0, "bytes_to_upstream": 0, "bytes_from_upstream": 0}
    require(all(type(stats.get(k)) is int and stats[k] == v for k, v in expected.items()),
            "identity_control_client_admission_or_bytes")
    require(len(before.get("epochs", [])) == len(after.get("epochs", [])) == 1 and
            before["epochs"][0]["identity"] == after["epochs"][0]["identity"], "identity_control_server_epoch")
    for status in (before, after):
        origin = last_stats(status)
        require(origin is not None and not status.get("final") and not status.get("error_code") and
                not status["epochs"][0]["telemetry"]["issues"] and status["epochs"][0]["alive"],
                "identity_control_origin_telemetry")
        zero = ("active_sessions", "authenticated_sessions", "accepted_streams", "active_streams",
                "dial_attempts", "bytes_to_upstream", "bytes_from_upstream")
        require(all(type(origin.get(k)) is int and origin[k] == 0 for k in zero),
                "identity_control_origin_admission_or_bytes")
        echo = status["echo"]
        require(echo["active_connections"] == 0 and
                not any(row["listener"] == "upstream" for row in echo["connections"]),
                "identity_control_upstream_connection")


def validate_server_identity_warmup(warmup, client):
    require(warmup.get("status") == "ok" and type(warmup.get("expected_bytes")) is int and
            warmup["expected_bytes"] == 1024 and re.fullmatch(r"[0-9a-f]{64}", str(warmup.get("expected_sha256", ""))) is not None and integrity(warmup.get("sent_bytes"), warmup.get("received_bytes"),
            warmup.get("expected_bytes"), warmup.get("sent_sha256"), warmup.get("received_sha256"),
            warmup.get("expected_sha256"), warmup.get("eof_observed")), "identity_control_positive_integrity")
    stats = last_stats(client)
    require(len(client.get("epochs", [])) == 2 and client["epochs"][-1].get("alive") and
            not client.get("error_code") and not client["epochs"][-1]["telemetry"]["issues"] and
            stats is not None and stats["authenticated_sessions"] >= 1 and
            stats["bytes_to_upstream"] == warmup["sent_bytes"] and
            stats["bytes_from_upstream"] == warmup["received_bytes"], "identity_control_positive_authentication")


def validate_manifest(meta):
    allowed = {"agent.py", "network.py", "fabric", "pki", "ca.pem", "server.pem", "server.key", "secret"}
    if not isinstance(meta, dict) or not re.fullmatch(r"[0-9a-f]{32}", str(meta.get("owner", ""))):
        raise ValueError("stage_owner")
    files = meta.get("files", [])
    if (not isinstance(files, list) or len(files) != len(allowed) or
            any(not isinstance(f, dict) for f in files) or {f.get("name") for f in files} != allowed):
        raise ValueError("stage_allowlist")
    for f in files:
        if type(f.get("size")) is not int or not 0 < f["size"] <= 134217728:
            raise ValueError("stage_size")
        if not re.fullmatch(r"[0-9a-f]{64}", str(f.get("sha256", ""))):
            raise ValueError("stage_digest")
        if f["name"] not in ("fabric", "pki") and f["size"] > 262144:
            raise ValueError("stage_config_size")
    if sum(f["size"] for f in files) > 270008320:
        raise ValueError("stage_total")
    config = meta.get("config", {})
    if config.get("role") != "server" or type(config.get("lifetime_seconds")) is not int or not 60 <= config["lifetime_seconds"] <= 1200:
        raise ValueError("stage_lifetime")
    ip = ipaddress.ip_address(config.get("bind_ip", ""))
    if config.get("data_transport") == "ssh-forward":
        if str(ip) != "127.0.0.1": raise ValueError("stage_loopback_bind")
        return files
    if config.get("data_transport") != "tailscale": raise ValueError("stage_data_transport")
    nets = (ipaddress.ip_network("100.64.0.0/10"), ipaddress.ip_network("fd7a:115c:a1e0::/48"))
    if not any(ip.version == n.version and ip in n for n in nets):
        raise ValueError("stage_bind_ip")
    return files


STAGE_CODE = "import hashlib, ipaddress, json, os, re, shutil, subprocess, sys, tempfile\nfrom pathlib import Path\n" + inspect.getsource(validate_manifest) + r'''
os.umask(0o077)
line = sys.stdin.buffer.readline(65537)
if len(line) > 65536 or not line.endswith(b"\n"): raise ValueError("stage_header")
meta = json.loads(line)
files = validate_manifest(meta)
root = Path(tempfile.mkdtemp(prefix="fabric-reality-" + meta["owner"][:12] + "-"))
os.chmod(root, 0o700)
started = False
try:
    (root / "owner").write_text(meta["owner"])
    os.chmod(root / "owner", 0o600)
    public = {}
    for item in files:
        name, remaining = item["name"], item["size"]
        h = hashlib.sha256()
        fd = os.open(root / name, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o700 if name in ("fabric", "pki") else 0o600)
        with os.fdopen(fd, "wb") as stream:
            while remaining:
                part = sys.stdin.buffer.read(min(1 << 20, remaining))
                if not part: raise ValueError("stage_truncated")
                stream.write(part); h.update(part); remaining -= len(part)
            stream.flush(); os.fsync(stream.fileno())
        if h.hexdigest() != item["sha256"]: raise ValueError("stage_digest")
        if name not in ("secret", "server.key"): public[name] = h.hexdigest()
    if sys.stdin.buffer.read(1): raise ValueError("stage_trailing_data")
    (root / "config.json").write_text(json.dumps(meta["config"]))
    os.chmod(root / "config.json", 0o600)
    with open(root / "watchdog.log", "xb") as log:
        child = subprocess.Popen([sys.executable, str(root / "agent.py"), "--watch", "--task-dir", str(root), "--owner", meta["owner"]],
            stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True, close_fds=True)
    started = True
    print(json.dumps({"task_dir": str(root), "owner": meta["owner"], "watchdog_pid": child.pid,
        "sha256": public, "staged_bytes": sum(f["size"] for f in files), "watchdog_maximum_seconds": 1200}))
finally:
    if not started: shutil.rmtree(root)
'''


class Echo:
    """Two ephemeral listeners, one origin; at most two 64 KiB echo buffers."""
    def __init__(self, bind_ip):
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.listeners = {}
        self.sockets = set()
        self.threads = []
        self.records = []
        self.active = self.peak = self.rejected = 0
        for label, ip in (("direct", bind_ip), ("upstream", "127.0.0.1")):
            listener = socket.socket(socket.AF_INET6 if ":" in ip else socket.AF_INET, socket.SOCK_STREAM)
            listener.bind((ip, 0))
            listener.listen(MAX_CONNECTIONS)
            listener.setblocking(False)
            self.listeners[label] = listener
        self.addresses = {k: endpoint(*v.getsockname()[:2]) for k, v in self.listeners.items()}
        self.thread = threading.Thread(target=self.accept, name="bounded-echo", daemon=True)
        self.thread.start()

    def accept(self):
        # Poll both listeners together: an idle direct listener must not delay upstream accepts.
        with selectors.DefaultSelector() as poll:
            for label, listener in self.listeners.items():
                poll.register(listener, selectors.EVENT_READ, label)
            while not self.stop.is_set():
                for key, _ in poll.select(.2):
                    try:
                        sock, peer = key.fileobj.accept()
                    except OSError:
                        continue
                    with self.lock:
                        if self.stop.is_set() or self.active >= MAX_CONNECTIONS or len(self.records) + self.active >= 64:
                            self.rejected += 1
                            sock.close()
                            continue
                        self.active += 1
                        self.peak = max(self.peak, self.active)
                        self.sockets.add(sock)
                    thread = threading.Thread(target=self.handle, args=(key.data, sock, peer), daemon=True)
                    self.threads.append(thread)
                    thread.start()

    def handle(self, label, sock, peer):
        received = sent = peak_buffer = 0
        rx, tx = hashlib.sha256(), hashlib.sha256()
        eof = False
        error = None
        started_at, began = utc(), time.monotonic()
        sock.settimeout(.5)
        try:
            while not self.stop.is_set():
                require(time.monotonic() - began < 110, "echo_connection_deadline")
                try:
                    part = sock.recv(MAX_QUEUE)
                except TimeoutError:
                    continue
                if not part:
                    eof = True
                    sock.shutdown(socket.SHUT_WR)
                    break
                received += len(part)
                rx.update(part)
                peak_buffer = max(peak_buffer, len(part))
                require(received <= 3 << 20, "echo_connection_byte_bound")
                offset = 0
                while offset < len(part):
                    require(not self.stop.is_set(), "echo_cancelled")
                    require(time.monotonic() - began < 110, "echo_connection_deadline")
                    try:
                        n = sock.send(part[offset:])
                    except TimeoutError:
                        continue
                    require(n > 0, "echo_zero_send")
                    tx.update(part[offset:offset + n])
                    sent += n
                    offset += n
        except (OSError, Failure) as exc:
            error = str(exc) if isinstance(exc, Failure) else type(exc).__name__
        finally:
            sock.close()
            record = {"listener": label, "peer_socket": list(peer), "started_at": started_at,
                      "received_bytes": received, "sent_bytes": sent, "received_sha256": rx.hexdigest(),
                      "sent_sha256": tx.hexdigest(), "eof_observed": eof, "peak_buffer_bytes": peak_buffer,
                      "error_code": error}
            with self.lock:
                self.sockets.discard(sock)
                self.active -= 1
                self.records.append(record)

    def snapshot(self):
        with self.lock:
            return {"listeners": dict(self.addresses),
                    "active_connections": self.active, "peak_active_connections": self.peak,
                    "rejected_connections": self.rejected, "connections": list(self.records),
                    "per_connection_buffer_limit_bytes": MAX_QUEUE,
                    "byte_provenance": "origin socket recv/send return counts; completed connections only"}

    def close(self):
        self.stop.set()
        with self.lock:
            for sock in list(self.sockets):
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
        self.thread.join(timeout=2)
        for thread in self.threads:
            thread.join(timeout=1)
        for sock in self.listeners.values():
            sock.close()


def read_json(file, maximum=1 << 20):
    file = Path(file)
    require(not file.is_symlink() and file.stat().st_size <= maximum, "json_input_bounds")
    return json.loads(file.read_bytes())


def cli_argv(root, spec):
    role = spec.get("role")
    require(role in ("server", "client"), "cli_role")
    ip, port = split_endpoint(spec["listen"]) if not spec["listen"].endswith(":0") else (None, None)
    if ip is None:
        ip, _, _ = spec["listen"].rpartition(":")
        ip = ip.strip("[]")
        endpoint(ip, 0, zero=True)
    if role == "client":
        require(ip == "127.0.0.1", "client_bind_must_be_loopback")
        split_endpoint(spec["server"])
        require(hubble.is_tail(spec["server_name"]), "certificate_name_not_observed_tail_ip")
    else:
        require(ip == spec["bind_ip"] and (ip == "127.0.0.1" or hubble.is_tail(ip)), "server_bind")
        upstream_ip, _ = split_endpoint(spec["upstream"])
        require(upstream_ip == "127.0.0.1", "upstream_not_fixed_loopback")
    argv = [str(root / "fabric"), "serve" if role == "server" else "forward",
            "--listen", spec["listen"], "--ca", str(root / "ca.pem"),
            "--cert", str(root / ("server.pem" if role == "server" else "client.pem")),
            "--key", str(root / ("server.key" if role == "server" else "client.key")),
            "--identity", "reality-origin" if role == "server" else "reality-head",
            "--secret-file", str(root / "secret"), "--max-streams", "2",
            "--dial-timeout", "5s", "--stream-timeout", "90s", "--stats-interval", "1s"]
    if role == "server":
        argv += ["--max-sessions", "2", "--upstream", spec["upstream"]]
    else:
        argv += ["--server", spec["server"], "--server-name", spec["server_name"]]
    return argv


def ssh_argv(spec):
    worker = spec["worker"]
    require(worker.get("local") is False and worker["port"] == 2222, "ssh_worker")
    argv = hubble.Transport(spec["ssh"], spec.get("known_hosts")).ssh_prefix(worker)
    # Transport RPCs clear forwarding; this owned data process enables only its two fixed -L entries.
    argv = ["-oClearAllForwardings=no" if a == "-oClearAllForwardings=yes" else a for a in argv]
    peer = spec.get("expected_ssh_peer", {})
    require(hubble.is_tail(peer.get("ip", "")) and peer.get("port") == 2222, "ssh_expected_peer")
    flags = ["-N", "-oExitOnForwardFailure=yes", "-oGatewayPorts=no", "-oCompression=no", "-oEscapeChar=none",
             "-oHostname=" + peer["ip"], "-oHostKeyAlias=[" + worker["host"] + "]:2222",
             "-oCheckHostIP=no", "-oCanonicalizeHostname=no"]
    for pair in spec["forwards"]:
        local, remote = pair["local"], pair["remote"]
        require(len(local) == len(remote) == 2 and local[0] == remote[0] == "127.0.0.1", "ssh_loopback_only")
        endpoint(*local); endpoint(*remote)
        flags += ["-L", "%s:%d:%s:%d" % (*local, *remote)]
    require(len(spec["forwards"]) == 2 and len({p["local"][1] for p in spec["forwards"]}) == 2, "ssh_two_fixed_forwards")
    return [argv[0], "-F", "/dev/null", *argv[1:-1], *flags, argv[-1]]


def exec_child(args):
    root = owned(args.task_dir, args.owner)
    hubble.child_limits(args.parent_pid)
    resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_LOG, MAX_LOG))
    os.umask(0o077)
    if args.exec_cli:
        argv = cli_argv(root, read_json(root / args.spec))
        env = {**os.environ, "GOMAXPROCS": "2", "GOMEMLIMIT": "128MiB"}
    elif args.exec_ssh:
        argv, env = ssh_argv(read_json(root / "ssh.json")), os.environ.copy()
    else:
        argv, env = [str(root / "pki"), "--out", str(root / "pki-files")], os.environ.copy()
    os.execve(argv[0], argv, env)


def launch(root, owner, kind, name, spec=None):
    require(re.fullmatch(r"(?:e[0-9]{3}|ssh)", name) is not None, "child_name")
    if spec is not None:
        hubble.atomic_json(root / (name + ".json"), spec)
    argv = [sys.executable, str(root / "agent.py"), "--exec-" + kind, "--task-dir", str(root),
            "--owner", owner, "--parent-pid", str(os.getpid()), "--spec", name + ".json"]
    with open(root / (name + ".stdout"), "xb") as out, open(root / (name + ".stderr"), "xb") as err:
        child = subprocess.Popen(argv, cwd=root, stdin=subprocess.DEVNULL, stdout=out, stderr=err,
                                 start_new_session=True, close_fds=True)
    expected = (root / "fabric").resolve() if kind == "cli" else Path(read_json(root / "ssh.json")["ssh"]).resolve()
    deadline = time.monotonic() + 4
    record = None
    while time.monotonic() < deadline:
        if child.poll() is not None:
            raise Failure("child_exited_before_exec")
        try:
            if Path("/proc", str(child.pid), "exe").resolve() == expected:
                record = hubble.proc_identity(child.pid)
                if record:
                    break
        except OSError:
            pass
        time.sleep(.02)
    if not record:
        # Our own still-unreaped child; no lookup of an unrelated PID.
        child.kill()
        child.wait(timeout=3)
        raise Failure("child_exec_identity_timeout")
    return {"child": child, "identity": record, "name": name, "kind": kind,
            "started_at": utc(), "returncode": None}


def stop_process(item):
    if item is not None:
        hubble.stop_child(item["child"], item["identity"])
        item["returncode"] = item["child"].poll()
        require(item["returncode"] is not None, "child_not_reaped")


def process_record(root, item, role):
    out = {k: item[k] for k in ("identity", "name", "kind", "started_at")}
    out.update({"returncode": item["child"].poll(), "alive": item["child"].poll() is None})
    if item["kind"] == "cli":
        file = root / (item["name"] + ".stdout")
        info = file.stat()
        signature = (info.st_size, info.st_mtime_ns)
        if item.get("telemetry_signature") != signature:
            item["telemetry_capture"] = telemetry(file, role)
            item["telemetry_signature"] = signature
        out["telemetry"] = item["telemetry_capture"]
    else:
        # Only actual OpenSSH connection address is exported, never its raw diagnostics.
        text = (root / (item["name"] + ".stderr")).read_bytes()[:MAX_LOG].decode("utf-8", "replace")
        match = re.search(r"Connecting to [^\n]*?\[([^\]]+)\] port ([0-9]+)", text)
        out["ssh_control_peer"] = {"ip": match[1], "port": int(match[2])} if match else None
    return out


def erase_credentials(root):
    removed = []
    for parent in (root, root / "pki-files"):
        if not parent.is_dir() or parent.is_symlink():
            continue
        for file in parent.iterdir():
            if file.name == "secret" or file.suffix == ".key":
                require(file.is_file() and not file.is_symlink(), "credential_cleanup_type")
                file.unlink()
                removed.append(str(file.relative_to(root)))
    return removed


def watchdog(root, owner):
    root = owned(root, owner)
    os.umask(0o077)
    started = time.monotonic()
    config = read_json(root / "config.json")
    require(config["role"] in ("server", "client") and 60 <= config["lifetime_seconds"] <= WATCHDOG_SECONDS,
            "watchdog_config")
    role, echo, current, ssh = config["role"], None, None, None
    epochs, results = [], {}
    reason, error, finish = "controller_finish", None, False
    server_listen = None
    peak_children = 0
    signal_stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: signal_stop.set())
    identity = hubble.proc_identity(os.getpid())
    hubble.atomic_json(root / "watchdog.json", identity)

    def start_cli(spec):
        nonlocal current, peak_children
        require(current is None or current["child"].poll() is not None, "duplicate_cli")
        require(len(epochs) < 2, "epoch_limit")
        current = launch(root, owner, "cli", "e%03d" % (len(epochs) + 1), spec)
        epochs.append(current)
        peak_children = max(peak_children, 1 + int(ssh is not None and ssh["child"].poll() is None))

    def snapshot(final=False):
        value = {"schema_version": VERSION, "role": role, "observed_at": utc(), "final": final,
                 "watchdog_identity": identity, "epochs": [process_record(root, e, role) for e in epochs],
                 "commands": dict(results), "reason": reason, "error_code": error,
                 "peak_owned_children_observed": peak_children,
                 "credential_cleanup_pending": not final}
        if echo:
            value["echo"] = echo.snapshot()
        if ssh:
            value["ssh_forward"] = process_record(root, ssh, role)
        return value

    try:
        if role == "server":
            require(config["bind_ip"] == "127.0.0.1" if config["data_transport"] == "ssh-forward"
                    else hubble.is_tail(config["bind_ip"]), "watchdog_bind")
            echo = Echo(config["bind_ip"])
            start_cli({"role": role, "bind_ip": config["bind_ip"], "listen": endpoint(config["bind_ip"], 0, zero=True),
                       "upstream": echo.snapshot()["listeners"]["upstream"]})
        while not finish:
            if signal_stop.is_set() or time.monotonic() - started >= config["lifetime_seconds"] - 90:
                reason = "watchdog_deadline_or_signal"
                break
            if role == "client" and not epochs and (root / "arm.json").exists():
                arm = read_json(root / "arm.json")
                if arm.get("ssh") is not None:
                    hubble.atomic_json(root / "ssh.json", arm["ssh"])
                    ssh = launch(root, owner, "ssh", "ssh")
                    # Readiness opens two zero-payload remote channels, separately visible in origin counters.
                    ready_by = time.monotonic() + 8
                    while True:
                        require(ssh["child"].poll() is None, "ssh_forward_start_failed")
                        sockets = []
                        try:
                            for pair in arm["ssh"]["forwards"]:
                                sockets.append(socket.create_connection(tuple(pair["local"]), timeout=.2))
                            break
                        except OSError:
                            require(time.monotonic() < ready_by, "ssh_forward_not_ready")
                            time.sleep(.05)
                        finally:
                            for sock in sockets:
                                sock.close()
                start_cli(arm["cli"])
            for item in ([ssh] if ssh else []) + epochs:
                for suffix in (".stdout", ".stderr"):
                    require((root / (item["name"] + suffix)).stat().st_size <= MAX_LOG, "child_log_bound")
            if current and current["child"].poll() is not None and not config.get("server_stopped", False):
                raise Failure("unexpected_cli_exit")
            if ssh and ssh["child"].poll() is not None:
                raise Failure("unexpected_ssh_exit")
            commands = sorted(root.glob("cmd-*.json"))
            require(len(commands) <= 8, "command_limit")
            for file in commands:
                token = file.stem[4:]
                require(re.fullmatch(r"[0-9a-f]{32}", token) is not None, "command_token")
                if token in results:
                    continue
                command = read_json(file)
                op = command.get("op")
                require(op in ("stop-server", "start-server", "correct-server-name", "finish"), "command_operation")
                if op == "stop-server":
                    require(role == "server" and current is not None and not config.get("server_stopped"), "stop_state")
                    records = telemetry(root / (current["name"] + ".stdout"), role)["snapshots"]
                    ready = next((r["stats"] for r in records if r["event"] == "ready"), None)
                    require(ready is not None, "server_not_ready")
                    server_listen = ready["listen"]
                    stop_process(current)
                    config["server_stopped"] = True
                elif op == "start-server":
                    require(role == "server" and config.get("server_stopped") and server_listen is not None, "restart_state")
                    start_cli({"role": role, "bind_ip": config["bind_ip"], "listen": server_listen,
                               "upstream": echo.snapshot()["listeners"]["upstream"]})
                    config["server_stopped"] = False
                elif op == "correct-server-name":
                    require(role == "client", "identity_control_client_role")
                    replace_identity_client(root, read_json(root / "arm.json"), current, epochs, start_cli)
                else:
                    finish = True
                results[token] = {"op": op, "completed_at": utc()}
            hubble.atomic_json(root / "status.json", snapshot())
            signal_stop.wait(.1)
    except BaseException as exc:
        reason = "watchdog_failure"
        error = str(exc) if isinstance(exc, Failure) else type(exc).__name__
    finally:
        for item in (current, ssh):
            try:
                stop_process(item)
            except BaseException as exc:
                error = error or type(exc).__name__
        if echo:
            try:
                echo.close()
            except BaseException as exc:
                error = error or type(exc).__name__
        removed, credentials_pending = [], True
        try:
            removed = erase_credentials(root)
            credentials_pending = False
        except BaseException as exc:
            error = error or type(exc).__name__
        try:
            final = snapshot(final=True)
        except BaseException as exc:
            final = {"schema_version": VERSION, "role": role, "final": True, "watchdog_identity": identity,
                     "commands": dict(results), "epochs": [], "reason": reason,
                     "error_code": error or type(exc).__name__}
        final["credentials_removed"] = removed
        final["credential_cleanup_pending"] = credentials_pending
        final["children_reaped"] = all(e["child"].poll() is not None for e in epochs + ([ssh] if ssh else []))
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
        final["children_cpu_seconds"] = usage.ru_utime + usage.ru_stime
        own_usage = resource.getrusage(resource.RUSAGE_SELF)
        final["supervisor_cpu_seconds"] = own_usage.ru_utime + own_usage.ru_stime
        final["cpu_provenance"] = "watchdog RUSAGE_CHILDREN; CLI and SSH launcher/child CPU only"
        final["ended_at"] = utc()
        hubble.atomic_json(root / "final.json", final)
        hubble.atomic_json(root / "status.json", final)
        if reason != "controller_finish":
            # Controller loss must not leave keys or private logs behind for >20 minutes.
            if final["children_reaped"] and not credentials_pending:
                shutil.rmtree(owned(root, owner))


def agent(root, owner, op, data):
    root = owned(root, owner)
    if op == "status":
        file = root / ("final.json" if (root / "final.json").exists() else "status.json")
        return read_json(file, 8 << 20) if file.exists() else {"pending": True}
    if op == "arm":
        require(not (root / "arm.json").exists() and read_json(root / "config.json")["role"] == "client", "arm_state")
        cli_argv(root, data["cli"])
        if "correct_server_name" in data:
            server_identity_specs(data["cli"], data["correct_server_name"])
        if data.get("ssh") is not None:
            ssh_argv(data["ssh"])
        hubble.atomic_json(root / "arm.json", data)
        return {"armed": True}
    if op == "command":
        token = data.get("token", "")
        require(re.fullmatch(r"[0-9a-f]{32}", token) is not None and data.get("op") in ("stop-server", "start-server", "correct-server-name", "finish"), "command_request")
        file = root / ("cmd-" + token + ".json")
        if file.exists():
            require(read_json(file) == data, "command_idempotency_conflict")
        else:
            require(len(list(root.glob("cmd-*.json"))) < 8, "command_limit")
            hubble.atomic_json(file, data)
        return {"queued": token}
    if op == "erase":
        final = read_json(root / "final.json", 8 << 20)
        require(final["children_reaped"] and not final["credential_cleanup_pending"], "erase_before_stop")
        identity = final.get("watchdog_identity")
        if identity and hubble.same_process(identity):
            return {"erased": False, "watchdog_alive": True}
        shutil.rmtree(owned(root, owner))
        return {"erased": True, "observed_at": utc()}
    raise Failure("unknown_agent_operation")


def verified_host_identity(probe):
    value = probe.get("host_identity_sha256", "")
    return value if isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) and value != digest(b"|") else None


def remote_eligible(probe, head_probe, architecture, transport):
    if transport == "tailscale":
        ok = hubble.eligible(probe)
    else:
        ok = bool(probe.get("reachable") and probe.get("system") == "Linux" and
                  probe.get("ssh_control_peer_is_tailscale") and
                  probe.get("effective_cpu_limit", 0) >= .25 and
                  (probe.get("memory_available_bytes") or 0) >= 256 << 20 and
                  (probe.get("pids_available") is None or probe["pids_available"] >= 12))
    identity = verified_host_identity(probe)
    peer = probe.get("ssh_control_peer") or {}
    return bool(ok and probe.get("machine") == architecture and identity and
                identity != verified_host_identity(head_probe) and verified_host_identity(head_probe) is not None and hubble.is_tail(peer.get("ip", "")) and
                peer.get("port") == 2222 and peer["ip"] not in head_probe.get("tailscale_ips", []) and
                (transport != "tailscale" or peer["ip"] in probe.get("tailscale_ips", [])))


def verify_build_pins(root, fabric, pki_helper, *, fabric_sha256, pki_sha256=None, channel_sha256=None):
    """Match operator-supplied verified-build pins; never infer compilation provenance."""
    expected = {"fabric": fabric_sha256, "pki": pki_sha256, "channel.go": channel_sha256}
    require(isinstance(fabric_sha256, str) and re.fullmatch(r"[0-9a-f]{64}", fabric_sha256) is not None,
            "verified_fabric_digest_required")
    inputs = {"fabric": Path(fabric), "pki": Path(pki_helper),
              "channel.go": Path(root) / "pkg/runtime/tunnel/channel.go"}
    matched = {}
    for name, value in expected.items():
        if value is None:
            continue
        require(isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None, "verified_build_digest_format")
        file = inputs[name]
        info = file.lstat()
        require(stat.S_ISREG(info.st_mode) and not file.is_symlink() and 0 < info.st_size <= MAX_BINARY,
                "verified_build_input_bounds")
        actual = hubble.file_sha(file)
        require(actual == value, "verified_build_digest_mismatch")
        matched[name] = actual
    return {"matched_sha256": matched,
            "provenance": "operator-supplied verified-build digest pins compared with current file bytes",
            "source_build_verification": "performed separately by main; not inferred or executed by this harness"}


def source_receipt(root):
    files = [Path(__file__).resolve(), root / "tools/reality/network.py", root / "tools/reality/pki.go",
             root / "cmd/fabric/main.go", root / "pkg/runtime/tunnel/channel.go"]
    files += sorted((root / "pkg/runtime/forward").glob("*.go"))
    rows = []
    for file in files:
        require(file.is_file() and not file.is_symlink() and file.stat().st_size <= 8 << 20, "source_inventory")
        rows.append({"path": str(file.relative_to(root)), "bytes": file.stat().st_size, "sha256": hubble.file_sha(file)})
    return {"files": rows, "sha256": digest(hubble.canonical(rows)),
            "provenance": "working-tree bytes; binary/source correspondence is not inferred"}


def make_root(owner):
    root = Path(tempfile.mkdtemp(prefix="fabric-reality-" + owner[:12] + "-"))
    os.chmod(root, 0o700)
    (root / "owner").write_text(owner)
    os.chmod(root / "owner", 0o600)
    return owned(root, owner)


def start_head_watchdog(root, owner):
    with open(root / "watchdog.log", "xb") as log:
        child = subprocess.Popen([sys.executable, str(root / "agent.py"), "--watch", "--task-dir", str(root),
                                  "--owner", owner], stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                 start_new_session=True, close_fds=True)
    return child


def pki_request(origin_ip, head_ip):
    require(hubble.is_tail(origin_ip) and hubble.is_tail(head_ip), "pki_observed_tail_addresses_required")
    return {"version": 1, "valid_for_seconds": 1800,
            "hosts": [{"id": name, "dns_names": [], "ip_addresses": [ip], "client_auth": name == "head"}
                      for name, ip in (("origin", origin_ip), ("head", head_ip))]}


def generate_pki(root, owner, origin_ip, head_ip):
    request = pki_request(origin_ip, head_ip)
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        result = subprocess.run([sys.executable, str(root / "agent.py"), "--exec-pki", "--task-dir", str(root),
                                 "--owner", owner, "--parent-pid", str(os.getpid())],
                                input=hubble.canonical(request), stdout=out, stderr=err,
                                timeout=30, check=False, start_new_session=True)
        require(result.returncode == 0 and out.tell() <= MAX_LOG and err.tell() <= MAX_LOG, "pki_helper_failed")
    mapping = {"ca.pem": "ca.pem", "secret": "secret", "server.pem": "server-origin.pem",
               "server.key": "server-origin.key", "client.pem": "server-head.pem", "client.key": "server-head.key"}
    for target, source in mapping.items():
        private_file(root / "pki-files" / source, limit=65536)
        freeze(root / "pki-files" / source, root / target, 0o600)
    secret = (root / "secret").read_bytes()
    require(0 < len(secret) <= 4096 and bool(secret.strip()), "secret_bounds")
    return pki_preflight(root, origin_ip)


def stage_origin(transport, worker, root, owner, config):
    names = ("agent.py", "network.py", "fabric", "pki", "ca.pem", "server.pem", "server.key", "secret")
    meta = {"owner": owner, "config": config,
            "files": [{"name": n, "size": (root / n).stat().st_size, "sha256": hubble.file_sha(root / n)} for n in names]}
    validate_manifest(meta)
    with tempfile.TemporaryFile() as stream:
        stream.write(hubble.canonical(meta) + b"\n")
        for name in names:
            with open(root / name, "rb") as source:
                shutil.copyfileobj(source, stream, 1 << 20)
        stream.seek(0)
        answer = transport.call(worker, ["-c", STAGE_CODE], stdin=stream, timeout=60)
    require(answer.get("owner") == owner and answer.get("ssh_control_peer_is_tailscale"), "stage_ack")
    require(re.fullmatch(r"/[^\x00\r\n]*fabric-reality-" + owner[:12] + r"-[A-Za-z0-9_-]+", answer.get("task_dir", "")) is not None,
            "stage_root_format")
    for item in meta["files"]:
        if item["name"] not in ("secret", "server.key"):
            require(answer.get("sha256", {}).get(item["name"]) == item["sha256"], "stage_public_digest")
    return answer


def ready_snapshot(status):
    for epoch in status.get("epochs", [])[-1:]:
        for row in epoch.get("telemetry", {}).get("snapshots", []):
            if row["event"] == "ready":
                return row["stats"]
    return None


def last_stats(status):
    if status.get("epochs"):
        rows = status["epochs"][-1].get("telemetry", {}).get("snapshots", [])
        if rows:
            return rows[-1]["stats"]
    return None


def aggregate(samples):
    result = []
    for size in SIZES:
        for route in ("direct", "forward"):
            rows = [s for s in samples if s["payload_bytes"] == size and s["route"] == route]
            successful = [r for r in rows if r["status"] == "ok"]
            result.append({"route": route, "payload_bytes": size, "expected_samples": REPS,
                           "attempted_samples": len(rows), "failed_samples": len(rows) - len(successful),
                           "sent_bytes": sum(r["sent_bytes"] for r in rows),
                           "received_bytes": sum(r["received_bytes"] for r in rows),
                           **summary([r["roundtrip_seconds"] for r in successful])})
    return result


class Run:
    def __init__(self, args):
        self.args = args
        self.transport = hubble.Transport(args.ssh, args.known_hosts)
        self.owner = uuid.uuid4().hex
        self.root = self.remote_root = self.worker = self.head_watchdog = None
        self.deadline = time.monotonic() + args.deadline_seconds
        self.report = {"schema_version": VERSION, "experiment": "fabric-forward-external-vps", "started_at": utc(),
                       "receipt_file": str(args.out / "receipt.json"),
                       "status": "running", "data_transport": args.data_transport, "seed": args.seed,
                       "planned_samples": plan(args.seed), "samples": [], "controls": {}, "cleanup": {},
                       "limits": {"origins": 1, "fabric_cli_children_simultaneous_maximum": 2,
                                  "data_ssh_processes_maximum": int(args.data_transport == "ssh-forward"),
                                  "echo_connections": MAX_CONNECTIONS, "echo_buffer_bytes_per_connection": MAX_QUEUE,
                                  "watchdog_maximum_seconds": WATCHDOG_SECONDS},
                       "interpretation": {"direct": "TCP inside SSH" if args.data_transport == "ssh-forward" else "TCP over Tailscale",
                                          "forward": "mTLS fabric tunnel inside SSH" if args.data_transport == "ssh-forward" else "mTLS fabric tunnel over Tailscale",
                                          "ssh_bottleneck_shared_by_routes": args.data_transport == "ssh-forward",
                                          "application_double_encryption": args.data_transport == "ssh-forward",
                                          "ssh_framing_and_tcp_head_of_line_blocking_included": args.data_transport == "ssh-forward",
                                          "ssh_wire_bytes": None, "ssh_server_cpu_seconds": None, "physical_path_independence": None,
                                          "network_bandwidth_estimate": None, "per_task_ssh_cpu_attribution": None,
                                          "ssh_and_supervisor_processes_counted_separately_from_fabric": False,
                                          "head_child_cpu_scope": "combined lifetime FABRIC and SSH child CPU; supervisor CPU separate",
                                          "no_arbitrary_tcp_resumption_or_replay_claim": True,
                                          "benchmark_session_scope": "one forward authentication warmup; fresh local TCP stream per timed sample; warmup reported separately",
                                          "percentiles_describe_five_observed_samples_only": True}}

    def save(self):
        self.report["scorecard"] = aggregate(self.report["samples"])
        self.report["checkpoint_at"] = utc()
        hubble.atomic_json(self.args.out / "receipt.json", self.report)

    def authorized(self):
        workers, _ = hubble.roster(self.args.studios, self.args.workers)
        require(self.worker is not None and workers.get(self.worker["key"]) == self.worker, "origin_authorization_changed")

    def rpc(self, local, op, data=None):
        if local:
            return agent(self.root, self.owner, op, data or {})
        self.authorized()
        answer = self.transport.call(self.worker, [str(Path(self.remote_root) / "agent.py"), "--agent", op,
                     "--task-dir", self.remote_root, "--owner", self.owner],
                     data=hubble.canonical(data or {}), timeout=18)
        require(answer.get("ssh_control_peer_is_tailscale") and
                answer.get("ssh_control_peer", {}).get("ip") == self.origin_ip, "ssh_peer_changed")
        return answer

    def wait(self, local, predicate, seconds=20, *, cleanup=False):
        until = time.monotonic() + seconds
        last = None
        while time.monotonic() < until:
            if not cleanup:
                require(not CANCEL.is_set() and time.monotonic() < self.deadline, "run_cancel_or_deadline")
            last = self.rpc(local, "status")
            if predicate(last):
                return last
            require(not last.get("final"), "watchdog_finished_before_condition")
            CANCEL.wait(.2) if not cleanup else threading.Event().wait(.2)
        raise Failure("status_condition_timeout")

    def command(self, local, op, *, cleanup=False):
        token = uuid.uuid4().hex
        self.rpc(local, "command", {"token": token, "op": op})
        return self.wait(local, lambda s: token in s.get("commands", {}) and (op != "finish" or s.get("final")),
                         22, cleanup=cleanup)

    def discover(self):
        self.report["build_pins"] = verify_build_pins(self.args.source_root, self.args.fabric, self.args.pki_helper,
            fabric_sha256=self.args.fabric_sha256, pki_sha256=self.args.pki_sha256, channel_sha256=self.args.channel_sha256)
        self.report["sources"] = source_receipt(self.args.source_root)
        architecture = hubble.elf_arch(self.args.fabric)
        require(hubble.elf_arch(self.args.pki_helper) == architecture, "helper_architecture_mismatch")
        workers, registry = hubble.roster(self.args.studios, self.args.workers)
        self.report["registry"] = registry
        head = self.transport.probe({"local": True, "host": "HEAD", "key": "HEAD"})
        head.pop("error", None)
        self.report["head_probe"] = head
        require(hubble.eligible(head, head=True) and head.get("machine") == architecture and verified_host_identity(head),
                "head_not_eligible")
        rows = list(workers.values())
        if self.args.origin:
            rows = [w for w in rows if self.args.origin in (w["key"], w["host"])]
            require(len(rows) == 1, "origin_must_match_one_authorized_worker")
        require(bool(rows), "no_authorized_origins")
        probes = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.args.probe_concurrency) as pool:
            jobs = {pool.submit(self.transport.probe, w): w for w in rows}
            for future in concurrent.futures.as_completed(jobs):
                value = future.result()
                value.pop("error", None)
                probes.append({"worker": jobs[future], "probe": value,
                               "eligible": remote_eligible(value, head, architecture, self.args.data_transport)})
        self.report["discovery"] = {"probes": probes, "peak_simultaneous_probe_rpcs_observed": self.transport.peak}
        eligible = sorted((p for p in probes if p["eligible"]), key=lambda p: p["worker"]["key"])
        require(bool(eligible), "no_eligible_external_origin")
        selected = eligible[0]
        self.worker = selected["worker"]
        self.origin_ip = selected["probe"]["ssh_control_peer"]["ip"]
        self.report["origin"] = selected
        self.report["network_scope"] = ("actual external SSH peer; remote container loopback via strict SSH -L; no remote Tailscale bind"
                                        if self.args.data_transport == "ssh-forward" else "direct observed Tailscale-address TCP")
        self.root = make_root(self.owner)
        self.report["head_task_dir"] = str(self.root)
        hashes = {"fabric": freeze(self.args.fabric, self.root / "fabric"),
                  "pki": freeze(self.args.pki_helper, self.root / "pki"),
                  "agent.py": freeze(Path(__file__).resolve(), self.root / "agent.py", 0o600),
                  "network.py": freeze(Path(hubble.__file__).resolve(), self.root / "network.py", 0o600)}
        require(hashes["fabric"] == self.args.fabric_sha256, "prebuilt_fabric_digest_mismatch")
        if self.args.pki_sha256:
            require(hashes["pki"] == self.args.pki_sha256, "prebuilt_pki_digest_mismatch")
        # Recheck after discovery/copy so a changed pinned input cannot enter the experiment.
        verify_build_pins(self.args.source_root, self.root / "fabric", self.root / "pki",
            fabric_sha256=self.args.fabric_sha256, pki_sha256=self.args.pki_sha256, channel_sha256=self.args.channel_sha256)
        self.report["prebuilt_sha256"] = hashes
        hubble.atomic_json(self.root / "config.json", {"role": "client", "lifetime_seconds": WATCHDOG_SECONDS})
        self.head_watchdog = start_head_watchdog(self.root, self.owner)
        self.report["head_watchdog_pid"] = self.head_watchdog.pid
        self.save()
        self.report["pki_preflight"] = generate_pki(self.root, self.owner, self.origin_ip, head["tailscale_ips"][0])
        self.authorized()
        config = {"role": "server", "lifetime_seconds": WATCHDOG_SECONDS, "data_transport": self.args.data_transport,
                  "bind_ip": "127.0.0.1" if self.args.data_transport == "ssh-forward" else self.origin_ip}
        staged = stage_origin(self.transport, self.worker, self.root, self.owner, config)
        self.remote_root = staged["task_dir"]
        self.report["origin_stage"] = staged
        require(staged.get("ssh_control_peer", {}).get("ip") == self.origin_ip, "stage_ssh_peer_changed")
        self.save()
        server = self.wait(False, lambda s: ready_snapshot(s) is not None)
        ready = ready_snapshot(server)
        require(split_endpoint(ready["listen"])[0] == config["bind_ip"], "server_actual_bind")
        require(ready["target"] == server["echo"]["listeners"]["upstream"], "server_actual_fixed_upstream")
        remote_server = split_endpoint(ready["listen"])
        remote_direct = split_endpoint(server["echo"]["listeners"]["direct"])
        ssh_spec = None
        if self.args.data_transport == "ssh-forward":
            # Hold two kernel-selected ports simultaneously, then close immediately before SSH bind.
            # A concurrent bind collision fails safely; never steal or kill another listener.
            reservations = []
            try:
                for _ in range(2):
                    sock = socket.socket()
                    sock.bind(("127.0.0.1", 0))
                    reservations.append(sock)
                local_ports = [s.getsockname()[1] for s in reservations]
            finally:
                for sock in reservations:
                    sock.close()
            self.direct_address = ("127.0.0.1", local_ports[0])
            server_address = ("127.0.0.1", local_ports[1])
            ssh_spec = {"ssh": self.args.ssh, "known_hosts": self.args.known_hosts, "worker": self.worker,
                        "expected_ssh_peer": {"ip": self.origin_ip, "port": 2222},
                        "forwards": [{"local": list(local), "remote": list(remote)} for local, remote in
                                     ((self.direct_address, remote_direct), (server_address, remote_server))]}
        else:
            self.direct_address, server_address = remote_direct, remote_server
        arm = {"cli": {"role": "client", "listen": "127.0.0.1:0", "server": endpoint(*server_address),
                       "server_name": self.origin_ip}, "ssh": ssh_spec}
        wrong_name = head["tailscale_ips"][0]
        negative_spec, correct_spec = server_identity_specs(arm["cli"], wrong_name)
        arm["cli"], arm["correct_server_name"] = negative_spec, correct_spec["server_name"]
        self.authorized()
        self.rpc(True, "arm", arm)
        client = self.wait(True, lambda s: ready_snapshot(s) is not None, 25)
        self.forward_address = split_endpoint(ready_snapshot(client)["listen"])
        require(self.forward_address[0] == "127.0.0.1", "forward_actual_loopback_bind")
        if ssh_spec:
            peer = client.get("ssh_forward", {}).get("ssh_control_peer") or {}
            require(peer.get("ip") == self.origin_ip and peer.get("port") == 2222, "data_ssh_actual_peer")
        self.report["actual_endpoints"] = {"remote_server": ready["listen"], "remote_direct_echo": endpoint(*remote_direct),
                                           "remote_upstream": ready["target"], "head_direct_route": endpoint(*self.direct_address),
                                           "head_forward_listener": endpoint(*self.forward_address), "ssh_forwards": ssh_spec["forwards"] if ssh_spec else []}
        self.report["ready_telemetry"] = {"server": server, "client": client}
        self.save()
        self.server_identity_control(arm, server_address, client)

    def server_identity_control(self, arm, server_address, negative_ready):
        control = {"status": "running", "correct_server_name": arm["correct_server_name"],
                   "wrong_server_name": arm["cli"]["server_name"], "server_endpoint": list(server_address),
                   "scope": "outside the 20 timed samples; no authenticated replay assertion",
                   "negative_client_ready": negative_ready, "client_epochs_maximum": 2,
                   "client_epoch_order": ["wrong_name", "correct_name"], "additional_processes": 0}
        self.report["controls"]["wrong_server_identity"] = control
        control["origin_before"] = self.wait(False, lambda s: (last_stats(s) or {}).get("active_streams") == 0 and
                                             s.get("echo", {}).get("active_connections") == 0)
        self.save()
        require(not CANCEL.is_set() and time.monotonic() < self.deadline, "run_cancel_or_deadline")
        control["tls_diagnostic"] = server_identity_probe(self.root, server_address, arm["cli"]["server_name"],
            min(5, self.args.request_timeout, max(.01, self.deadline - time.monotonic())))
        self.save()
        require(control["tls_diagnostic"]["status"] == "rejected", "identity_control_certificate_attribution")
        control["negative_stream"] = exchange(self.forward_address, payload(1024, self.args.seed ^ 69),
            min(8, self.args.request_timeout, max(.01, self.deadline - time.monotonic())))
        self.save()
        self.wait(True, lambda s: (last_stats(s) or {}).get("failed_streams", 0) >= 1 and
                  (last_stats(s) or {}).get("active_streams") == 0, 10)
        self.command(True, "correct-server-name")
        corrected = self.wait(True, lambda s: len(s.get("epochs", [])) == 2 and ready_snapshot(s) is not None)
        require(split_endpoint(ready_snapshot(corrected)["listen"]) == self.forward_address,
                "identity_control_local_listener_changed")
        mark = self.rpc(False, "status")
        count = len(mark.get("epochs", [{}])[-1].get("telemetry", {}).get("snapshots", []))
        # Require a new origin snapshot after the negative client was stopped, not stale ready counters.
        origin = self.wait(False, lambda s: len(s.get("epochs", [{}])[-1].get("telemetry", {}).get("snapshots", [])) > count and
                           (last_stats(s) or {}).get("active_streams") == 0 and s.get("echo", {}).get("active_connections") == 0)
        control.update(negative_client_final=corrected["epochs"][0], origin_after=origin,
                       correct_client_ready=corrected)
        self.save()
        validate_server_identity_rejection(control["tls_diagnostic"], control["negative_stream"],
            control["negative_client_final"], control["origin_before"], origin)
        control["status"] = "rejected_pending_correct_name_warmup"
        self.report["ready_telemetry"]["client"] = corrected
        self.save()

    def transfers(self):
        self.report["controls"]["warmup"] = exchange(self.forward_address, payload(1024, self.args.seed ^ 71), self.args.request_timeout)
        self.save()
        require(self.report["controls"]["warmup"]["status"] == "ok", "forward_warmup_failed")
        positive = self.wait(True, lambda s: (last_stats(s) or {}).get("authenticated_sessions", 0) >= 1 and
                             (last_stats(s) or {}).get("bytes_from_upstream", 0) >= self.report["controls"]["warmup"]["received_bytes"])
        validate_server_identity_warmup(self.report["controls"]["warmup"], positive)
        self.report["controls"]["wrong_server_identity"].update(status="verified", correct_name_warmup_client=positive)
        self.save()
        for row in self.report["planned_samples"]:
            self.authorized()
            require(not CANCEL.is_set() and time.monotonic() < self.deadline, "run_cancel_or_deadline")
            address = self.direct_address if row["route"] == "direct" else self.forward_address
            result = exchange(address, payload(row["payload_bytes"], row["payload_seed"]),
                              min(self.args.request_timeout, max(.01, self.deadline - time.monotonic())))
            self.report["samples"].append({**row, **result})
            self.save()
        require(len(self.report["samples"]) == 20 and all(s["status"] == "ok" for s in self.report["samples"]),
                "roundtrip_integrity_or_count_failure")
        self.report["after_benchmark_telemetry"] = {"server": self.rpc(False, "status"), "client": self.rpc(True, "status")}

    def controls(self):
        control = self.report["controls"]
        old, prefix = prefix_stream(self.forward_address, payload(4096, self.args.seed ^ 99), self.args.request_timeout)
        try:
            before = self.rpc(True, "status")["epochs"][-1]["identity"]
            stopped = self.command(False, "stop-server")
            broken = terminated_stream(old, 8)
            control["server_disconnect"] = {"prefix": prefix, "old_stream": broken, "server_after_stop": stopped}
            self.save()
            require(broken["terminated"], "old_stream_did_not_terminate")
            self.command(False, "start-server")
            restarted = self.wait(False, lambda s: len(s.get("epochs", [])) == 2 and ready_snapshot(s) is not None)
            first = ready_snapshot(self.report["ready_telemetry"]["server"])
            require(ready_snapshot(restarted)["listen"] == first["listen"], "restart_listener_changed")
            old.settimeout(3)
            try:
                n = old.send(b"no-replay-probe")
                observation = terminated_stream(old, 3)
                observation["post_restart_send_bytes"] = n
            except OSError as exc:
                observation = {"terminated": True, "observation": type(exc).__name__, "post_restart_send_bytes": 0}
            control["server_disconnect"]["old_stream_after_restart"] = observation
            require(observation["terminated"], "old_tcp_stream_replayed")
            fresh = exchange(self.forward_address, payload(1 << 20, self.args.seed ^ 101), self.args.request_timeout)
            after = self.wait(True, lambda s: (last_stats(s) or {}).get("session_reconnects", 0) >= 1)
            control["new_stream_reconnect"] = {"transfer": fresh, "client_process_unchanged": after["epochs"][-1]["identity"] == before,
                                              "actual_client_snapshot": last_stats(after), "existing_stream_resume_claimed": False}
            self.save()
            require(fresh["status"] == "ok" and control["new_stream_reconnect"]["client_process_unchanged"], "new_stream_reconnect_failed")
        finally:
            old.close()
        active, prefix = prefix_stream(self.forward_address, payload(4096, self.args.seed ^ 103), self.args.request_timeout)
        try:
            final_client = self.command(True, "finish")
            ended = terminated_stream(active, 8)
            listener_closed = False
            refusal = None
            try:
                with socket.create_connection(self.forward_address, timeout=1):
                    pass
            except OSError as exc:
                listener_closed, refusal = True, type(exc).__name__
            control["context_cancellation"] = {"prefix": prefix, "old_stream": ended, "listener_closed": listener_closed,
                                                "connect_error_type": refusal, "client_final": final_client}
            self.save()
            require(ended["terminated"] and listener_closed, "cancellation_did_not_close_resources")
            self.validate_final(final_client)
        finally:
            active.close()
        settled = self.wait(False, lambda s: (last_stats(s) or {}).get("active_streams") == 0 and s.get("echo", {}).get("active_connections") == 0)
        control["post_cancel_origin"] = settled
        expected_forward = sum(row["sent_bytes"] for row in self.report["samples"] if row["route"] == "forward")
        expected_forward += control["warmup"]["sent_bytes"] + control["new_stream_reconnect"]["transfer"]["sent_bytes"]
        expected_forward += control["server_disconnect"]["prefix"]["sent_bytes"] + prefix["sent_bytes"]
        expected_direct = sum(row["sent_bytes"] for row in self.report["samples"] if row["route"] == "direct")
        echo_rows = settled["echo"]["connections"]
        totals = {label: {key: sum(row[key] for row in echo_rows if row["listener"] == label)
                          for key in ("sent_bytes", "received_bytes")} for label in ("direct", "upstream")}
        client_stats = last_stats(final_client)
        verified = (totals["direct"]["sent_bytes"] == totals["direct"]["received_bytes"] == expected_direct and
                    totals["upstream"]["sent_bytes"] == totals["upstream"]["received_bytes"] == expected_forward and
                    client_stats["bytes_to_upstream"] == client_stats["bytes_from_upstream"] == expected_forward)
        control["byte_accounting"] = {"verified": verified, "expected_forward_application_bytes_each_direction": expected_forward,
                                      "expected_direct_application_bytes_each_direction": expected_direct,
                                      "origin_actual_socket_totals": totals, "actual_client_stats": client_stats,
                                      "excludes_tls_ssh_headers_and_readiness_zero_payload_channels": True}
        self.save()
        require(verified, "actual_byte_accounting_mismatch")

    @staticmethod
    def validate_final(status):
        require(status.get("final") and status.get("children_reaped") and not status.get("credential_cleanup_pending") and
                not status.get("error_code"), "supervisor_cleanup_failed")
        for epoch in status.get("epochs", []):
            capture = epoch["telemetry"]
            require(epoch["returncode"] == 0 and not capture["issues"] and not capture.get("partial_line_bytes") and
                    capture["snapshots"] and capture["snapshots"][-1]["event"] == "stopped", "cli_final_telemetry")
            require(capture["snapshots"][-1]["stats"]["active_streams"] == 0, "cli_active_after_cancel")

    def cleanup(self):
        for local, label in ((True, "head"), (False, "origin")):
            if (local and self.root is None) or (not local and self.remote_root is None):
                continue
            entry = {"requested_at": utc(), "erased": False}
            self.report["cleanup"][label] = entry
            try:
                status = self.rpc(local, "status")
                if not status.get("final"):
                    status = self.command(local, "finish", cleanup=True)
                entry["final"] = status
                try:
                    self.validate_final(status)
                    entry["validation_ok"] = True
                except Failure as exc:
                    entry["validation_ok"] = False
                    entry["validation_error_code"] = str(exc)
                deadline = time.monotonic() + 4
                while True:
                    try:
                        erased = self.rpc(local, "erase")
                        entry["erased"] = erased.get("erased", False)
                        if entry["erased"]:
                            break
                        require(erased.get("watchdog_alive") and time.monotonic() < deadline, "watchdog_stop_timeout")
                        if local and self.head_watchdog:
                            self.head_watchdog.wait(timeout=3)
                        else:
                            threading.Event().wait(.1)
                    except Failure as exc:
                        if str(exc) != "watchdog_still_alive" or time.monotonic() >= deadline:
                            raise
                        if local and self.head_watchdog:
                            self.head_watchdog.wait(timeout=3)
                        else:
                            threading.Event().wait(.1)
                entry["observed_at"] = utc()
            except BaseException as exc:
                entry["error_code"] = str(exc) if isinstance(exc, Failure) else type(exc).__name__
                entry["watchdog_expiry_cleanup_pending"] = True
            self.save()
        if self.head_watchdog:
            try:
                self.head_watchdog.wait(timeout=3)
            except subprocess.TimeoutExpired:
                pass
        if self.root is not None and self.root.exists() and self.head_watchdog is None:
            erase_credentials(self.root)
            shutil.rmtree(owned(self.root, self.owner))
            self.report["cleanup"]["head"] = {"erased": True, "before_watchdog_launch": True, "observed_at": utc()}

    def execute(self):
        try:
            self.discover()
            self.transfers()
            self.controls()
            self.report["status"] = "ok"
        except BaseException as exc:
            self.report["status"] = "failed"
            self.report["failure_code"] = str(exc) if isinstance(exc, Failure) else type(exc).__name__
        finally:
            self.cleanup()
            if any(not row.get("erased") or row.get("validation_ok") is False for row in self.report["cleanup"].values()):
                self.report["status"] = "failed"
                self.report.setdefault("failure_code", "cleanup_incomplete")
            self.report["ended_at"] = utc()
            self.report["rpc_measurements"] = {"calls": self.transport.calls, "peak_simultaneous_calls": self.transport.peak,
                                               "provenance": "Transport lock-protected active call counts; includes probes/control, not data streams"}
            self.save()
        return self.report


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--watch", action="store_true", help=argparse.SUPPRESS)
    mode.add_argument("--agent", choices=("status", "arm", "command", "erase"), help=argparse.SUPPRESS)
    mode.add_argument("--exec-cli", action="store_true", help=argparse.SUPPRESS)
    mode.add_argument("--exec-ssh", action="store_true", help=argparse.SUPPRESS)
    mode.add_argument("--exec-pki", action="store_true", help=argparse.SUPPRESS)
    mode.add_argument("--self-test", action="store_true", help="run boundary tests only; no SSH or subprocesses")
    p.add_argument("--task-dir", help=argparse.SUPPRESS)
    p.add_argument("--owner", help=argparse.SUPPRESS)
    p.add_argument("--parent-pid", type=int, help=argparse.SUPPRESS)
    p.add_argument("--spec", default="e001.json", help=argparse.SUPPRESS)
    p.add_argument("--source-root", type=Path, default=Path(__file__).resolve().parents[2])
    p.add_argument("--fabric", type=Path, help="prebuilt Linux fabric; default .reality-input/bin/fabric")
    p.add_argument("--pki-helper", type=Path, help="prebuilt pki v1 with client_auth; default .reality-input/bin/fabric-pki")
    p.add_argument("--fabric-sha256", help="required for network run: SHA256 from main's independently source-verified fabric build")
    p.add_argument("--pki-sha256", help="optional prebuilt helper SHA256 from verified build")
    p.add_argument("--channel-sha256", help="optional repaired channel.go SHA256 from verified source snapshot")
    p.add_argument("--data-transport", choices=("ssh-forward", "tailscale"), default="ssh-forward")
    p.add_argument("--studios", type=Path, default=Path("/root/mscompute/gradio-terminal/studios.json"))
    p.add_argument("--workers", type=Path, help="authorized registry; default .reality-input/authorized-workers.json")
    p.add_argument("--origin", help="select exactly one authorized worker key or host; otherwise probe registry")
    p.add_argument("--ssh", default=shutil.which("ssh"), help="absolute OpenSSH executable")
    p.add_argument("--known-hosts", help="existing strict known-hosts file; default OpenSSH trust store")
    p.add_argument("--out", type=Path, help="new private artifact directory (must not exist)")
    p.add_argument("--seed", type=int, default=20261207)
    p.add_argument("--deadline-seconds", type=int, default=950)
    p.add_argument("--request-timeout", type=float, default=30)
    p.add_argument("--probe-concurrency", type=int, default=4)
    return p


def main(argv=None):
    p = parser()
    args = p.parse_args(argv)
    if args.self_test:
        import importlib.util
        import unittest
        file = Path(__file__).with_name("test_forward_network.py")
        spec = importlib.util.spec_from_file_location("fabric_forward_boundary_tests", file)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        suite = unittest.defaultTestLoader.loadTestsFromModule(module)
        result = unittest.TextTestRunner(stream=sys.stderr, verbosity=2).run(suite)
        print(json.dumps({"schema_version": VERSION, "scope": "boundary selftests; no external benchmark",
                          "tests_run": result.testsRun, "failures": len(result.failures), "errors": len(result.errors),
                          "ok": result.wasSuccessful(), "observed_at": utc()}))
        return 0 if result.wasSuccessful() else 1
    if args.watch or args.agent or args.exec_cli or args.exec_ssh or args.exec_pki:
        if not args.task_dir or not args.owner:
            p.error("internal mode requires owned task-dir and owner")
        if args.watch:
            watchdog(args.task_dir, args.owner)
        elif args.agent:
            data = sys.stdin.buffer.read(65537)
            require(len(data) <= 65536, "agent_request_bound")
            print(json.dumps(agent(args.task_dir, args.owner, args.agent, json.loads(data or b"{}")), allow_nan=False))
        else:
            require(type(args.parent_pid) is int and args.parent_pid > 1 and re.fullmatch(r"(?:e[0-9]{3}|ssh)\.json", args.spec), "exec_arguments")
            exec_child(args)
        return 0
    if sys.platform != "linux":
        p.error("run on Linux HEAD via ms-offload")
    if not 60 <= args.deadline_seconds <= 1050 or not math.isfinite(args.request_timeout) or not 1 <= args.request_timeout <= 45:
        p.error("deadline must be 60..1050 seconds and request timeout 1..45 seconds")
    if not 1 <= args.probe_concurrency <= 4:
        p.error("probe concurrency must be 1..4")
    if not args.ssh or not Path(args.ssh).is_absolute() or not os.access(args.ssh, os.X_OK):
        p.error("--ssh must identify an absolute executable OpenSSH path")
    if not args.fabric_sha256:
        p.error("--fabric-sha256 is required for a network run; use main's independently source-verified build digest")
    for name in ("fabric_sha256", "pki_sha256", "channel_sha256"):
        value = getattr(args, name)
        if value is not None and not re.fullmatch(r"[0-9a-f]{64}", value):
            p.error("--" + name.replace("_", "-") + " must be 64 lowercase hexadecimal characters")
    if Path(args.ssh).name != "ssh":
        p.error("--ssh executable must be named ssh")
    if args.known_hosts and (not Path(args.known_hosts).is_absolute() or any(c in args.known_hosts for c in "\r\n\x00")):
        p.error("--known-hosts must be an absolute existing trust-store path")
    if args.known_hosts and not Path(args.known_hosts).is_file():
        p.error("--known-hosts must already exist")
    args.source_root = args.source_root.resolve()
    args.fabric = (args.fabric or args.source_root / ".reality-input/bin/fabric").resolve()
    args.pki_helper = (args.pki_helper or args.source_root / ".reality-input/bin/fabric-pki").resolve()
    args.workers = args.workers or args.source_root / ".reality-input/authorized-workers.json"
    args.out = (args.out or args.source_root / "artifacts/reality" / ("forward-network-" + uuid.uuid4().hex)).resolve()
    if args.out.exists():
        p.error("--out must be a new directory")
    args.out.mkdir(mode=0o700, parents=True)
    os.chmod(args.out, 0o700)
    os.umask(0o077)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: CANCEL.set())
    receipt = Run(args).execute()
    print(json.dumps(receipt, sort_keys=True, allow_nan=False))
    return 0 if receipt["status"] == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
