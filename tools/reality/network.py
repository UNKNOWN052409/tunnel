#!/usr/bin/env python3
"""Real Tailscale/TLS hypothesis runner. Stdlib only; run on the authorized head.

Prebuild fabric-lab and pki.go with the cluster toolchain, then invoke through
ms-offload. This program executes argv lists, never a local shell. OpenSSH's
remote command is a shlex-quoted, fixed Python entry point. No URLs or commands
are accepted from data files. Raw measurements are produced only by real runs.
"""
import argparse
import concurrent.futures
import ctypes
import datetime as dt
import fcntl
import hashlib
import ipaddress
import json
import math
import os
from pathlib import Path
import random
import re
import resource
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
import zlib
import http.client

VERSION = 1
DATASET_BYTES = 33_554_432
DATASET_SEED = 20261207
DATASET_DOMAIN = b"FABRIC realitylab dataset v1;seed=20261207"
TAIL_NETS = (ipaddress.ip_network("100.64.0.0/10"),
             ipaddress.ip_network("fd7a:115c:a1e0::/48"))
MAX_LOG = 4 << 20
MAX_BINARY = 128 << 20
MAX_RPC = 12 << 20
MAX_STAGE = DATASET_BYTES + MAX_BINARY + (4 << 20)
SSH_PORT = 2222
SAFE = re.compile(r"^[a-zA-Z0-9_.{}:%-]+$")
OWNED_NAME = re.compile(r"^[a-z][a-z0-9_-]{0,95}$")


def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False).encode()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def file_sha(file):
    h = hashlib.sha256()
    with open(file, "rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def read_text(file, default=""):
    try:
        return Path(file).read_text(encoding="utf-8").strip()
    except OSError:
        return default


def atomic_json(file, value):
    file = Path(file)
    file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary = file.with_name(file.name + "." + uuid.uuid4().hex + ".tmp")
    with open(temporary, "xb") as stream:
        os.chmod(temporary, 0o600)
        stream.write(canonical(value) + b"\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, file)
    descriptor = os.open(str(file.parent), os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def is_tail(value):
    try:
        address = ipaddress.ip_address(value)
        return any(address.version == prefix.version and address in prefix
                   for prefix in TAIL_NETS)
    except ValueError:
        return False


def authority(address, port, *, data_transport="direct"):
    if data_transport not in ("direct", "ssh-forward"):
        raise ValueError("unknown data transport")
    allowed = is_tail(address) if data_transport == "direct" else address == "127.0.0.1"
    if not allowed or type(port) is not int or not 20000 <= port <= 45000:
        raise ValueError("direct endpoints require Tailscale IPs; explicit ssh-forward endpoints require exact 127.0.0.1; bounded ports only")
    return ("[" + address + "]" if ":" in address else address) + ":" + str(port)


def tls_server_name_for_probe(probe, *, local=False, data_transport="direct"):
    """Use an observed Tailscale IP as the identity, independently of socket bind."""
    if data_transport not in ("direct", "ssh-forward"):
        raise ValueError("unsupported TLS identity transport")
    if data_transport == "ssh-forward" and not local:
        peer = probe.get("ssh_control_peer") or {}
        if (not probe.get("ssh_control_peer_is_tailscale") or not is_tail(peer.get("ip", ""))
                or type(peer.get("port")) is not int or peer["port"] != SSH_PORT):
            raise ValueError("forward TLS identity requires the observed authorized Tailscale SSH peer on port 2222")
        return peer["ip"]
    addresses = probe.get("tailscale_ips", [])
    if not addresses or not all(isinstance(ip, str) and is_tail(ip) for ip in addresses):
        raise ValueError("direct or HEAD TLS identity requires observed Tailscale interface IPs")
    return addresses[0]


def certificate_request_host(worker, probe, *, data_transport="direct"):
    server_name = tls_server_name_for_probe(probe, local=bool(worker.get("local")), data_transport=data_transport)
    addresses = probe.get("tailscale_ips", [])
    if not isinstance(addresses, list) or not all(isinstance(ip, str) and is_tail(ip) for ip in addresses):
        raise ValueError("certificate SANs must be observed Tailscale IPs")
    names = [] if worker.get("local") or ":" in worker["host"] else [worker["host"]]
    hostname = probe.get("hostname", "")
    if hostname and SAFE.fullmatch(hostname) and ":" not in hostname:
        names.append(hostname)
    return {"id": worker["cert_id"], "dns_names": sorted(set(names)),
            "ip_addresses": list(dict.fromkeys([server_name, *addresses]))}


def endpoint_tls_name(endpoint, *, data_transport="direct"):
    authority(endpoint["ip"], endpoint["port"], data_transport=data_transport)
    name = endpoint.get("server_name", endpoint["ip"] if data_transport == "direct" else None)
    if not isinstance(name, str) or not is_tail(name):
        raise ValueError("TLS ServerName must be an independently observed Tailscale IP, never loopback")
    if data_transport == "direct" and name != endpoint["ip"]:
        raise ValueError("direct TLS identity must match its Tailscale socket address")
    return name


def connect_verified_https(endpoint, context, timeout, *, data_transport="direct"):
    server_name = endpoint_tls_name(endpoint, data_transport=data_transport)
    if (context.verify_mode != ssl.CERT_REQUIRED or not context.check_hostname
            or context.minimum_version < ssl.TLSVersion.TLSv1_3):
        raise ValueError("CA/hostname verification and TLS1.3 are required")
    connection = http.client.HTTPSConnection(server_name, endpoint["port"], context=context, timeout=timeout)
    if data_transport == "direct":
        connection.connect()
    else:
        raw = socket.create_connection((endpoint["ip"], endpoint["port"]), timeout=timeout)
        try:
            connection.sock = context.wrap_socket(raw, server_hostname=server_name)
        except BaseException:
            raw.close()
            connection.close()
            raise
    return connection


def ssh_peer(debug):
    match = re.search(r"Connecting to [^\n]*?\[([^\]]+)\] port ([0-9]+)", debug)
    return {"ip": match.group(1), "port": int(match.group(2))} if match else None


def host_identity(probe):
    value = probe.get("host_identity_sha256", "")
    if not re.fullmatch(r"[0-9a-f]{64}", value) or value == sha(b"|"):
        return None
    return value


# This read-only probe is transmitted as Python source, with no secrets or shell.
PROBE_CODE = r'''
import hashlib, ipaddress, json, os, platform, shutil, socket, subprocess, time
from pathlib import Path

def text(p):
    try: return Path(p).read_text().strip()
    except OSError: return ""

def command(argv):
    try:
        r = subprocess.run(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                           stderr=subprocess.DEVNULL, timeout=4, check=False)
        return r.stdout.decode("utf-8", "replace") if r.returncode == 0 else ""
    except (OSError, subprocess.TimeoutExpired): return ""

ips, provenance = set(), []
if shutil.which("ip"):
    raw = command(["ip", "-j", "address", "show", "dev", "tailscale0"])
    try:
        for interface in json.loads(raw):
            for item in interface.get("addr_info", []): ips.add(item["local"])
        if ips: provenance.append("ip -j address show dev tailscale0")
    except (ValueError, KeyError, TypeError): pass
if shutil.which("tailscale"):
    for family in ("-4", "-6"):
        found = command(["tailscale", "ip", family]).split()
        ips.update(found)
        if found: provenance.append("tailscale ip " + family)
networks = [ipaddress.ip_network("100.64.0.0/10"), ipaddress.ip_network("fd7a:115c:a1e0::/48")]
verified = []
for value in ips:
    try:
        ip = ipaddress.ip_address(value)
        if any(ip.version == n.version and ip in n for n in networks): verified.append(str(ip))
    except ValueError: pass
verified.sort(key=lambda s: (":" in s, s))
try: affinity = sorted(os.sched_getaffinity(0))
except AttributeError: affinity = list(range(os.cpu_count() or 1))
memory = {}
for line in text("/proc/meminfo").splitlines():
    k, _, v = line.partition(":")
    try: memory[k] = int(v.split()[0]) * 1024
    except (ValueError, IndexError): pass
# Resolve cgroup mount roots and ancestors instead of assuming container root.
groups, mounts, samples = {}, [], []
for line in text("/proc/self/cgroup").splitlines():
    fields = line.split(":", 2)
    if len(fields) == 3:
        for controller in fields[1].split(","): groups[controller] = fields[2]
for line in text("/proc/self/mountinfo").splitlines():
    left, sep, right = line.partition(" - ")
    a, b = left.split(), right.split()
    if not sep or len(a) < 5 or len(b) < 3 or b[0] not in ("cgroup", "cgroup2"): continue
    for controller in ([""] if b[0] == "cgroup2" else b[2].split(",")):
        if controller not in groups: continue
        mount = Path(a[4])
        try: leaf = mount / Path(groups[controller]).relative_to(a[3])
        except ValueError: leaf = mount
        if ".." in leaf.parts: leaf = mount
        for directory in (leaf, *leaf.parents):
            if directory != mount and mount not in directory.parents: break
            if directory not in mounts: mounts.append(directory)
for directory in mounts:
    sample = {k: text(directory / k) for k in ("cpu.max", "memory.max", "memory.current", "pids.max", "pids.current")}
    quota, period = text(directory / "cpu.cfs_quota_us"), text(directory / "cpu.cfs_period_us")
    if quota and period: sample["cpu.max"] = (quota if int(quota) > 0 else "max") + " " + period
    limit, used = text(directory / "memory.limit_in_bytes"), text(directory / "memory.usage_in_bytes")
    if limit and used: sample.update({"memory.max": limit, "memory.current": used})
    samples.append(sample)
cpu, available, pids = float(len(affinity)), memory.get("MemAvailable"), None
for sample in samples:
    try:
        quota, period = sample.get("cpu.max", "").split()
        if quota != "max": cpu = min(cpu, float(quota) / float(period))
    except (ValueError, ZeroDivisionError): pass
    try:
        limit = sample.get("memory.max", "max")
        if limit and limit != "max" and int(limit) < (1 << 60):
            free = max(0, int(limit) - int(sample.get("memory.current") or 0))
            available = free if available is None else min(available, free)
    except ValueError: pass
    try:
        if sample.get("pids.max") not in (None, "", "max"):
            free = max(0, int(sample["pids.max"]) - int(sample.get("pids.current") or 0))
            pids = free if pids is None else min(pids, free)
    except ValueError: pass
identity = text("/etc/machine-id") + "|" + text("/proc/sys/kernel/random/boot_id")
print(json.dumps({"observed_at_unix_ns": time.time_ns(), "hostname": socket.gethostname(),
    "host_identity_sha256": hashlib.sha256(identity.encode()).hexdigest(),
    "host_identity_components_present": {"machine_id": bool(text("/etc/machine-id")), "boot_id": bool(text("/proc/sys/kernel/random/boot_id"))},
    "machine": platform.machine(), "system": platform.system(), "python": platform.python_version(),
    "tailscale_ips": verified, "tailscale_ip_provenance": provenance,
    "affinity_cpus": len(affinity), "effective_cpu_limit": cpu,
    "memory_available_bytes": available, "pids_available": pids,
    "cgroup_accounting_observed": bool(samples), "load_average": list(os.getloadavg()),
    "memory_pressure": text("/proc/pressure/memory"), "cpu_pressure": text("/proc/pressure/cpu")}, sort_keys=True))
'''

# A fixed, framed, allowlisted SSH-stdin stager; keys never enter argv/stdout.
STAGE_CODE = r'''
import hashlib, json, os, re, sys, tempfile
from pathlib import Path
header = sys.stdin.buffer.readline(65537)
if len(header) > 65536 or not header.endswith(b"\n"): raise ValueError("stage header limit")
meta = json.loads(header)
owner = meta["owner"]
if not re.fullmatch(r"[0-9a-f]{32}", owner): raise ValueError("invalid owner")
allowed = {"agent.py", "fabric-lab", "dataset.bin", "ca.pem", "secret", "server.pem", "server.key"}
files = meta["files"]
if {f["name"] for f in files} != allowed or len(files) != len(allowed): raise ValueError("stage allowlist")
if sum(f["size"] for f in files) > 171966464: raise ValueError("stage byte limit")
root = Path(tempfile.mkdtemp(prefix="fabric-reality-" + owner[:12] + "-"))
os.chmod(root, 0o700)
(root / "owner").write_text(owner)
os.chmod(root / "owner", 0o600)
public = {}
for f in files:
    name, remaining = f["name"], f["size"]
    if type(remaining) is not int or remaining < 0 or remaining > 134217728: raise ValueError("file byte limit")
    h = hashlib.sha256()
    fd = os.open(str(root / name), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o700 if name == "fabric-lab" else 0o600)
    with os.fdopen(fd, "wb") as stream:
        while remaining:
            data = sys.stdin.buffer.read(min(1 << 20, remaining))
            if not data: raise ValueError("truncated stage")
            stream.write(data); h.update(data); remaining -= len(data)
        stream.flush(); os.fsync(stream.fileno())
    if h.hexdigest() != f["sha256"]: raise ValueError("stage digest mismatch")
    if name not in ("secret", "server.key"): public[name] = h.hexdigest()
    if name == "dataset.bin": os.chmod(root / name, 0o400)
if sys.stdin.buffer.read(1): raise ValueError("trailing stage bytes")
print(json.dumps({"task_dir": str(root), "owner": owner, "sha256": public,
                  "staged_payload_bytes": sum(f["size"] for f in files),
                  "dataset_mode": "0400", "secret_mode": "0600"}, sort_keys=True))
'''


def owned_root(task_dir, owner):
    root = Path(task_dir)
    if (not re.fullmatch(r"[0-9a-f]{32}", owner) or not root.is_absolute()
            or root.is_symlink() or root.parent.resolve() != Path(tempfile.gettempdir()).resolve()
            or not root.name.startswith("fabric-reality-" + owner[:12] + "-")):
        raise ValueError("task directory is outside the owned temporary namespace")
    info = root.stat()
    if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise ValueError("task directory ownership or mode changed")
    if (root / "owner").is_symlink() or (root / "owner").read_text() != owner:
        raise ValueError("task directory fencing token differs")
    return root


def proc_identity(pid):
    try:
        raw = Path("/proc", str(pid), "stat").read_text()
        fields = raw[raw.rfind(")") + 2:].split()
        return {"pid": int(pid), "start_ticks": int(fields[19]),
                "cpu_seconds": (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK"),
                "uid": Path("/proc", str(pid)).stat().st_uid,
                "boot_id": read_text("/proc/sys/kernel/random/boot_id"),
                "command_sha256": sha(Path("/proc", str(pid), "cmdline").read_bytes())}
    except (OSError, ValueError, IndexError):
        return None


def same_process(record):
    current = proc_identity(record["pid"])
    return current is not None and all(current.get(k) == record.get(k)
                                      for k in ("pid", "start_ticks", "uid", "boot_id", "command_sha256"))


def stop_child(child, record):
    # Only this watchdog's unreaped child, fenced by /proc start ticks and cmdline.
    for sig, seconds in ((signal.SIGINT, 6), (signal.SIGTERM, 3), (signal.SIGKILL, 2)):
        if child.poll() is not None:
            return
        if not same_process(record):
            if child.poll() is not None: return
            raise RuntimeError("PID identity changed; refusing signal")
        try:
            os.killpg(child.pid, sig)
        except ProcessLookupError:
            child.wait(timeout=seconds)
            return
        try:
            child.wait(timeout=seconds)
            return
        except subprocess.TimeoutExpired:
            pass


def forward_command(root, spec):
    """Only a HEAD IPv4 loopback -> remote IPv4 loopback SSH local forward."""
    if spec.get("kind") != "ssh-forward" or spec.get("data_transport") != "ssh-forward":
        raise ValueError("SSH forwarding requires an explicit typed transport")
    worker, peer = spec["worker"], spec["expected_ssh_peer"]
    if (worker.get("local") or not is_tail(peer.get("ip", ""))
            or type(peer.get("port")) is not int or peer["port"] != SSH_PORT
            or not re.fullmatch(r"[0-9a-f]{64}", spec.get("remote_host_identity_sha256", ""))):
        raise ValueError("forward target must have an observed host identity and authorized Tailscale SSH peer on port 2222")
    local = authority("127.0.0.1", spec["local_port"], data_transport="ssh-forward")
    remote = authority("127.0.0.1", spec["remote_port"], data_transport="ssh-forward")
    executable = spec.get("ssh_executable", "ssh")
    if not isinstance(executable, str) or Path(executable).name != "ssh" or any(c.isspace() for c in executable):
        raise ValueError("forward SSH executable must be ssh or an absolute ssh path")
    if executable != "ssh" and not Path(executable).is_absolute():
        raise ValueError("relative SSH executable path is not allowed")
    known_hosts = spec.get("known_hosts")
    if known_hosts is not None and (not isinstance(known_hosts, str) or not Path(known_hosts).is_absolute()
                                    or any(c in known_hosts for c in "\n\r\x00")):
        raise ValueError("forward known-hosts path must be absolute")
    prefix = Transport(executable, known_hosts).ssh_prefix(worker)
    # Ignore config-defined forwards, proxies, commands and connection sharing. Keep
    # the exact roster alias for host-key verification while pinning the probed peer.
    prefix = ["-oClearAllForwardings=no" if item == "-oClearAllForwardings=yes" else item for item in prefix]
    alias = "[" + worker["host"] + "]:" + str(SSH_PORT)
    return [prefix[0], "-F", "/dev/null", *prefix[1:-1],
            "-oHostname=" + peer["ip"], "-oHostKeyAlias=" + alias, "-oCheckHostIP=no",
            "-oCanonicalizeHostname=no", "-oExitOnForwardFailure=yes", "-oGatewayPorts=no",
            "-oCompression=no", "-oEscapeChar=none", "-N", "-L", local + ":" + remote, prefix[-1]]


def client_timeout_spec(control, request_timeout_seconds, chunk_timeout_seconds=15):
    """Pin total chunk attempts independently of discovery/data phase timeouts."""
    if type(chunk_timeout_seconds) is not int or not 1 <= chunk_timeout_seconds <= 600:
        raise ValueError("chunk timeout must be an integer from 1 to 600 seconds")
    timing = {"request_timeout": str(request_timeout_seconds) + "s",
              "chunk_timeout": str(chunk_timeout_seconds) + "s"}
    if control == "timeout":
        timing.update(request_timeout="1s", setup_timeout="15s")
    return timing


def lab_command(root, spec):
    mode = spec.get("data_transport", "direct")
    if mode not in ("direct", "ssh-forward"):
        raise ValueError("unsupported data transport")
    if spec.get("kind") == "ssh-forward":
        return forward_command(root, spec)
    if spec.get("kind") == "server":
        ip, port = spec["bind"], spec["port"]
        authority(ip, port, data_transport=mode)
        command = [str(root / "fabric-lab"), "serve", "--dataset", str(root / "dataset.bin"),
                   "--listen", authority(ip, port, data_transport=mode), "--cert", str(root / "server.pem"),
                   "--key", str(root / "server.key"), "--secret-file", str(root / "secret"),
                   "--max-object-bytes", str(DATASET_BYTES), "--chunk-bytes", "262144",
                   "--max-concurrent", "8"]
        faults = spec.get("faults", {})
        for key, flag in (("delay", "--fault-delay-before-body"),
                          ("drop_bytes", "--fault-drop-after-bytes"),
                          ("drop_first", "--fault-drop-first")):
            if key in faults:
                value = faults[key]
                if key == "delay":
                    if value != "3s": raise ValueError("unsupported controlled delay")
                elif type(value) is not int or not 0 <= value <= DATASET_BYTES:
                    raise ValueError("controlled fault out of bounds")
                command.extend((flag, str(value)))
        return command
    if spec.get("kind") != "client":
        raise ValueError("unsupported typed lab process")
    h, workload = spec["hypothesis"], spec["workload"]
    if h not in ("H1", "H2", "H3") or workload not in ("full", "query"):
        raise ValueError("invalid hypothesis/workload")
    chunk_timeout = spec.get("chunk_timeout", "15s")
    if not isinstance(chunk_timeout, str) or not re.fullmatch(r"[1-9][0-9]{0,2}s", chunk_timeout) or not 1 <= int(chunk_timeout[:-1]) <= 600:
        raise ValueError("invalid typed chunk timeout")
    endpoints = spec["endpoints"]
    if not 2 <= len(endpoints) <= 8:
        raise ValueError("comparison requires two to eight endpoints")
    origins = ["https://" + authority(item["ip"], item["port"], data_transport=mode) for item in endpoints]
    server_names = [endpoint_tls_name(item, data_transport=mode) for item in endpoints]
    directory = root / spec["name"]
    if not OWNED_NAME.fullmatch(spec["name"]):
        raise ValueError("invalid client directory name")
    directory.mkdir(mode=0o700, exist_ok=True)
    output = directory / "output"
    output.mkdir(mode=0o700, exist_ok=True)
    cache_name = spec.get("cache_name", spec["name"] + "-cache")
    if not OWNED_NAME.fullmatch(cache_name):
        raise ValueError("invalid cache name")
    command = [str(root / "fabric-lab"), "run", "--endpoints", ",".join(origins),
               "--ca", str(root / "ca.pem"), "--secret-file", str(root / "secret"),
               "--reference-file", str(root / "dataset.bin"), "--expected-sha256", spec["dataset_sha256"],
               "--hypothesis", h, "--workload", workload, "--reps", "1", "--seed", str(spec["seed"]),
               "--min-byte", "31", "--max-byte", "197", "--request-timeout", spec["request_timeout"],
               "--run-timeout", str(spec["run_timeout_seconds"]) + "s",
               "--chunk-timeout", chunk_timeout, "--concurrency", "4",
               "--attempts", "3", "--max-object-bytes", str(DATASET_BYTES),
               "--chunk-memory-bytes", str(8 << 20), "--cache-dir", str(root / cache_name),
               "--output-dir", str(output)]
    if "setup_timeout" in spec:
        command.extend(("--setup-timeout", spec["setup_timeout"]))
    if mode == "ssh-forward":
        command.extend(("--server-names", ",".join(server_names)))
    if spec.get("resume"):
        command.append("--resume")
    if spec.get("checkpoint"):
        command.extend(("--checkpoint-after-chunks", "8"))
    return command


def child_limits(parent_pid):
    # Linux parent-death signal closes the orphan window if a watchdog is killed.
    # This function runs in a single-threaded watchdog's child before exec, never a shell.
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(1, int(signal.SIGKILL), 0, 0, 0) != 0:
        os._exit(125)
    if os.getppid() != parent_pid:
        os._exit(125)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    descriptor_limit = min(128, hard) if hard != resource.RLIM_INFINITY else 128
    resource.setrlimit(resource.RLIMIT_NOFILE, (descriptor_limit, descriptor_limit))
    # Full-object artifacts need 32 MiB; logs also have a tighter watchdog limit.
    resource.setrlimit(resource.RLIMIT_FSIZE, (DATASET_BYTES + (1 << 20), DATASET_BYTES + (1 << 20)))


def watchdog(root, owner, name):
    root = owned_root(root, owner)
    directory = root / name
    spec = json.loads((directory / "spec.json").read_text())
    command = lab_command(root, spec)
    atomic_json(directory / "command.json", {"argv": command,
        "sha256": sha(b"\0".join(arg.encode("utf-8") for arg in command) + b"\0")})
    os.umask(0o077)
    started, monotonic = utc(), time.monotonic()
    parent_pid = os.getpid()
    with open(directory / "stdout", "xb") as out, open(directory / "stderr", "xb") as err:
        child = subprocess.Popen(command, cwd=str(root), stdin=subprocess.DEVNULL,
                                 stdout=out, stderr=err, start_new_session=True,
                                 env={**os.environ, "GOMAXPROCS": "2", "GOMEMLIMIT": "64MiB"},
                                 preexec_fn=lambda: child_limits(parent_pid))
        record = proc_identity(child.pid)
        if record is None:
            child.wait()
            raise RuntimeError("child exited before PID identity was recorded")
        atomic_json(directory / "pid.json", record)
        reason = None
        observed_forward = None
        try:
            while child.poll() is None:
                if spec["kind"] == "ssh-forward" and observed_forward is None:
                    with open(directory / "stderr", "rb") as stream:
                        debug = stream.read(MAX_LOG).decode("utf-8", "replace")
                    peer = ssh_peer(debug)
                    if peer is not None and peer != spec["expected_ssh_peer"]:
                        reason = "SSH forward peer differs from pinned authorized peer"; break
                    if peer is not None and "Authenticated to " in debug:
                        observed_forward = {"observed_at": utc(), "ssh_control_peer": peer,
                            "authenticated": True, "strict_host_key_checking": True,
                            "ssh_alias": spec["worker"]["host"], "ssh_port": SSH_PORT,
                            "local_bind": authority("127.0.0.1", spec["local_port"], data_transport="ssh-forward"),
                            "remote_target": authority("127.0.0.1", spec["remote_port"], data_transport="ssh-forward"),
                            "pid_identity": record, "expected_remote_host_identity_sha256": spec["remote_host_identity_sha256"],
                            "provenance": "actual OpenSSH -v TCP peer and authentication; exact roster alias host-key check; explicit loopback -L only"}
                        atomic_json(directory / "forward.json", observed_forward)
                    if time.monotonic() - monotonic >= 14 and observed_forward is None:
                        reason = "SSH forward authentication/peer observation deadline"; break
                if (directory / "stop").exists(): reason = "owned stop request"; break
                if time.monotonic() - monotonic >= spec["lifetime_seconds"]:
                    reason = "bounded process lifetime reached"; break
                if max((directory / "stdout").stat().st_size, (directory / "stderr").stat().st_size) > MAX_LOG:
                    reason = "raw log byte limit reached"; break
                time.sleep(0.1)
        finally:
            stop_child(child, record)
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
        artifact = None
        output = root / spec["name"] / "output" / ("r001-" + spec.get("hypothesis", "") + ".bin")
        if spec["kind"] == "client" and spec.get("workload") == "full" and output.is_file():
            if output.is_symlink() or output.stat().st_size > DATASET_BYTES:
                raise ValueError("full output size/type bound violated")
            artifact = {"bytes": output.stat().st_size, "sha256": file_sha(output)}
        cache = None
        if spec["kind"] == "client" and spec.get("hypothesis") == "H2":
            cache_name = spec.get("cache_name", spec["name"] + "-cache")
            manifest = root / cache_name / "resume.json"
            if manifest.is_file() and not manifest.is_symlink() and manifest.stat().st_size <= (2 << 20):
                value = json.loads(manifest.read_text())
                cache = {"resume_manifest_sha256": file_sha(manifest),
                         "completed_chunks": sum(v is True for v in value.get("completed", [])),
                         "object_sha256": value.get("object", {}).get("object_sha256"),
                         "writer_lock_exists": (root / cache_name / "writer.lock").exists()}
        atomic_json(directory / "exit.json", {"started_at": started, "ended_at": utc(),
            "returncode": child.returncode, "termination_reason": reason, "pid_identity": record,
            "process_tree_cpu_seconds": usage.ru_utime + usage.ru_stime,
            "cpu_provenance": "watchdog wait4/RUSAGE_CHILDREN for its single " + ("ssh forward child; whole tunnel lifetime, not per-task attribution" if spec["kind"] == "ssh-forward" else "fabric-lab child; includes startup/reference hashing"),
            "maxrss_bytes": usage.ru_maxrss * 1024 if sys.platform.startswith("linux") else None,
            "full_artifact": artifact, "cache": cache})


def agent(action, task_dir, owner, request):
    root = owned_root(task_dir, owner)
    if action == "launch":
        spec = request["spec"]
        name = spec["name"]
        if not OWNED_NAME.fullmatch(name) or spec.get("kind") not in ("server", "client", "ssh-forward"):
            raise ValueError("invalid process identity")
        if type(spec["lifetime_seconds"]) is not int or not 1 <= spec["lifetime_seconds"] <= 14400:
            raise ValueError("process lifetime out of bounds")
        # Validate before creating a process directory or starting a watchdog.
        if spec["kind"] != "client": lab_command(root, spec)
        directory = root / name
        if directory.exists():
            existing = json.loads((directory / "spec.json").read_text())
            if existing != spec: raise ValueError("process ID already has a different spec")
            return {"status": "existing", "name": name}
        directory.mkdir(mode=0o700)
        atomic_json(directory / "spec.json", spec)
        with open(directory / "watchdog.log", "xb") as log:
            process = subprocess.Popen([sys.executable, str(root / "agent.py"), "--watch", name,
                "--task-dir", str(root), "--owner", owner], cwd=str(root), stdin=subprocess.DEVNULL,
                stdout=log, stderr=log, start_new_session=True, close_fds=True)
        identity = proc_identity(process.pid)
        if identity is not None: atomic_json(directory / "watchdog.json", identity)
        return {"status": "launched", "name": name, "watchdog_pid": process.pid}
    if action == "collect":
        name = request["name"]
        if not OWNED_NAME.fullmatch(name): raise ValueError("invalid process identity")
        directory = root / name
        answer = {"name": name, "observed_at": utc(), "exit": None, "pid": None}
        for key, filename in (("exit", "exit.json"), ("pid", "pid.json"), ("forward", "forward.json"),
                              ("spec", "spec.json"), ("command", "command.json")):
            if (directory / filename).is_file(): answer[key] = json.loads((directory / filename).read_text())
        answer["raw_streams"] = {}
        for key in ("stdout", "stderr", "watchdog.log"):
            file = directory / key
            data = b""
            if file.is_file():
                with open(file, "rb") as stream: data = stream.read(MAX_LOG + 1)
            answer[key] = data[:MAX_LOG].decode("utf-8", "replace")
            answer["raw_streams"][key] = {"captured_bytes": min(len(data), MAX_LOG),
                "truncated": len(data) > MAX_LOG, "captured_sha256": sha(data[:MAX_LOG])}
        answer["live_process"] = bool(answer["pid"] and same_process(answer["pid"]))
        return answer
    if action == "stop":
        names = request.get("names")
        if names is None:
            names = [p.name for p in root.iterdir() if p.is_dir() and not p.is_symlink() and (p / "spec.json").is_file()]
        for name in names:
            if not OWNED_NAME.fullmatch(name): raise ValueError("invalid process identity")
            directory = root / name
            if directory.is_symlink() or not (directory / "spec.json").is_file():
                raise ValueError("stop target is not an owned process")
            (directory / "stop").touch(mode=0o600, exist_ok=True)
        def pending_process(name):
            directory = root / name
            if (directory / "exit.json").exists(): return False
            for filename in ("pid.json", "watchdog.json"):
                file = directory / filename
                if file.is_file() and same_process(json.loads(file.read_text())): return True
            # A killed watchdog kills its child through Linux PDEATHSIG; no invented exit record.
            return False
        deadline = time.monotonic() + 14
        pending = list(names)
        while pending and time.monotonic() < deadline:
            pending = [n for n in pending if pending_process(n)]
            if pending: time.sleep(0.1)
        return {"stopped": [n for n in names if n not in pending], "pending": pending, "observed_at": utc()}
    if action == "clear-client-artifacts":
        name = request["name"]
        if not OWNED_NAME.fullmatch(name): raise ValueError("invalid process identity")
        directory = root / name
        spec = json.loads((directory / "spec.json").read_text())
        if spec["kind"] != "client" or not (directory / "exit.json").is_file():
            raise ValueError("client has not exited")
        pid = json.loads((directory / "pid.json").read_text())
        if same_process(pid): raise ValueError("client is still running")
        # Remove only fixed, owned cache/output directories, after collecting digests.
        for target in (directory / "output", root / spec.get("cache_name", name + "-cache")):
            if target.exists():
                if target.is_symlink() or root not in target.resolve().parents:
                    raise ValueError("artifact directory escaped task root")
                shutil.rmtree(target)
        return {"cleared": name}
    if action == "erase-credentials":
        stopped = agent("stop", str(root), owner, {})
        if stopped["pending"]: return {"erased": False, "pending": stopped["pending"]}
        for filename in ("secret", "server.key"):
            path = root / filename
            if path.is_symlink(): raise ValueError("credential path became a symlink")
            path.unlink(missing_ok=True)
        return {"erased": True, "task_dir": str(root)}
    raise ValueError("unsupported fixed agent action")


class RPCError(RuntimeError):
    pass


class Transport:
    def __init__(self, ssh, known_hosts=None):
        self.ssh, self.known_hosts = ssh, known_hosts
        self.lock = threading.Lock()
        self.active = self.peak = self.calls = self.staged_bytes = 0

    def ssh_prefix(self, worker):
        host, user = worker["host"], worker.get("user", "")
        if not SAFE.fullmatch(host) or host.startswith("-") or int(worker["port"]) != SSH_PORT:
            raise ValueError("invalid authorized SSH alias/port")
        if user and (not re.fullmatch(r"[A-Za-z0-9_.-]+", user) or user.startswith("-")):
            raise ValueError("invalid authorized SSH user")
        command = [self.ssh, "-v", "-T", "-p", str(SSH_PORT), "-oBatchMode=yes", "-oConnectTimeout=6",
                   "-oConnectionAttempts=1", "-oStrictHostKeyChecking=yes", "-oForwardAgent=no",
                   "-oClearAllForwardings=yes", "-oPermitLocalCommand=no", "-oControlMaster=no",
                   "-oControlPath=none", "-oProxyCommand=none", "-oProxyJump=none",
                   "-oServerAliveInterval=5", "-oServerAliveCountMax=2"]
        if self.known_hosts:
            command.append("-oUserKnownHostsFile=" + str(self.known_hosts))
        command.append((user + "@" if user else "") + host)
        return command

    def call(self, worker, python_args, *, data=None, stdin=None, timeout=30):
        argv = [sys.executable, *python_args] if worker.get("local") else (
            self.ssh_prefix(worker) + [shlex.join(["python3", *python_args])])
        with self.lock:
            self.active += 1
            self.calls += 1
            self.peak = max(self.peak, self.active)
        try:
            # Spool SSH responses to private files before bounded reads; remote logs cannot exhaust RAM.
            with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
                options = {"stdout": output, "stderr": errors, "timeout": timeout,
                           "check": False, "shell": False}
                if stdin is None:
                    options["input"] = data if data is not None else b""
                else:
                    options["stdin"] = stdin
                result = subprocess.run(argv, **options)
                if output.tell() > MAX_RPC or errors.tell() > MAX_LOG:
                    raise RPCError("bounded SSH/Python response size exceeded")
                output.seek(0); errors.seek(0)
                stdout, stderr = output.read(MAX_RPC + 1), errors.read(MAX_LOG + 1)
            if result.returncode:
                # Never copy the registry or request payload into an exception.
                raise RPCError("SSH/Python rc=%d: %s" %
                               (result.returncode, stderr[-3000:].decode("utf-8", "replace")))
            answer = json.loads(stdout)
            if not worker.get("local") and isinstance(answer, dict):
                debug = stderr.decode("utf-8", "replace")
                peer = ssh_peer(debug)
                answer["ssh_control_peer"] = peer
                answer["ssh_control_peer_is_tailscale"] = bool(peer and is_tail(peer["ip"]) and peer["port"] == SSH_PORT)
                answer["ssh_control_provenance"] = "OpenSSH -v actual TCP connection address; strict known-host verification; no ProxyJump/ProxyCommand/multiplexing"
            return answer
        except subprocess.TimeoutExpired as exc:
            raise RPCError("SSH/Python deadline expired after %ss" % timeout) from exc
        finally:
            with self.lock:
                self.active -= 1

    def probe(self, worker):
        started = utc()
        try:
            value = self.call(worker, ["-c", PROBE_CODE], timeout=24)
            value.update({"reachable": True, "probe_started_at": started, "probe_ended_at": utc(),
                          "ssh_alias": None if worker.get("local") else worker["host"],
                          "ssh_port": None if worker.get("local") else SSH_PORT})
            return value
        except (OSError, ValueError, RPCError) as exc:
            return {"reachable": False, "probe_started_at": started, "probe_ended_at": utc(),
                    "error": str(exc), "ssh_alias": worker["host"], "ssh_port": SSH_PORT}

    def stage(self, worker, owner, sources, private):
        entries = []
        for name, file in sources.items():
            size = Path(file).stat().st_size
            entries.append({"name": name, "size": size, "sha256": file_sha(file)})
        if sum(v["size"] for v in entries) > MAX_STAGE:
            raise ValueError("staging payload exceeds budget")
        # Framed stdin avoids scp, external object stores, URL fetches and command secrets.
        with tempfile.TemporaryFile(dir=private) as payload:
            payload.write(canonical({"owner": owner, "files": entries}) + b"\n")
            for entry in entries:
                with open(sources[entry["name"]], "rb") as source:
                    shutil.copyfileobj(source, payload, 1 << 20)
            size = payload.tell()
            payload.seek(0)
            answer = self.call(worker, ["-c", STAGE_CODE], stdin=payload, timeout=180)
        for name in ("agent.py", "fabric-lab", "dataset.bin", "ca.pem", "server.pem"):
            expected = next(e["sha256"] for e in entries if e["name"] == name)
            if answer.get("sha256", {}).get(name) != expected:
                raise RPCError("staged public file digest differs: " + name)
        with self.lock:
            self.staged_bytes += size
        return answer

    def agent(self, worker, stage, owner, action, request=None, timeout=30):
        return self.call(worker, [stage["task_dir"] + "/agent.py", "--agent", action,
            "--task-dir", stage["task_dir"], "--owner", owner],
            data=canonical(request or {}), timeout=timeout)


def roster(studios, workers):
    configs, evidence, diagnostics = [], [], []
    for file, kind in ((studios, "studios"), (workers, "workers")):
        try:
            raw = Path(file).read_bytes()
            if len(raw) > (4 << 20): raise ValueError("registry exceeds 4 MiB")
            value = json.loads(raw.decode("utf-8-sig"))
            configs.append(value)
            evidence.append({"path": str(file), "kind": kind, "sha256": sha(raw), "read_at": utc()})
        except (OSError, ValueError) as exc:
            configs.append({})
            diagnostics.append({"path": str(file), "status": "unreadable", "error_type": type(exc).__name__})
    staged = configs[1]
    defaults = staged.get("defaults", {}) if isinstance(staged, dict) else {}
    worker_rows = staged if isinstance(staged, list) else staged.get("workers", []) if isinstance(staged, dict) else []
    if not isinstance(worker_rows, list): worker_rows = []
    explicit_hosts = {str(row.get("host", "")) for row in worker_rows if isinstance(row, dict)}
    suffixes = {h.split(".", 1)[1] for h in explicit_hosts if "." in h and h.endswith(".ts.net")}
    tailnet = defaults.get("tailnet") or (next(iter(suffixes)) if len(suffixes) == 1 else None)
    found, denied = {}, set()
    for index, config in enumerate(configs):
        rows = config if isinstance(config, list) else config.get("studios" if index == 0 else "workers", []) if isinstance(config, dict) else []
        if not isinstance(rows, list):
            diagnostics.append({"status": "invalid_registry_rows", "index": index})
            continue
        for row in rows:
            if not isinstance(row, dict): continue
            name = str(row.get("name", ""))
            if row.get("local") is True or (index == 0 and name in ("vps-head", "local")):
                continue  # HEAD is probed directly, never converted to an invented SSH address.
            explicit = row.get("host") or row.get("ts_host")
            host = str(explicit or ("ms-" + name if name else ""))
            alias_source = "explicit host/ts_host" if explicit else "studios name convention"
            if index == 0 and "." not in host and ":" not in host and "{{" not in host and tailnet:
                qualified = host + "." + str(tailnet)
                if qualified in explicit_hosts or not explicit:
                    host, alias_source = qualified, alias_source + "; authorized tailnet suffix"
            try:
                user = str(row.get("user", defaults.get("user", "ms-terminal") if index == 0 else defaults.get("user", "")))
                port = row.get("ssh_port", row.get("port", defaults.get("port", SSH_PORT)))
                if row.get("authorized") is False or row.get("enabled") is False:
                    denied.add(host)
                    continue
                if type(port) is not int or port != SSH_PORT:
                    diagnostics.append({"host": host, "status": "excluded_non_2222_port"})
                    continue
                if not SAFE.fullmatch(host) or host.startswith("-") or not host:
                    raise ValueError("invalid SSH alias")
                if user and (not re.fullmatch(r"[A-Za-z0-9_.-]+", user) or user.startswith("-")):
                    raise ValueError("invalid SSH user")
                key = (user + "@" if user else "") + host + ":2222"
                found[key] = {"key": key, "host": host, "user": user, "port": SSH_PORT,
                              "local": False, "name": name or host, "alias_source": alias_source}
            except (ValueError, TypeError):
                diagnostics.append({"status": "invalid_entry", "registry_index": index})
    found = {key: value for key, value in found.items() if value["host"] not in denied}
    return found, {"registries": evidence, "diagnostics": diagnostics,
                   "authorized_ssh_aliases": [found[k] for k in sorted(found)], "observed_at": utc()}


def eligible(probe, head=False, data_transport="direct"):
    if data_transport not in ("direct", "ssh-forward"):
        return False
    if not probe.get("reachable") or probe.get("system") != "Linux":
        return False
    if (data_transport == "direct" or head) and not probe.get("tailscale_ips"):
        return False
    if data_transport == "ssh-forward" and host_identity(probe) is None:
        return False
    if not head:
        peer = probe.get("ssh_control_peer") or {}
        if (not probe.get("ssh_control_peer_is_tailscale") or not is_tail(peer.get("ip", ""))
                or type(peer.get("port")) is not int or peer["port"] != SSH_PORT):
            return False
    if probe.get("effective_cpu_limit", 0) < 0.25:
        return False
    available = probe.get("memory_available_bytes")
    if available is None or available < ((384 if head else 256) << 20):
        return False
    if probe.get("pids_available") is not None and probe["pids_available"] < 12:
        return False
    return True


def select_origins(candidates, head_probe, count, data_transport="direct"):
    if data_transport not in ("direct", "ssh-forward") or not 1 <= count <= 4:
        raise ValueError("origin selection transport/count out of bounds")
    selected, used_ips = [], set(head_probe.get("tailscale_ips", []))
    used_hosts, used_peers = {host_identity(head_probe)}, set()
    for worker, probe in candidates:
        if not eligible(probe, data_transport=data_transport): continue
        if data_transport == "ssh-forward":
            identity, peer = host_identity(probe), probe["ssh_control_peer"]["ip"]
            if identity in used_hosts or peer in used_peers: continue
            used_hosts.add(identity); used_peers.add(peer)
        else:
            identity = set(probe["tailscale_ips"])
            if identity & used_ips: continue
            used_ips.update(identity)
        selected.append(worker)
        if len(selected) == count: break
    return selected


def elf_arch(file):
    with open(file, "rb") as stream:
        header = stream.read(64)
    if len(header) < 20 or header[:4] != b"\x7fELF" or header[5] not in (1, 2):
        raise ValueError("prebuilt executable must be Linux ELF")
    machine = int.from_bytes(header[18:20], "little" if header[5] == 1 else "big")
    try:
        return {62: "x86_64", 183: "aarch64", 3: "i386", 40: "armv7l"}[machine]
    except KeyError as exc:
        raise ValueError("unsupported prebuilt ELF architecture") from exc


def source_inventory(root):
    files = [root / "go.mod", root / "cmd/fabric-lab/main.go",
             root / "tools/reality/network.py", root / "tools/reality/pki.go"]
    files.extend(sorted((root / "internal/realitylab").glob("*.go")))
    if len(files) < 6: raise ValueError("fabric-lab source inventory is incomplete")
    inventory = []
    for file in files:
        if not file.is_file() or file.is_symlink() or file.stat().st_size > (8 << 20):
            raise ValueError("source is missing, linked, or over limit: " + str(file))
        inventory.append({"path": str(file.relative_to(root)), "bytes": file.stat().st_size,
                          "sha256": file_sha(file)})
    git_dir = root / ".git"
    if git_dir.is_file():
        line = read_text(git_dir)
        git_dir = (root / line[8:]).resolve() if line.startswith("gitdir: ") else git_dir
    head = read_text(git_dir / "HEAD")
    if head.startswith("ref: "):
        ref = head[5:]
        head = read_text(git_dir / ref)
        if not head:
            for line in read_text(git_dir / "packed-refs").splitlines():
                if line.endswith(" " + ref): head = line.split(" ", 1)[0]; break
    return {"files": inventory, "sha256": sha(canonical(inventory)),
            "git_head_if_loose_or_packed_ref_available": head if re.fullmatch(r"[0-9a-f]{40,64}", head or "") else None,
            "provenance": "working-tree byte hashes; no git command; prebuilt/source correspondence is not inferred"}


def prepare_dataset(file):
    if file.exists():
        if file.is_symlink() or file.stat().st_size != DATASET_BYTES:
            raise ValueError("existing dataset is not the fixed regular object")
        # Recompute the prescribed generator rather than trusting checkpoint metadata.
        expected = hashlib.shake_256(DATASET_DOMAIN).digest(DATASET_BYTES)
        if file_sha(file) != sha(expected): raise ValueError("existing dataset differs from prescribed seed")
    else:
        expected = hashlib.shake_256(DATASET_DOMAIN).digest(DATASET_BYTES)
        with open(file, "xb") as stream:
            os.chmod(file, 0o400)
            stream.write(expected)
            stream.flush()
            os.fsync(stream.fileno())
    compressed = zlib.compressobj(level=6)
    compressed_bytes, chunks = 0, []
    selected, full = hashlib.sha256(), hashlib.sha256()
    matched = total = byte_sum = 0
    delete = bytes([b for b in range(256) if not 31 <= b <= 197])
    with open(file, "rb") as stream:
        for chunk in iter(lambda: stream.read(262144), b""):
            chunks.append(sha(chunk)); full.update(chunk); total += len(chunk)
            filtered = chunk.translate(None, delete)
            selected.update(filtered); matched += len(filtered); byte_sum += sum(filtered)
            compressed_bytes += len(compressed.compress(chunk))
    compressed_bytes += len(compressed.flush())
    object_sha = full.hexdigest()
    plan = {"version": 1, "operation": "byte-stats", "object_sha256": object_sha,
            "min_byte": 31, "max_byte": 197}
    # Go struct field order is intentional; this is an independent exact Python oracle.
    ordered_json = lambda value: json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()
    value = {"version": 1, "object_sha256": object_sha, "plan_sha256": sha(ordered_json(plan)),
             "total_bytes": total, "matched_bytes": matched, "sum": byte_sum,
             "selected_sha256": selected.hexdigest()}
    return {"bytes": total, "seed": DATASET_SEED, "sha256": object_sha,
            "generator": "SHAKE-256 XOF of ASCII 'FABRIC realitylab dataset v1;seed=20261207', first 33554432 bytes",
            "zlib_level6_bytes": compressed_bytes, "zlib_level6_ratio": compressed_bytes / total,
            "manifest": {"version": 1, "object_sha256": object_sha, "etag": '"' + object_sha + '"',
                         "size": total, "chunk_size": 262144, "chunk_sha256": chunks},
            "query_oracle": {"plan": plan, "value": value, "digest": sha(ordered_json(value)),
                             "implementation": "independent Python byte filter/count/sum/SHA256; Go JSON field order"}}


def readiness(endpoint, ca, secret, expected, deadline, *, data_transport="direct", expected_certificate_sha256=None):
    server_name = endpoint_tls_name(endpoint, data_transport=data_transport)
    started = utc()
    last = None
    while time.monotonic() < deadline:
        connection = None
        try:
            context = ssl.create_default_context(cafile=str(ca))
            context.minimum_version = ssl.TLSVersion.TLSv1_3
            context.check_hostname = True
            connection = connect_verified_https(endpoint, context,
                min(3, max(0.1, deadline - time.monotonic())), data_transport=data_transport)
            tls = connection.sock.version()
            certificate_sha256 = sha(connection.sock.getpeercert(binary_form=True))
            if expected_certificate_sha256 is not None and certificate_sha256 != expected_certificate_sha256:
                raise ValueError("origin certificate differs from staged per-host certificate")
            peer, local = connection.sock.getpeername(), connection.sock.getsockname()
            if tls != "TLSv1.3": raise ValueError("TLS1.3 was not negotiated")
            connection.request("GET", "/v1/manifest", headers={"Authorization": "Bearer " + secret,
                               "Accept-Encoding": "identity", "Connection": "close"})
            response = connection.getresponse()
            body = response.read((1 << 20) + 1)
            if len(body) > 1 << 20: raise ValueError("manifest body exceeds readiness limit")
            if response.status != 200: raise ValueError("readiness HTTP %s" % response.status)
            if json.loads(body) != expected: raise ValueError("independent manifest/dataset comparison failed")
            return {"started_at": started, "ended_at": utc(), "endpoint": endpoint,
                    "response_body_bytes": len(body), "status": 200, "tls_version": tls,
                    "certificate_verified": True, "certificate_der_sha256": certificate_sha256,
                    "tls_server_name": server_name, "tls_identity_policy": "CA and observed Tailscale IP SAN verified; socket address recorded separately",
                    "peer_socket": peer, "local_socket": local,
                    "manifest_sha256": sha(body), "scope": "setup; excluded from timed CLI"}
        except (OSError, ValueError, http.client.HTTPException) as exc:
            last = str(exc)
            time.sleep(0.15)
        finally:
            if connection is not None: connection.close()
    raise RPCError("TLS readiness deadline: " + str(last))


def percentile(values, probability):
    values = sorted(values)
    if not values: return None
    position = (len(values) - 1) * probability
    low, high = math.floor(position), math.ceil(position)
    return values[low] + (values[high] - values[low]) * (position - low)


def distribution(values):
    return {"n": len(values), "p50": percentile(values, .50),
            "p95": percentile(values, .95), "p99": percentile(values, .99),
            "estimator": "linear interpolation at (n-1)*p (R7); five samples do not establish reliable tail latency"}


class Experiment:
    def __init__(self, args):
        self.args = args
        self.data_transport = getattr(args, "data_transport", "direct")
        self.root = Path(args.source_root).resolve()
        self.out = Path(args.out).resolve()
        self.private = self.out / ".private"
        self.transport = Transport(args.ssh, args.known_hosts)
        self.deadline = time.monotonic() + args.deadline_seconds
        self.probes, self.workers, self.stages = {}, {}, {}
        self.next_roster = 0.0
        self.report = {"version": VERSION, "mode": "real-network executable hypothesis harness",
                       "started_at": utc(), "status": "initializing", "results": [], "errors": [],
                       "topologies": [], "roster_snapshots": [], "cleanup": [],
                       "physical_path_independence": None,
                       "network_scope": "Tailscale authenticated SSH reachability and Tailscale-address TLS overlay; no physical path independence claim",
                       "wire_byte_counters": None, "wire_byte_provenance": "application body counters only; no packet capture or retransmission inference",
                       "measurement_concurrency_policy": "one fresh client process at a time; parallel discovery/staging only; intentional measurement isolation",
                       "cache_state": "OS caches are not dropped; staging hashes and server/reference scans precede timing; fresh processes/private H2 caches do not imply cold disks",
                       "roster_refresh_policy": "re-read authorization at every dispatch; probe added/unreachable aliases at refresh boundaries; hold measurement topology fixed for comparable cohorts; no silent worker replacement"}
        self.report["data_transport"] = self.data_transport
        if self.data_transport == "ssh-forward":
            self.report.update({
                "network_scope": "TLS1.3 over strict authorized Tailscale SSH local forwarding; HEAD 127.0.0.1 -> remote 127.0.0.1; not direct TLS",
                "ssh_forward_confounds": ["TLS encryption inside SSH encryption", "SSH framing, flow control and TCP head-of-line blocking",
                    "one independent SSH TCP session per remote endpoint; no connection multiplexing", "SSH client/server CPU is outside fabric-lab CPU timing",
                    "SSH staging and forward setup excluded from timed CLI; tunnel remains active across five randomized replicates",
                    "SSH config file ignored for tunnel; standard key/agent and trusted known_hosts are used; exact alias key is pinned at port 2222"],
                "ssh_forward_cpu_seconds_per_task": None, "ssh_server_cpu_seconds": None,
                "ssh_wire_bytes": None, "ssh_wire_byte_provenance": "no packet capture; application body counters exclude SSH/TLS/IP framing and retransmissions",
                "loopback_scope": "only explicit ssh-forward accepts exact 127.0.0.1; all other non-Tailscale/public binds remain rejected",
                "tls_identity_policy": "each loopback socket verifies its original observed Tailscale IP via TLS ServerName; no loopback SAN or PKI policy relaxation",
                "lab_cli_contract": {"flag": "--server-names", "format": "comma-separated observed Tailscale IPs, one per endpoint in the same order",
                    "required_behavior": "per-endpoint tls.Config.ServerName with CA and hostname verification enabled; socket dial remains the configured endpoint",
                    "identity_provenance": "observed strict SSH TCP peer for remote origins; observed HEAD Tailscale interface for same-host baseline"},
                "origin_identity_provenance": "probed /etc/machine-id + kernel boot_id SHA256 and actual strict SSH TCP peer; loopback/proxy addresses do not identify origins"})
        self.state = None
        self.secret = ""
        self.head = {"key": "HEAD", "host": "HEAD", "local": True, "user": "", "port": SSH_PORT}

    def check_deadline(self):
        if time.monotonic() >= self.deadline: raise TimeoutError("experiment wall deadline reached")

    def sanitize(self, value):
        if isinstance(value, str):
            if self.secret: value = value.replace(self.secret, "[REDACTED LAB SECRET]")
            return re.sub(r"-----BEGIN [^-]*PRIVATE KEY-----.*?-----END [^-]*PRIVATE KEY-----",
                          "[REDACTED PRIVATE KEY]", value, flags=re.S)
        if isinstance(value, dict): return {key: self.sanitize(item) for key, item in value.items()}
        if isinstance(value, list): return [self.sanitize(item) for item in value]
        return value

    def save(self):
        self.report["transport_observation"] = {"ssh_or_local_python_calls": self.transport.calls,
            "peak_simultaneous_transport_calls": self.transport.peak,
            "staged_framed_stdin_bytes": self.transport.staged_bytes,
            "client_processes_simultaneous_limit": 1}
        atomic_json(self.out / "report.json", self.sanitize(self.report))
        if self.state is not None: atomic_json(self.out / "checkpoint.json", self.state)

    def refresh(self, force=False):
        if not force and time.monotonic() < self.next_roster: return
        self.check_deadline()
        current, evidence = roster(self.args.studios, self.args.workers)
        old = set(self.workers)
        self.workers = current
        pending = [w for key, w in current.items() if force or key not in self.probes or not self.probes[key].get("reachable")]
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.args.probe_concurrency) as pool:
            future_map = {pool.submit(self.transport.probe, w): w["key"] for w in pending}
            for future in concurrent.futures.as_completed(future_map):
                self.probes[future_map[future]] = future.result()
        evidence["added_keys"] = sorted(set(current) - old)
        evidence["removed_keys"] = sorted(old - set(current))
        evidence["probes"] = {key: self.probes[key] for key in sorted(current) if key in self.probes}
        evidence["probed_ssh_alias_count"] = len(pending)
        self.report["roster_snapshots"].append(evidence)
        self.next_roster = time.monotonic() + self.args.refresh_seconds
        self.save()

    def authorized_now(self, worker):
        if worker.get("local"): return True
        current, _ = roster(self.args.studios, self.args.workers)
        return worker["key"] in current

    def rpc(self, worker, action, request=None, timeout=30):
        if not self.authorized_now(worker): raise RPCError("worker authorization was removed: " + worker["key"])
        return self.transport.agent(worker, self.stages[worker["key"]], self.state["owner"], action, request, timeout)

    def cleanup_prior(self):
        for record in self.state.get("active_stages", []):
            worker = record["worker"]
            if not self.authorized_now(worker):
                self.report["cleanup"].append({"worker": worker["key"], "status": "authorization removed; bounded watchdog expiry only"})
                continue
            try:
                value = self.transport.agent(worker, record["stage"], self.state["owner"], "erase-credentials", timeout=24)
                self.report["cleanup"].append({"worker": worker["key"], "prior_stage": True, "result": value})
            except (OSError, ValueError, RPCError) as exc:
                self.report["cleanup"].append({"worker": worker["key"], "prior_stage": True, "error": str(exc)})
        self.state["active_stages"] = []
        self.save()

    def initialize(self):
        if self.args.resume:
            self.state = json.loads((self.out / "checkpoint.json").read_text())
            if self.state.get("version") != VERSION: raise ValueError("checkpoint version mismatch")
            previous = json.loads((self.out / "report.json").read_text())
            self.report = previous
            self.report["resumed_at"] = utc()
            self.report["status"] = "resuming"
        else:
            self.state = {"version": VERSION, "owner": uuid.uuid4().hex, "completed": {}, "active_stages": [], "created_at": utc()}
        self.private.mkdir(mode=0o700, exist_ok=True)
        os.chmod(self.private, 0o700)
        dataset = prepare_dataset(self.private / "dataset.bin")
        if dataset["bytes"] != DATASET_BYTES or dataset["zlib_level6_ratio"] < .99:
            raise ValueError("dataset size/high-entropy sanity check failed")
        binary, helper = Path(self.args.binary).resolve(), Path(self.args.pki_helper).resolve()
        for file in (binary, helper):
            if not file.is_file() or not 0 < file.stat().st_size <= MAX_BINARY or not os.access(file, os.X_OK):
                raise ValueError("missing, oversized or non-executable prebuilt file: " + str(file))
        self.binary, self.helper = binary, helper
        self.arch = elf_arch(binary)
        self.dataset = dataset
        sources = source_inventory(self.root)
        immutable = {"dataset_sha256": dataset["sha256"], "source_sha256": sources["sha256"],
            "executable_sha256": file_sha(binary), "pki_helper_sha256": file_sha(helper),
            "reps": 5, "phases": self.args.phases, "origins": self.args.origins,
            "request_timeout_seconds": self.args.request_timeout_seconds,
            "chunk_timeout_seconds": self.args.chunk_timeout_seconds,
            "run_timeout_seconds": self.args.run_timeout_seconds,
            "seed": DATASET_SEED, "ports": [self.args.port_base, self.args.port_base + 63],
            "data_transport": self.data_transport}
        fingerprint = sha(canonical(immutable))
        if self.state.get("input_fingerprint") not in (None, fingerprint):
            raise ValueError("resume inputs/source/executable/parameters changed; use a fresh --out")
        self.state["input_fingerprint"] = fingerprint
        # Freeze prebuilt inputs before parallel staging so another build cannot change a run.
        snapshot_dir = self.private / ("inputs-" + uuid.uuid4().hex)
        snapshot_dir.mkdir(mode=0o700)
        def snapshot(original, name, expected):
            destination = snapshot_dir / name
            with open(original, "rb") as src, open(destination, "xb") as dst:
                shutil.copyfileobj(src, dst, 1 << 20)
                dst.flush(); os.fsync(dst.fileno())
            os.chmod(destination, 0o700 if name in ("fabric-lab", "pki") else 0o600)
            if file_sha(destination) != expected: raise ValueError("input changed while freezing: " + name)
            return destination
        binary = snapshot(binary, "fabric-lab", immutable["executable_sha256"])
        helper = snapshot(helper, "pki", immutable["pki_helper_sha256"])
        self.binary, self.helper = binary, helper
        agent_sha = next(f["sha256"] for f in sources["files"] if f["path"] == "tools/reality/network.py")
        self.agent_source = snapshot(self.root / "tools/reality/network.py", "agent.py", agent_sha)
        self.report["limits"] = {"dataset_bytes": DATASET_BYTES, "chunk_bytes": 262144,
            "chunk_requests_concurrent": 4, "http_connections_per_origin": 4,
            "authenticated_server_handlers_concurrent": 8, "chunk_attempts_maximum": 3,
            "chunk_buffer_budget_bytes": 8 << 20, "GOMAXPROCS": 2, "GOMEMLIMIT": "64MiB",
            "memory_limit_provenance": "GOMEMLIMIT is Go's soft runtime target; total RSS is measured by wait4, not hard-limited",
            "open_descriptors_per_child_maximum": 128, "individual_output_file_bytes_maximum": DATASET_BYTES + (1 << 20),
            "raw_log_capture_bytes_maximum": MAX_LOG, "ports": [self.args.port_base, self.args.port_base + 63],
            "processes_simultaneous": "one client plus two to four server children and their watchdogs",
            "experiment_wall_deadline_seconds": self.args.deadline_seconds,
            "server_lifetime_seconds_maximum": self.args.deadline_seconds + 60,
            "ssh_data_forwards_simultaneous_maximum": 4 if self.data_transport == "ssh-forward" else 0,
            "ssh_forward_lifetime_seconds_maximum": self.args.deadline_seconds + 60}
        self.report.update({"owner": self.state["owner"], "inputs": immutable, "source": sources,
                            "dataset": dataset, "executable": {"path": str(binary), "bytes": binary.stat().st_size,
                            "sha256": immutable["executable_sha256"], "architecture": self.arch,
                            "source_correspondence": "unknown; main must build this binary from the recorded source"}})
        self.head_probe = self.transport.probe(self.head)
        self.report["head_probe"] = self.head_probe
        if not eligible(self.head_probe, head=True, data_transport=self.data_transport) or self.head_probe["machine"] != self.arch or elf_arch(helper) != self.arch:
            raise RuntimeError("HEAD needs matching Linux executables, transport-eligible address/identity, >=384 MiB available and CPU/PID budget")
        self.args.probe_concurrency = min(self.args.probe_concurrency, max(1, math.ceil(self.head_probe["effective_cpu_limit"] * 2)))
        self.refresh(force=True)
        self.cleanup_prior()
        candidates = [(self.workers[key], value) for key, value in self.probes.items()
                      if key in self.workers and eligible(value, data_transport=self.data_transport) and value.get("machine") == self.arch]
        candidates.sort(key=lambda item: (-item[1]["effective_cpu_limit"], -item[1]["memory_available_bytes"], item[0]["key"]))
        selected = select_origins(candidates, self.head_probe, self.args.origins, self.data_transport)
        if not selected:
            raise RuntimeError("no eligible authorized port-2222 SSH origin with distinct observed " + ("remote host identity and Tailscale SSH peer" if self.data_transport == "ssh-forward" else "Tailscale IP"))
        self.origins = selected
        self.report["selected_remote_origins"] = selected
        self.report["distinct_remote_origin_hosts"] = len(selected)
        self.report["selected_remote_origin_evidence"] = [{"worker_key": w["key"],
            "host_identity_sha256": host_identity(self.probes[w["key"]]),
            "ssh_control_peer": self.probes[w["key"]].get("ssh_control_peer"),
            "container_tailscale_ips": self.probes[w["key"]].get("tailscale_ips", [])} for w in selected]
        self.report["degraded_two_node_mode"] = len(selected) == 1
        self.report["two_node_mode_note"] = ("one remote origin uses two separately connected ports on the same host; this is not host/path diversity"
                                              if len(selected) == 1 else None)
        cert_hosts = []
        for worker in [self.head, *selected]:
            probe = self.head_probe if worker.get("local") else self.probes[worker["key"]]
            cert_id = "head" if worker.get("local") else "w" + sha(worker["key"].encode())[:16]
            worker["cert_id"] = cert_id
            worker["tls_server_name"] = tls_server_name_for_probe(probe, local=bool(worker.get("local")), data_transport=self.data_transport)
            cert_hosts.append(certificate_request_host(worker, probe, data_transport=self.data_transport))
        pki_dir = self.private / ("pki-" + uuid.uuid4().hex)
        request = {"version": 1, "valid_for_seconds": min(86400, self.args.deadline_seconds + 600), "hosts": cert_hosts}
        self.pki_dir = pki_dir  # Cleanup owns partially-created helper output even on failure.
        created = subprocess.run([str(helper), "--out", str(pki_dir)], input=canonical(request),
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30, check=False, shell=False)
        if created.returncode or len(created.stdout) > (1 << 20):
            raise RuntimeError("ephemeral PKI helper failed (version-1 request; Tailscale IP SANs only): " + created.stderr[-1000:].decode("utf-8", "replace"))
        public_pki = json.loads(created.stdout)
        self.pki_dir = pki_dir
        self.secret = (pki_dir / "secret").read_text()
        self.ca = pki_dir / "ca.pem"
        if stat.S_IMODE((pki_dir / "secret").stat().st_mode) != 0o600:
            raise ValueError("secret mode is not 0600")
        self.certificates = {h["id"]: h["certificate_der_sha256"] for h in public_pki["hosts"]}
        issued_hosts = {h["id"]: h for h in public_pki["hosts"]}
        if len(issued_hosts) != len(cert_hosts) or len(public_pki["hosts"]) != len(cert_hosts):
            raise ValueError("PKI helper returned a different host set")
        for host in cert_hosts:
            issued = issued_hosts.get(host["id"], {})
            if issued.get("ip_addresses") != host["ip_addresses"] or not all(is_tail(ip) for ip in issued.get("ip_addresses", [])):
                raise ValueError("PKI helper did not preserve the observed Tailscale IP SANs")
        self.report.setdefault("pki_generations", []).append(public_pki)
        self.report["status"] = "staging"
        self.save()
        def stage_one(worker):
            sources = {"agent.py": self.agent_source, "fabric-lab": binary,
                "dataset.bin": self.private / "dataset.bin", "ca.pem": self.ca, "secret": pki_dir / "secret",
                "server.pem": pki_dir / ("server-" + worker["cert_id"] + ".pem"),
                "server.key": pki_dir / ("server-" + worker["cert_id"] + ".key")}
            return self.transport.stage(worker, self.state["owner"], sources, self.private)
        staging_errors = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(4, self.args.probe_concurrency)) as pool:
            futures = {pool.submit(stage_one, w): w for w in [self.head, *selected]}
            for future in concurrent.futures.as_completed(futures):
                worker = futures[future]
                try:
                    self.stages[worker["key"]] = future.result()
                    self.state["active_stages"].append({"worker": worker, "stage": self.stages[worker["key"]]})
                except (OSError, ValueError, RPCError) as exc:
                    staging_errors.append({"worker": worker["key"], "error": str(exc)})
                self.save()
        if staging_errors:
            self.report["errors"].extend(staging_errors)
            raise RPCError("one or more source/binary staging operations failed; all completed staging results were collected")
        self.report.setdefault("staging", []).append({"observed_at": utc(), "stages": dict(self.stages),
                     "payload_scope": "SSH stdin, including reference dataset and credential setup; excluded from timed lab bodies"})
        self.register_plan()

    def register_plan(self):
        plan_file = self.out / "plan.json"
        if plan_file.exists():
            self.plan = json.loads(plan_file.read_text())
            if self.state.get("plan_sha256") != file_sha(plan_file):
                raise ValueError("preregistered plan bytes changed since checkpoint")
            if self.plan["input_fingerprint"] != self.state["input_fingerprint"]:
                raise ValueError("preregistered plan inputs changed")
            return
        tasks = []
        rng = random.Random(DATASET_SEED)
        for phase in self.args.phases:
            if phase not in ("network", "baseline"): continue
            for replicate in range(1, 6):
                conditions = [(workload, h) for workload in ("full", "query") for h in ("H1", "H2", "H3")]
                rng.shuffle(conditions)
                for ordinal, (workload, h) in enumerate(conditions, 1):
                    tasks.append({"id": "%s-%s-r%02d-%s" % (phase, workload, replicate, h),
                        "phase": phase, "replicate": replicate, "ordinal": ordinal,
                        "workload": workload, "hypothesis": h, "seed": rng.randrange(1, 1 << 62)})
        self.plan = {"version": VERSION, "registered_at": utc(), "input_fingerprint": self.state["input_fingerprint"],
            "tasks": tasks, "replicates_per_condition": 5, "seed": DATASET_SEED,
            "data_transport": self.data_transport, "physical_path_independence": None,
            "process_isolation": "one hypothesis, one replicate, one new fabric-lab client process per task",
            "timing": "fabric-lab monotonic elapsed_ns; setup, SSH, Python oracle and local reference preparation excluded",
            "correctness_gate": ["object digest and exact independent Python query oracle", "verified TLS1.3 on successful responses",
                "actual full-object body bytes >=33554432 for H1/H2/H3", "published full artifact size/SHA", "counter sums and byte/connection bounds"],
            "aggregation": "only passed tasks; group by logical topology ID, phase, workload and hypothesis; failures retained",
            "retries": "no automatic rerun of a measured task in one invocation; CLI H2 idempotent chunk retries bounded at 3",
            "recovery": "separate controlled H2 drop, delayed-path timeout, graceful checkpoint/resume; excluded from natural-network distributions",
            "bandwidth_scope": "requester is HEAD's fabric-lab process; staging/reference transfer and HTTP/TLS/IP framing are not hidden",
            "comparison": "descriptive p50/p95/p99 only; no winner or production integration asserted"}
        atomic_json(plan_file, self.plan)
        self.report["preregistration_sha256"] = file_sha(plan_file)
        self.state["plan_sha256"] = self.report["preregistration_sha256"]
        self.save()

    def start_forward(self, server, local_port):
        worker = server["worker"]
        if self.data_transport != "ssh-forward" or worker.get("local"):
            raise ValueError("only remote ssh-forward servers have an SSH data tunnel")
        probe = self.probes[worker["key"]]
        name = "forward-" + uuid.uuid4().hex[:16]
        known_hosts = str(Path(self.args.known_hosts).resolve()) if self.args.known_hosts else None
        spec = {"name": name, "kind": "ssh-forward", "data_transport": "ssh-forward", "worker": worker,
            "expected_ssh_peer": probe["ssh_control_peer"], "remote_host_identity_sha256": host_identity(probe),
            "local_port": local_port, "remote_port": server["remote_port"],
            "ssh_executable": self.args.ssh, "known_hosts": known_hosts,
            "lifetime_seconds": max(1, min(14400, math.ceil(self.deadline - time.monotonic()) + 60))}
        forward = {"name": name, "spec": spec, "remote_worker_key": worker["key"],
            "origin_host_identity_sha256": host_identity(probe), "data_transport": "ssh-forward"}
        server["forward"] = forward
        self.report.setdefault("ssh_forward_instances", []).append(forward)
        self.save()
        forward["launch_receipt"] = self.rpc(self.head, "launch", {"spec": spec})
        until = min(self.deadline, time.monotonic() + 18)
        while time.monotonic() < until:
            raw = self.rpc(self.head, "collect", {"name": name})
            if raw.get("exit") is not None:
                forward["startup_raw"] = raw
                raise RPCError("owned SSH forward exited during startup: " + raw.get("stderr", "")[-1500:])
            observed = raw.get("forward")
            if observed is not None and raw.get("live_process"):
                if observed.get("ssh_control_peer") != spec["expected_ssh_peer"] or observed.get("authenticated") is not True:
                    raise RPCError("forward authenticated peer observation differs from probed origin")
                forward["observed"] = observed
                forward["pid_identity"] = raw["pid"]
                forward["startup_raw"] = raw
                self.save()
                return forward
            time.sleep(.15)
        raise RPCError("SSH-forward startup observation deadline")

    def start_servers(self, phase, faults=None, salt=""):
        self.check_deadline()
        workers = [self.head, self.head] if phase == "baseline" else list(self.origins)
        if len(workers) == 1: workers = workers * 2
        servers, used = [], set()
        rng = random.Random(int(sha((self.state["owner"] + phase + salt).encode())[:16], 16))
        for index, worker in enumerate(workers):
            self.check_deadline()
            probe = self.head_probe if worker.get("local") else self.probes[worker["key"]]
            address = "127.0.0.1" if self.data_transport == "ssh-forward" else probe["tailscale_ips"][0]
            tls_name = worker["tls_server_name"]
            failures, server = [], None
            for attempt in range(8):
                self.check_deadline()
                port = self.args.port_base + rng.randrange(64)
                if (worker["key"], port) in used: continue
                used.add((worker["key"], port))
                local_port = port
                forwarded = self.data_transport == "ssh-forward" and not worker.get("local")
                if forwarded:
                    available = [p for p in range(self.args.port_base, self.args.port_base + 64) if ("HEAD", p) not in used]
                    if not available: raise RPCError("owned local-forward port range exhausted")
                    local_port = rng.choice(available)
                    used.add(("HEAD", local_port))
                name = "server-" + phase + "-" + uuid.uuid4().hex[:16]
                spec = {"name": name, "kind": "server", "bind": address, "port": port,
                    "data_transport": self.data_transport, "faults": faults if index == 0 and faults else {},
                    "lifetime_seconds": max(1, min(14400, math.ceil(self.deadline - time.monotonic()) + 60))}
                candidate = {"worker": worker, "name": name, "ip": address, "port": local_port, "spec": spec,
                    "remote_bind": address, "remote_port": port, "data_transport": self.data_transport,
                    "tls_server_name": tls_name,
                    "origin_host_identity_sha256": host_identity(probe),
                    "ssh_control_peer": None if worker.get("local") else probe.get("ssh_control_peer")}
                self.report.setdefault("server_instances", []).append(candidate)
                self.save()
                try:
                    candidate["launch_receipt"] = self.rpc(worker, "launch", {"spec": spec})
                    if forwarded: self.start_forward(candidate, local_port)
                    ready = readiness({"ip": address, "port": local_port, "server_name": tls_name}, self.ca, self.secret,
                        self.dataset["manifest"], min(self.deadline, time.monotonic() + 18),
                        data_transport=self.data_transport,
                        expected_certificate_sha256=self.certificates[worker["cert_id"]])
                    candidate["readiness"] = ready
                    identity = self.rpc(worker, "collect", {"name": name})
                    candidate["remote_process_identity"] = identity.get("pid")
                    candidate["remote_process_live_at_readiness"] = identity.get("live_process")
                    if self.data_transport == "ssh-forward" and (not identity.get("pid") or not identity.get("live_process")):
                        raise RPCError("forwarded origin has no observed live owned server PID identity")
                    server = candidate
                    break
                except (OSError, ValueError, RPCError) as exc:
                    failures.append(str(exc))
                    self.stop_servers([candidate])
            if server is None:
                self.stop_servers(servers)
                raise RPCError("bounded server startup attempts exhausted: " + "; ".join(failures))
            servers.append(server)
        placement = [{"worker_key": s["worker"]["key"], "ip": s["remote_bind"], "tls_server_name": s["tls_server_name"], "faults": s["spec"]["faults"],
            "origin_host_identity_sha256": s["origin_host_identity_sha256"], "ssh_control_peer": s["ssh_control_peer"]}
            for s in servers]
        topology_id = sha(canonical({"phase": phase, "placement": placement, "data_transport": self.data_transport,
                                    "executable_sha256": self.report["inputs"]["executable_sha256"]}))[:24]
        topology = {"id": topology_id, "phase": phase, "created_at": utc(), "data_transport": self.data_transport,
            "client": {"worker": "HEAD", "tailscale_ips": self.head_probe["tailscale_ips"],
                       "host_identity_sha256": host_identity(self.head_probe)},
            "servers": servers, "separate_server_processes": len(servers),
            "distinct_origin_tailscale_addresses": len({s["ip"] for s in servers if is_tail(s["ip"])}),
            "distinct_origin_host_identities": len({s["origin_host_identity_sha256"] for s in servers if s["origin_host_identity_sha256"]}),
            "distinct_actual_ssh_control_peers": len({s["ssh_control_peer"]["ip"] for s in servers if s["ssh_control_peer"]}),
            "physical_path_independence": None, "same_host": phase == "baseline", "controlled_faults": faults or {},
            "logical_topology_id_excludes_ephemeral_ports": True, "ports_may_differ_after_checkpoint_restart": True,
            "network": ("TLS1.3 inside separate authenticated SSH TCP sessions over Tailscale; double encryption and SSH flow-control/CPU confounds"
                        if self.data_transport == "ssh-forward" else "Tailscale overlay TLS over separately connected application endpoints"),
            "baseline_scope": "same HEAD host, two server processes, loopback TLS and no SSH data tunnel" if phase == "baseline" and self.data_transport == "ssh-forward" else None}
        self.report["topologies"].append(topology)
        self.save()
        return topology, servers

    def stop_servers(self, servers):
        for server in servers:
            forward = server.get("forward")
            if forward is not None:
                try:
                    stopped = self.rpc(self.head, "stop", {"names": [forward["name"]]}, timeout=24)
                    evidence = self.rpc(self.head, "collect", {"name": forward["name"]})
                    self.report.setdefault("ssh_forward_termination", []).append({"name": forward["name"],
                        "remote_worker_key": server["worker"]["key"], "stop": stopped, "raw": self.sanitize(evidence),
                        "cpu_scope": "owned SSH client process whole tunnel lifetime; includes setup; not per-hypothesis CPU",
                        "ssh_server_cpu_seconds": None, "wire_bytes": None})
                    if stopped.get("pending"):
                        self.report["cleanup"].append({"worker": "HEAD", "forward": forward["name"], "pending": True})
                except (OSError, ValueError, RPCError) as exc:
                    self.report["cleanup"].append({"worker": "HEAD", "forward": forward["name"], "error": str(exc)})
            worker = server["worker"]
            try:
                stopped = self.rpc(worker, "stop", {"names": [server["name"]]}, timeout=24)
                evidence = self.rpc(worker, "collect", {"name": server["name"]})
                self.report.setdefault("server_termination", []).append({"name": server["name"], "worker": worker["key"],
                                                                          "stop": stopped, "raw": self.sanitize(evidence)})
            except (OSError, ValueError, RPCError) as exc:
                self.report["cleanup"].append({"worker": worker["key"], "server": server["name"], "error": str(exc)})
        self.save()

    def completed(self, task_id):
        entry = self.state["completed"].get(task_id)
        if entry is None: return None
        file = self.out / entry["file"]
        if file.is_symlink() or file.parent.resolve() != (self.out / "tasks").resolve():
            raise ValueError("checkpoint task file escaped artifact directory")
        if file_sha(file) != entry["sha256"]:
            raise ValueError("checkpoint evidence digest differs for " + task_id)
        record = json.loads(file.read_text())
        if not record.get("passed") or record["task"]["id"] != task_id:
            raise ValueError("checkpoint does not reference a passed task")
        return record

    def validate(self, raw, task, endpoints, *, checkpoint=False, resumed=False):
        mode = getattr(self, "data_transport", "direct")
        errors = []
        events = []
        if any(s.get("truncated") for s in raw.get("raw_streams", {}).values()):
            errors.append("raw process output exceeded capture limit")
        for line in raw.get("stdout", "").splitlines():
            try:
                event = json.loads(line)
                if not isinstance(event, dict): raise ValueError("event must be an object")
                events.append(event)
            except ValueError: errors.append("non-JSON-object line in fabric-lab stdout")
        runs = [e for e in events if e.get("event") == "run"]
        references = [e for e in events if e.get("event") == "independent_local_reference"]
        exit_info = raw.get("exit") or {}
        if len(runs) != 1 or len(references) != 1:
            errors.append("expected exactly one real run and one independent local reference event")
            return False, errors, events, None
        result = runs[0].get("result", {})
        if not isinstance(result, dict):
            return False, errors + ["run result must be an object"], events, None
        if result.get("hypothesis") != task["hypothesis"] or result.get("workload") != task["workload"]:
            errors.append("run condition differs from preregistered task")
        if references[0].get("object_sha256") != self.dataset["sha256"]:
            errors.append("Go local reference differs from independent Python dataset")
        if task["workload"] == "query":
            if (references[0].get("query") or {}).get("digest") != self.dataset["query_oracle"]["digest"]:
                errors.append("Go exact local query differs from independent Python oracle")
        if checkpoint:
            if exit_info.get("returncode") == 0 or result.get("correct") is not False:
                errors.append("checkpoint did not produce expected incomplete exit")
            if "verified chunk checkpoint" not in result.get("error", ""):
                errors.append("checkpoint failed for a reason other than intentional verified stop")
            cache = exit_info.get("cache") or {}
            if cache.get("completed_chunks") != 8 or cache.get("writer_lock_exists") is not False:
                errors.append("checkpoint did not persist eight verified chunks and release writer lock")
        else:
            if exit_info.get("returncode") != 0 or result.get("correct") is not True or exit_info.get("termination_reason"):
                errors.append("client exit/correctness gate failed")
            if result.get("data_sha256") != self.dataset["sha256"]:
                errors.append("result object digest differs from prescribed dataset")
            if task["workload"] == "query":
                if (result.get("query") or {}).get("digest") != self.dataset["query_oracle"]["digest"]:
                    errors.append("remote/local canonical query differs from independent Python oracle")
            else:
                artifact = exit_info.get("full_artifact") or {}
                if artifact.get("bytes") != DATASET_BYTES or artifact.get("sha256") != self.dataset["sha256"]:
                    errors.append("published full-object artifact missing or has wrong size/SHA")
        manifest = result.get("manifest")
        if manifest != self.dataset["manifest"]:
            errors.append("server manifest differs from independent chunk/object hashes")
        if task["phase"] in ("network", "baseline"):
            checks = result.get("endpoints", [])
            if len(checks) != len(endpoints) or not all(check.get("eligible") is True for check in checks):
                errors.append("natural comparison did not retain all configured eligible origins")
        requests = result.get("requests", [])
        if not isinstance(requests, list) or not 1 <= len(requests) <= 128 * 3 + len(endpoints) + 4:
            errors.append("request count exceeds configured chunk/retry bound")
            requests = []
        expected_origins = {"https://" + authority(e["ip"], e["port"], data_transport=mode) for e in endpoints}
        expected_peers = {"https://" + authority(e["ip"], e["port"], data_transport=mode):
                          authority(e["ip"], e["port"], data_transport=mode) for e in endpoints}
        expected_tls_names = {"https://" + authority(e["ip"], e["port"], data_transport=mode):
                              endpoint_tls_name(e, data_transport=mode) for e in endpoints}
        uploads = downloads = data_bytes = 0
        for request in requests:
            if not isinstance(request, dict):
                errors.append("request measurement must be an object")
                continue
            if request.get("endpoint") not in expected_origins:
                errors.append("request targeted an unregistered endpoint")
            if request.get("status") == 200:
                if request.get("tls_version") != 772 or request.get("certificate_verified") is not True:
                    errors.append("successful response lacked verified TLS1.3")
                if request.get("remote_address") != expected_peers.get(request.get("endpoint")):
                    errors.append("actual TLS peer socket address differs from registered " + ("owned loopback SSH-forward listener" if mode == "ssh-forward" else "Tailscale origin"))
                if "tls_server_name" in request and request["tls_server_name"] != expected_tls_names.get(request.get("endpoint")):
                    errors.append("actual TLS ServerName differs from the registered observed Tailscale identity")
                if task["phase"] in ("network", "baseline"):
                    try:
                        declared = json.loads(request.get("server_declared_controlled_faults", "null"))
                        if not isinstance(declared, dict): raise ValueError("missing fault declaration")
                        if any(declared.get(k, 0) != 0 for k in ("delay_before_body_ns", "delay_per_write_ns",
                               "drop_after_bytes", "drop_first_data_requests")) or declared.get("corrupt_chunk") is not None:
                            errors.append("controlled fault appeared in a natural-network/baseline task")
                    except (ValueError, TypeError):
                        errors.append("natural-network response has no valid controlled-fault declaration")
            up, down = request.get("request_body_bytes_read_by_transport"), request.get("response_body_bytes_read")
            if type(up) is not int or type(down) is not int or up < 0 or down < 0:
                errors.append("missing/non-integer/negative measured body counters")
                continue
            uploads += up; downloads += down
            if request.get("operation") in ("object", "chunk", "query-full"): data_bytes += down
            if request.get("operation") == "chunk" and down > 262144:
                errors.append("chunk response exceeded fixed chunk body bound")
            if not request.get("started_at") or not request.get("ended_at") or request.get("elapsed_ns", 0) < 0:
                errors.append("request timestamp/elapsed provenance missing")
        counters = result.get("bytes") or {}
        if not isinstance(counters, dict): counters = {}
        if counters.get("response_body_bytes_read") != downloads or counters.get("request_body_bytes_read_by_transport") != uploads:
            errors.append("aggregate body counters disagree with raw requests")
        if result.get("data_response_body_bytes") != data_bytes:
            errors.append("data-only body counter disagrees with raw requests")
        if downloads > DATASET_BYTES * 3 + (2 << 20) or uploads > (64 << 10):
            errors.append("configured request/response body budget exceeded")
        if not checkpoint and task["workload"] == "full" and not resumed and data_bytes < DATASET_BYTES:
            errors.append("full-object task did not actually receive all object bytes")
        if not checkpoint and task["workload"] == "query" and task["hypothesis"] in ("H1", "H2") and data_bytes < DATASET_BYTES:
            errors.append("H1/H2 exact query did not first transfer the verified object")
        if result.get("peak_concurrent_chunk_requests", 0) > 4 or result.get("chunk_buffer_budget_bytes", 0) > (8 << 20):
            errors.append("chunk concurrency/memory budget exceeded")
        if result.get("retries", 0) > 256:
            errors.append("chunk retry bound exceeded")
        if checkpoint and data_bytes < 8 * 262144:
            errors.append("checkpoint did not receive eight complete chunk bodies")
        if resumed:
            if result.get("resumed_chunks") != 8:
                errors.append("resume did not reuse exactly eight authenticated checkpoint chunks")
            if data_bytes < DATASET_BYTES - 8 * 262144:
                errors.append("resume did not receive the remaining object bytes")
        if result.get("elapsed_ns", 0) <= 0 or not result.get("started_at") or not result.get("ended_at"):
            errors.append("timing provenance missing")
        return not errors, sorted(set(errors)), events, result

    def run_task(self, task, topology, servers, *, checkpoint=False, resume_cache=None):
        self.check_deadline()
        self.refresh()
        path_observations = []
        for server in servers:
            if not self.authorized_now(server["worker"]):
                raise RPCError("active origin authorization removed")
            forward = server.get("forward")
            if forward is not None:
                observed = self.rpc(self.head, "collect", {"name": forward["name"]})
                stable = ("pid", "start_ticks", "uid", "boot_id", "command_sha256")
                current, expected = observed.get("pid") or {}, forward["pid_identity"]
                if (not observed.get("live_process") or observed.get("exit") is not None
                        or not all(current.get(k) == expected.get(k) for k in stable)
                        or (observed.get("forward") or {}).get("ssh_control_peer") != forward["observed"]["ssh_control_peer"]):
                    raise RPCError("owned data-forward process/peer identity is no longer live")
                path_observations.append({"observed_at": observed["observed_at"], "forward_name": forward["name"],
                    "pid_identity": observed["pid"], "ssh_control_peer": observed["forward"]["ssh_control_peer"],
                    "origin_host_identity_sha256": server["origin_host_identity_sha256"],
                    "remote_server_process_identity": server["remote_process_identity"]})
        attempt_id = uuid.uuid4().hex[:16]
        name = "client-" + attempt_id
        offset = (task.get("replicate", 1) - 1) % len(servers)
        ordered = servers[offset:] + servers[:offset]
        endpoints = [{"ip": s["ip"], "port": s["port"], "server_name": s["tls_server_name"]} for s in ordered]
        cache_name = resume_cache or ("cache-" + attempt_id if checkpoint else name + "-cache")
        run_timeout = self.args.run_timeout_seconds
        spec = {"name": name, "kind": "client", "hypothesis": task["hypothesis"], "workload": task["workload"],
            "seed": task["seed"], "dataset_sha256": self.dataset["sha256"], "endpoints": endpoints,
            "data_transport": self.data_transport,
            **client_timeout_spec(task.get("control"), self.args.request_timeout_seconds, self.args.chunk_timeout_seconds),
            "run_timeout_seconds": run_timeout, "lifetime_seconds": min(14400, run_timeout + 90),
            "checkpoint": checkpoint, "resume": resume_cache is not None, "cache_name": cache_name}
        started = utc()
        self.rpc(self.head, "launch", {"spec": spec})
        self.report["status"] = "running " + task["id"]
        self.save()
        wait_until = min(self.deadline, time.monotonic() + spec["lifetime_seconds"] + 8)
        raw = None
        while time.monotonic() < wait_until:
            raw = self.rpc(self.head, "collect", {"name": name})
            if raw.get("exit") is not None: break
            if raw.get("watchdog.log") and not raw.get("live_process"):
                raise RPCError("client watchdog failed: " + raw["watchdog.log"][-1500:])
            time.sleep(.25)
        if raw is None or raw.get("exit") is None:
            self.rpc(self.head, "stop", {"names": [name]}, timeout=24)
            raw = self.rpc(self.head, "collect", {"name": name})
        passed, errors, events, result = self.validate(raw, task, endpoints, checkpoint=checkpoint,
                                                     resumed=resume_cache is not None)
        if task.get("control") in ("drop", "timeout"):
            if not result or result.get("retries", 0) < 1:
                passed = False
                errors.append("controlled failed path did not produce an observed retry")
            if task.get("control") == "drop" and result:
                failures = [r for r in result.get("requests", []) if r.get("operation") == "chunk" and r.get("error")]
                if not any(0 < r.get("response_body_bytes_read", 0) < 262144 for r in failures):
                    passed = False
                    errors.append("mid-transfer drop was not evidenced by a failed partial chunk body")
        per_endpoint = {}
        if result:
            for request in result.get("requests", []):
                peer = per_endpoint.setdefault(request["endpoint"], {"response_body_bytes_read": 0,
                    "request_body_bytes_read_by_transport": 0, "data_response_body_bytes_read": 0,
                    "observed_peer_sockets": [], "successful_data_requests": 0})
                peer["response_body_bytes_read"] += request.get("response_body_bytes_read", 0)
                peer["request_body_bytes_read_by_transport"] += request.get("request_body_bytes_read_by_transport", 0)
                if request.get("remote_address") and request["remote_address"] not in peer["observed_peer_sockets"]:
                    peer["observed_peer_sockets"].append(request["remote_address"])
                if request.get("operation") in ("object", "chunk", "query-full"):
                    peer["data_response_body_bytes_read"] += request.get("response_body_bytes_read", 0)
                    if request.get("status") == 200 and not request.get("error"):
                        peer["successful_data_requests"] += 1
        record = {"version": VERSION, "task": task, "attempt_id": attempt_id, "topology_id": topology["id"],
            "process_name": name, "orchestrator_started_at": started, "orchestrator_ended_at": utc(),
            "client_timeout_spec": client_timeout_spec(task.get("control"), self.args.request_timeout_seconds, self.args.chunk_timeout_seconds),
            "client_timeout_sha256": sha(canonical(client_timeout_spec(task.get("control"), self.args.request_timeout_seconds, self.args.chunk_timeout_seconds))),
            "passed": passed, "validation_errors": sorted(set(errors)), "expected_checkpoint_exit": checkpoint,
            "client_requester": "HEAD fabric-lab process; not the operator desktop", "endpoints": endpoints,
            "cache_name": cache_name, "raw": raw, "events": events, "result": result, "measured_endpoint_bodies": per_endpoint,
            "physical_path_independence": None, "data_transport": self.data_transport,
            "tls_server_names": [e["server_name"] for e in endpoints],
            "tls_name_evidence": "endpoint-ordered CLI configuration plus successful CA/hostname-verified TLS; separate readiness records include staged leaf pin",
            "data_path_observations_before_timed_run": path_observations,
            "origin_processes": [{"worker_key": s["worker"]["key"], "host_identity_sha256": s["origin_host_identity_sha256"],
                "tls_server_name": s["tls_server_name"],
                "server_process_identity": s.get("remote_process_identity"), "ssh_control_peer": s.get("ssh_control_peer"),
                "forward_name": (s.get("forward") or {}).get("name")} for s in servers],
            "ssh_forward_cpu_seconds_per_task": None, "ssh_wire_bytes": None}
        record = self.sanitize(record)
        file = self.out / "tasks" / (task["id"] + "-" + attempt_id + ".json")
        atomic_json(file, record)
        entry = {"task_id": task["id"], "file": str(file.relative_to(self.out)), "sha256": file_sha(file),
                 "passed": passed, "topology_id": topology["id"], "attempt_id": attempt_id}
        self.report["results"].append(entry)
        if passed:
            self.state["completed"][task["id"]] = {"file": entry["file"], "sha256": entry["sha256"], "completed_at": utc()}
        self.save()
        if not checkpoint:
            try: self.rpc(self.head, "clear-client-artifacts", {"name": name})
            except (OSError, ValueError, RPCError) as exc:
                self.report["cleanup"].append({"client": name, "error": str(exc)})
        return record

    def measured_phase(self, phase):
        tasks = [t for t in self.plan["tasks"] if t["phase"] == phase]
        pending = [t for t in tasks if self.completed(t["id"]) is None]
        if not pending: return
        topology, servers = self.start_servers(phase)
        try:
            for task in pending:
                self.check_deadline()
                try:
                    self.run_task(task, topology, servers)
                except (OSError, ValueError, RPCError) as exc:
                    # Preserve other independent hypotheses and tasks after one process fails.
                    self.report["errors"].append({"task_id": task["id"], "observed_at": utc(), "error": str(exc)})
                    self.save()
        finally:
            self.stop_servers(servers)

    def recovery_phase(self):
        for control, faults in (("drop", {"drop_bytes": 32768, "drop_first": 128}),
                                ("timeout", {"delay": "3s"})):
            task = {"id": "recovery-" + control + "-H2", "phase": "recovery", "replicate": 1,
                    "ordinal": 1, "hypothesis": "H2", "workload": "full", "control": control, "seed": DATASET_SEED}
            if self.completed(task["id"]) is not None: continue
            self.refresh(force=True)
            topology, servers = self.start_servers("recovery", faults, control)
            try: self.run_task(task, topology, servers)
            except (OSError, ValueError, RPCError) as exc:
                self.report["errors"].append({"task_id": task["id"], "error": str(exc), "observed_at": utc()})
            finally: self.stop_servers(servers)
        task_id = "recovery-resume-H2"
        if self.completed(task_id) is not None: return
        self.refresh(force=True)
        topology, servers = self.start_servers("recovery", None, "resume")
        try:
            task = {"id": "recovery-checkpoint-H2", "phase": "recovery", "replicate": 1,
                    "ordinal": 1, "hypothesis": "H2", "workload": "full", "control": "checkpoint", "seed": DATASET_SEED}
            checkpoint = self.run_task(task, topology, servers, checkpoint=True)
            if not checkpoint["passed"]:
                self.report["errors"].append({"task_id": task["id"], "error": "verified checkpoint gate failed"})
                return
            task = {**task, "id": task_id, "control": "resume", "ordinal": 2}
            resumed = self.run_task(task, topology, servers, resume_cache=checkpoint["cache_name"])
            before = (checkpoint.get("result") or {}).get("data_response_body_bytes", 0)
            after = (resumed.get("result") or {}).get("data_response_body_bytes", 0)
            self.report.setdefault("resume_evidence", []).append({"checkpoint_task": checkpoint["task"]["id"],
                "resume_task": task_id, "checkpoint_data_body_bytes": before, "resume_data_body_bytes": after,
                "combined_data_body_bytes": before + after, "object_bytes": DATASET_BYTES,
                "passed": checkpoint["passed"] and resumed["passed"] and before + after >= DATASET_BYTES,
                "provenance": "two fresh client processes; persisted authenticated chunk manifest; final artifact independently hashed"})
        finally:
            self.stop_servers(servers)

    def scorecard(self):
        groups, failed = {}, []
        # Checkpoint references select the latest passed attempt; failures remain in raw files/report.
        for task_id in sorted(self.state["completed"]):
            record = self.completed(task_id)
            if record is None: continue
            result, task = record.get("result"), record["task"]
            if result is None or task["phase"] not in ("network", "baseline"): continue
            seconds = result["elapsed_ns"] / 1e9
            counters = result["bytes"]
            key = (record["topology_id"], task["phase"], task["workload"], task["hypothesis"])
            sample = {"task_id": task_id, "elapsed_seconds": seconds,
                "response_body_bytes": counters["response_body_bytes_read"],
                "request_body_bytes": counters["request_body_bytes_read_by_transport"],
                "response_body_bytes_per_second": counters["response_body_bytes_read"] / seconds,
                "full_object_goodput_bytes_per_second": DATASET_BYTES / seconds if task["workload"] == "full" else None,
                "query_object_processing_bytes_per_second": DATASET_BYTES / seconds if task["workload"] == "query" else None,
                "client_cpu_seconds": result.get("client_process_cpu_seconds"),
                "whole_client_process_cpu_seconds": (record["raw"].get("exit") or {}).get("process_tree_cpu_seconds"),
                "retries": result.get("retries"), "server_cpu_seconds": None,
                "data_response_body_bytes": result["data_response_body_bytes"],
                "data_transport": record.get("data_transport", "direct"), "ssh_forward_cpu_seconds_per_task": None}
            groups.setdefault(key, []).append(sample)
        for entry in self.report["results"]:
            if not entry["passed"]: failed.append(entry)
        summaries = []
        for key, samples in sorted(groups.items()):
            metrics = {}
            for metric in ("elapsed_seconds", "response_body_bytes", "request_body_bytes", "response_body_bytes_per_second",
                           "full_object_goodput_bytes_per_second", "query_object_processing_bytes_per_second", "client_cpu_seconds",
                           "whole_client_process_cpu_seconds", "data_response_body_bytes", "retries"):
                metrics[metric] = distribution([s[metric] for s in samples if s[metric] is not None])
            summaries.append({"topology_id": key[0], "phase": key[1], "workload": key[2], "hypothesis": key[3],
                              "passed_replicates": len(samples), "complete_five_replicates": len(samples) == 5,
                              "data_transport": self.data_transport, "wire_bytes": None, "physical_path_independence": None,
                              "metrics": metrics, "samples": samples, "server_cpu_seconds": None,
                              "server_cpu_scope_note": "whole server-lifetime wait4 CPU exists in server_termination; no per-query server attribution"})
        reductions = []
        for phase in ("network", "baseline"):
            topologies = {key[0] for key in groups if key[1] == phase}
            for topology in sorted(topologies):
                for comparison in ("H1", "H2"):
                    a = groups.get((topology, phase, "query", comparison), [])
                    b = groups.get((topology, phase, "query", "H3"), [])
                    if not a or not b: continue
                    reference = percentile([s["response_body_bytes"] for s in a], .5)
                    remote = percentile([s["response_body_bytes"] for s in b], .5)
                    reference_total = percentile([s["response_body_bytes"] + s["request_body_bytes"] for s in a], .5)
                    remote_total = percentile([s["response_body_bytes"] + s["request_body_bytes"] for s in b], .5)
                    savings = reference_total - remote_total
                    reductions.append({"topology_id": topology, "phase": phase, "compared_with": comparison,
                        "correct_samples": [len(a), len(b)], "median_requester_response_body_bytes": {comparison: reference, "H3": remote},
                        "response_body_reduction_fraction": 1 - remote / reference if reference else None,
                        "median_request_plus_response_body_savings_per_query": savings,
                        "client_reference_setup_bytes": DATASET_BYTES,
                        "hypothetical_32mib_reference_download_amortization_queries": math.ceil(DATASET_BYTES / savings) if savings > 0 else None,
                        "reference_setup_provenance": "reference generated locally on HEAD, not downloaded; amortization is explicitly hypothetical",
                        "scope": "HEAD requester application bodies including discovery metadata; excludes SSH setup, HTTP headers, TLS/IP overhead; not operator last-mile bandwidth"})
        self.report["scorecard"] = summaries
        self.report["requester_local_bandwidth_reduction"] = reductions
        self.report["failed_attempts"] = failed
        expected = [task["id"] for task in self.plan.get("tasks", [])] if hasattr(self, "plan") else []
        if "recovery" in self.args.phases:
            expected.extend(("recovery-drop-H2", "recovery-timeout-H2", "recovery-checkpoint-H2", "recovery-resume-H2"))
        self.report["missing_completed_task_ids"] = [t for t in expected if t not in self.state["completed"]]
        self.report["complete_comparison_cohorts"] = all(s["complete_five_replicates"] for s in summaries)
        self.report["all_preregistered_tasks_passed"] = (bool(expected) and not self.report["missing_completed_task_ids"]
                                                       and self.report["complete_comparison_cohorts"])

    def cleanup(self):
        if self.state is None:
            self.report["ended_at"] = utc()
            self.save()
            return
        pending_cleanup = []
        for key, stage in list(self.stages.items()):
            worker = self.head if key == "HEAD" else self.workers.get(key)
            if worker is None:
                self.report["cleanup"].append({"worker": key, "status": "removed authorization; watchdog will expire"})
                pending_cleanup.append(key)
                continue
            try:
                value = self.rpc(worker, "erase-credentials", timeout=24)
                self.report["cleanup"].append({"worker": key, "result": value})
                if not value.get("erased"): pending_cleanup.append(key)
            except (OSError, ValueError, RPCError) as exc:
                self.report["cleanup"].append({"worker": key, "error": str(exc), "bounded_watchdog_fallback": True})
                pending_cleanup.append(key)
        self.report["cleanup_complete_for_current_stages"] = not pending_cleanup
        self.report["cleanup_pending_worker_keys"] = pending_cleanup
        if pending_cleanup and self.report["status"] == "complete": self.report["status"] = "cleanup_pending"
        # These are only helper-created files inside our fresh, fenced private PKI directory.
        if hasattr(self, "pki_dir") and self.pki_dir.is_dir():
            for filename in self.pki_dir.iterdir():
                if filename.name == "secret" or filename.name.endswith(".key"):
                    if filename.is_symlink(): raise ValueError("private PKI file became a symlink")
                    filename.unlink(missing_ok=True)
        self.report["ended_at"] = utc()
        self.save()

    def execute(self):
        failure = None
        try:
            self.initialize()
            for phase in self.args.phases:
                self.check_deadline()
                if phase == "recovery": self.recovery_phase()
                else: self.measured_phase(phase)
            self.scorecard()
            self.report["status"] = "complete" if self.report["all_preregistered_tasks_passed"] else "incomplete"
        except (OSError, ValueError, RuntimeError, TimeoutError, KeyboardInterrupt) as exc:
            failure = str(exc) or type(exc).__name__
            self.report["errors"].append({"error": failure, "observed_at": utc()})
            self.report["status"] = "interrupted" if isinstance(exc, KeyboardInterrupt) else "failed"
            if self.state is not None and hasattr(self, "dataset"):
                self.scorecard()
            self.report["all_preregistered_tasks_passed"] = False
        finally:
            self.cleanup()
        return 0 if (self.report.get("all_preregistered_tasks_passed") and failure is None
                     and self.report.get("cleanup_complete_for_current_stages")) else 1


def self_test():
    """Boundary tests only. Synthetic fixtures are never networking measurements."""
    import unittest
    from unittest import mock

    class Boundaries(unittest.TestCase):
        def test_tail_only_ports(self):
            for ip in ("0.0.0.0", "::", "127.0.0.1", "10.0.0.1", "8.8.8.8", "fe80::1"):
                self.assertFalse(is_tail(ip))
                with self.assertRaises(ValueError): authority(ip, 24000)
            self.assertEqual(authority("100.64.0.1", 24000), "100.64.0.1:24000")
            self.assertTrue(is_tail("fd7a:115c:a1e0::1"))
            for port in (443, 19999, 45001):
                with self.assertRaises(ValueError): authority("100.64.0.1", port)

        def test_ssh_alias_and_strict_policy(self):
            transport = Transport("ssh")
            worker = {"host": "origin.example", "user": "operator", "port": 2222}
            argv = transport.ssh_prefix(worker)
            self.assertIn("-oStrictHostKeyChecking=yes", argv)
            self.assertIn("-oProxyCommand=none", argv)
            self.assertEqual(argv[-1], "operator@origin.example")
            for host, port in (("-oProxyCommand=bad", 2222), ("x;bad", 2222), ("origin.example", 22)):
                with self.assertRaises(ValueError): transport.ssh_prefix({**worker, "host": host, "port": port})

        def test_registry_union_revocation_and_port(self):
            with tempfile.TemporaryDirectory() as temporary:
                a, b = Path(temporary) / "studios.json", Path(temporary) / "workers.json"
                atomic_json(a, {"studios": [{"ts_host": "a.example", "user": "u", "port": 2222},
                                            {"ts_host": "wrong.example", "port": 22}]})
                atomic_json(b, [{"host": "b.example", "user": "u", "port": 2222}])
                workers, _ = roster(a, b)
                self.assertEqual({w["host"] for w in workers.values()}, {"a.example", "b.example"})
                atomic_json(b, [{"host": "a.example", "port": 22, "authorized": False}])
                workers, _ = roster(a, b)
                self.assertEqual(workers, {})
                atomic_json(a, None)
                atomic_json(b, {"workers": "invalid"})
                self.assertEqual(roster(a, b)[0], {})

        def test_owned_root_fences(self):
            owner = uuid.uuid4().hex
            with tempfile.TemporaryDirectory(prefix="fabric-reality-" + owner[:12] + "-") as temporary:
                root = Path(temporary)
                os.chmod(root, 0o700)
                (root / "owner").write_text(owner)
                self.assertEqual(owned_root(root, owner), root)
                with self.assertRaises(ValueError): owned_root(root, uuid.uuid4().hex)
                (root / "owner").unlink()
                (root / "owner").symlink_to("/dev/null")
                with self.assertRaises(ValueError): owned_root(root, owner)

        def test_pid_reuse_fence_without_signals(self):
            record = proc_identity(os.getpid())
            self.assertIsNotNone(record)
            self.assertTrue(same_process(record))
            self.assertFalse(same_process({**record, "start_ticks": record["start_ticks"] + 1}))
            self.assertFalse(same_process({**record, "command_sha256": "0" * 64}))

        def test_typed_processes_reject_shell_and_public_bind(self):
            root = Path("/tmp/not-created-by-this-test")
            for ip in ("0.0.0.0", "127.0.0.1", "8.8.8.8"):
                with self.assertRaises(ValueError):
                    lab_command(root, {"kind": "server", "bind": ip, "port": 24000})
            with self.assertRaises(ValueError):
                lab_command(root, {"kind": "shell", "command": "unused test fixture"})
            spec = {"kind": "client", "hypothesis": "H1", "workload": "full",
                    "endpoints": [{"ip": "100.64.0.1", "port": 24000}, {"ip": "100.64.0.2", "port": 24001}],
                    "name": "../escape"}
            with self.assertRaises(ValueError): lab_command(root, spec)

        def test_full_object_cannot_pass_without_actual_body_bytes(self):
            experiment = Experiment.__new__(Experiment)
            manifest = {"fixture": "synthetic validator input, never an experiment result"}
            digest = "a" * 64
            experiment.dataset = {"sha256": digest, "manifest": manifest}
            task = {"phase": "network", "hypothesis": "H3", "workload": "full"}
            endpoints = [{"ip": "100.64.0.1", "port": 24000}, {"ip": "100.64.0.2", "port": 24001}]
            result = {"hypothesis": "H3", "workload": "full", "correct": True,
                "data_sha256": digest, "manifest": manifest, "data_response_body_bytes": 0,
                "elapsed_ns": 1, "started_at": "fixture", "ended_at": "fixture",
                "endpoints": [{"eligible": True}, {"eligible": True}],
                "bytes": {"response_body_bytes_read": 0, "request_body_bytes_read_by_transport": 0},
                "requests": [{"endpoint": "https://100.64.0.1:24000", "operation": "query-full",
                    "status": 200, "tls_version": 772, "certificate_verified": True,
                    "remote_address": "100.64.0.1:24000", "server_declared_controlled_faults": "{}",
                    "request_body_bytes_read_by_transport": 0,
                    "response_body_bytes_read": 0, "started_at": "fixture", "ended_at": "fixture", "elapsed_ns": 1}]}
            def raw():
                events = [{"event": "independent_local_reference", "object_sha256": digest},
                          {"event": "run", "result": result}]
                return {"stdout": "\n".join(json.dumps(e) for e in events),
                        "exit": {"returncode": 0, "full_artifact": {"bytes": DATASET_BYTES, "sha256": digest}}}
            passed, errors, _, _ = experiment.validate(raw(), task, endpoints)
            self.assertFalse(passed)
            self.assertIn("full-object task did not actually receive all object bytes", errors)
            result["requests"][0]["response_body_bytes_read"] = DATASET_BYTES
            result["bytes"]["response_body_bytes_read"] = DATASET_BYTES
            result["data_response_body_bytes"] = DATASET_BYTES
            self.assertTrue(experiment.validate(raw(), task, endpoints)[0])
            # Forwarding changes only the authenticated route, never full-object semantics.
            experiment.data_transport = "ssh-forward"
            endpoints = [{"ip": "127.0.0.1", "port": 24000, "server_name": "100.64.0.1"},
                         {"ip": "127.0.0.1", "port": 24001, "server_name": "100.64.0.2"}]
            result["requests"][0]["endpoint"] = "https://127.0.0.1:24000"
            result["requests"][0]["remote_address"] = "127.0.0.1:24000"
            result["requests"][0]["tls_server_name"] = "100.64.0.1"
            self.assertTrue(experiment.validate(raw(), task, endpoints)[0])
            result["requests"][0]["tls_server_name"] = "100.64.0.2"
            self.assertFalse(experiment.validate(raw(), task, endpoints)[0])
            result["requests"][0]["tls_server_name"] = "100.64.0.1"
            result["requests"][0]["response_body_bytes_read"] = 0
            result["bytes"]["response_body_bytes_read"] = 0
            result["data_response_body_bytes"] = 0
            self.assertFalse(experiment.validate(raw(), task, endpoints)[0])
            result["requests"][0]["response_body_bytes_read"] = DATASET_BYTES
            result["bytes"]["response_body_bytes_read"] = DATASET_BYTES
            result["data_response_body_bytes"] = DATASET_BYTES
            result["requests"][0]["certificate_verified"] = False
            self.assertFalse(experiment.validate(raw(), task, endpoints)[0])

        def test_forward_transport_is_explicit_exact_loopback_only(self):
            self.assertEqual(authority("127.0.0.1", 24000, data_transport="ssh-forward"), "127.0.0.1:24000")
            for address in ("0.0.0.0", "::", "::1", "127.0.0.2", "localhost", "100.64.0.1", "10.0.0.1", "8.8.8.8"):
                with self.assertRaises(ValueError): authority(address, 24000, data_transport="ssh-forward")
            for mode in ("direct", "unknown"):
                with self.assertRaises(ValueError): authority("127.0.0.1", 24000, data_transport=mode)
            for port in (22, 443, 19999, 45001, True, "24000"):
                with self.assertRaises(ValueError): authority("127.0.0.1", port, data_transport="ssh-forward")

        def test_forward_eligibility_requires_real_tail_ssh_peer_and_identity(self):
            probe = {"reachable": True, "system": "Linux", "tailscale_ips": [],
                "host_identity_sha256": "a" * 64, "ssh_control_peer_is_tailscale": True,
                "ssh_control_peer": {"ip": "100.64.0.1", "port": 2222},
                "effective_cpu_limit": 1, "memory_available_bytes": 512 << 20, "pids_available": 40}
            self.assertFalse(eligible(probe))
            self.assertTrue(eligible(probe, data_transport="ssh-forward"))
            self.assertFalse(eligible({**probe, "host_identity_sha256": sha(b"|")}, data_transport="ssh-forward"))
            for peer in ({"ip": "8.8.8.8", "port": 2222}, {"ip": "127.0.0.1", "port": 2222},
                         {"ip": "100.64.0.1", "port": 22}, {"ip": "100.64.0.1", "port": "2222"}):
                self.assertFalse(eligible({**probe, "ssh_control_peer": peer}, data_transport="ssh-forward"))

        def test_forward_origins_deduplicate_actual_host_identity(self):
            base = {"reachable": True, "system": "Linux", "tailscale_ips": [],
                "ssh_control_peer_is_tailscale": True, "effective_cpu_limit": 1,
                "memory_available_bytes": 512 << 20, "pids_available": 40}
            def candidate(name, identity, address):
                return ({"key": name}, {**base, "host_identity_sha256": identity * 64,
                    "ssh_control_peer": {"ip": address, "port": 2222}})
            head = {"host_identity_sha256": "f" * 64, "tailscale_ips": ["100.64.0.9"]}
            rows = [candidate("head-alias", "f", "100.64.0.8"), candidate("first", "a", "100.64.0.1"),
                    candidate("same-host-another-alias", "a", "100.64.0.2"), candidate("same-proxy", "b", "100.64.0.1"),
                    candidate("second", "c", "100.64.0.3")]
            self.assertEqual([w["key"] for w in select_origins(rows, head, 2, "ssh-forward")], ["first", "second"])
            self.assertEqual(select_origins(rows, head, 2, "direct"), [])

        def test_forward_argv_is_strict_pinned_and_loopback_only(self):
            spec = {"kind": "ssh-forward", "data_transport": "ssh-forward",
                "worker": {"host": "origin.example", "user": "operator", "port": 2222},
                "expected_ssh_peer": {"ip": "100.64.0.1", "port": 2222},
                "remote_host_identity_sha256": "a" * 64, "local_port": 24000, "remote_port": 24001,
                "ssh_executable": "ssh", "known_hosts": "/tmp/trusted known hosts"}
            argv = forward_command(Path("/tmp/not-created"), spec)
            self.assertEqual(argv[argv.index("-L") + 1], "127.0.0.1:24000:127.0.0.1:24001")
            self.assertEqual(argv[argv.index("-F") + 1], "/dev/null")
            self.assertIn("-N", argv)
            for option in ("-oStrictHostKeyChecking=yes", "-oExitOnForwardFailure=yes", "-oGatewayPorts=no",
                           "-oCompression=no", "-oClearAllForwardings=no", "-oProxyCommand=none", "-oProxyJump=none",
                           "-oHostname=100.64.0.1", "-oHostKeyAlias=[origin.example]:2222"):
                self.assertIn(option, argv)
            self.assertNotIn("-oStrictHostKeyChecking=no", argv)
            for mutation in ({"data_transport": "direct"}, {"expected_ssh_peer": {"ip": "8.8.8.8", "port": 2222}},
                             {"local_port": 443}, {"ssh_executable": "/bin/sh"}, {"known_hosts": "relative"}):
                with self.assertRaises(ValueError): forward_command(Path("/tmp/not-created"), {**spec, **mutation})
            self.assertEqual(ssh_peer("debug1: Connecting to alias [100.64.0.1] port 2222."), {"ip": "100.64.0.1", "port": 2222})
            self.assertIsNone(ssh_peer("not an OpenSSH peer observation"))

        def test_forward_pki_keeps_observed_tail_sans(self):
            worker = {"key": "origin", "host": "origin.example", "cert_id": "w-origin"}
            probe = {"hostname": "origin-container", "tailscale_ips": [],
                "ssh_control_peer_is_tailscale": True, "ssh_control_peer": {"ip": "100.64.0.11", "port": 2222}}
            host = certificate_request_host(worker, probe, data_transport="ssh-forward")
            self.assertEqual(set(host), {"id", "dns_names", "ip_addresses"})
            self.assertEqual(host["ip_addresses"], ["100.64.0.11"])
            self.assertNotIn("127.0.0.1", host["ip_addresses"])
            head_probe = {"hostname": "head", "tailscale_ips": ["100.64.0.9", "fd7a:115c:a1e0::9"]}
            head = {"key": "HEAD", "host": "HEAD", "local": True, "cert_id": "head"}
            self.assertEqual(certificate_request_host(head, head_probe, data_transport="ssh-forward")["ip_addresses"], head_probe["tailscale_ips"])
            self.assertEqual(tls_server_name_for_probe(head_probe, local=True, data_transport="ssh-forward"), "100.64.0.9")
            self.assertEqual(tls_server_name_for_probe(head_probe), "100.64.0.9")
            with self.assertRaises(ValueError): tls_server_name_for_probe({"tailscale_ips": []}, local=True, data_transport="ssh-forward")
            for ip in ("127.0.0.1", "0.0.0.0", "8.8.8.8", "localhost"):
                with self.assertRaises(ValueError):
                    certificate_request_host(worker, {**probe, "ssh_control_peer": {"ip": ip, "port": 2222}}, data_transport="ssh-forward")
            with self.assertRaises(ValueError): certificate_request_host(worker, probe)
            with self.assertRaises(ValueError):
                certificate_request_host(worker, {**probe, "tailscale_ips": ["127.0.0.1"]}, data_transport="ssh-forward")

        def test_forward_client_server_names_match_endpoint_order(self):
            endpoints = [{"ip": "127.0.0.1", "port": 24000, "server_name": "100.64.0.11"},
                         {"ip": "127.0.0.1", "port": 24001, "server_name": "100.64.0.12"}]
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                spec = {"kind": "client", "data_transport": "ssh-forward", "hypothesis": "H2", "workload": "full",
                    "name": "ordered", "endpoints": endpoints, "dataset_sha256": "a" * 64, "seed": 20261207,
                    "request_timeout": "15s", "run_timeout_seconds": 180}
                argv = lab_command(root, spec)
                self.assertEqual(argv[argv.index("--endpoints") + 1], "https://127.0.0.1:24000,https://127.0.0.1:24001")
                self.assertEqual(argv[argv.index("--server-names") + 1], "100.64.0.11,100.64.0.12")
                reverse = lab_command(root, {**spec, "name": "reversed", "endpoints": list(reversed(endpoints))})
                self.assertEqual(reverse[reverse.index("--server-names") + 1], "100.64.0.12,100.64.0.11")
                direct_endpoints = [{"ip": "100.64.0.11", "port": 24000}, {"ip": "100.64.0.12", "port": 24001}]
                direct = lab_command(root, {**spec, "data_transport": "direct", "name": "direct", "endpoints": direct_endpoints})
                self.assertNotIn("--server-names", direct)
                for name in (None, "127.0.0.1", "8.8.8.8", "origin.example", "100.64.0.11,100.64.0.12"):
                    with self.assertRaises(ValueError):
                        lab_command(root, {**spec, "name": "invalid", "endpoints": [{**endpoints[0], "server_name": name}, endpoints[1]]})
                self.assertFalse((root / "invalid").exists())
                with self.assertRaises(ValueError):
                    endpoint_tls_name({"ip": "100.64.0.11", "port": 24000, "server_name": "100.64.0.12"})

        def test_forward_readiness_checks_tail_name_over_loopback(self):
            # Mock routing/configuration only; this test produces no TLS/network measurements.
            endpoint = {"ip": "127.0.0.1", "port": 24000, "server_name": "100.64.0.11"}
            context = ssl.create_default_context()
            context.minimum_version = ssl.TLSVersion.TLSv1_3
            raw, wrapped, connection = mock.Mock(), mock.Mock(), mock.Mock()
            with mock.patch.object(http.client, "HTTPSConnection", return_value=connection) as constructor, \
                 mock.patch.object(socket, "create_connection", return_value=raw) as dial, \
                 mock.patch.object(context, "wrap_socket", return_value=wrapped) as wrap:
                actual = connect_verified_https(endpoint, context, 3, data_transport="ssh-forward")
                self.assertIs(actual, connection)
                constructor.assert_called_once_with("100.64.0.11", 24000, context=context, timeout=3)
                dial.assert_called_once_with(("127.0.0.1", 24000), timeout=3)
                wrap.assert_called_once_with(raw, server_hostname="100.64.0.11")
                self.assertIs(connection.sock, wrapped)
                self.assertTrue(context.check_hostname)
                self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
                connection.connect.assert_not_called()
            raw, connection = mock.Mock(), mock.Mock()
            with mock.patch.object(http.client, "HTTPSConnection", return_value=connection), \
                 mock.patch.object(socket, "create_connection", return_value=raw), \
                 mock.patch.object(context, "wrap_socket", side_effect=ssl.SSLCertVerificationError("synthetic wrong SAN")):
                with self.assertRaises(ssl.SSLCertVerificationError):
                    connect_verified_https(endpoint, context, 3, data_transport="ssh-forward")
                raw.close.assert_called_once_with()
                connection.close.assert_called_once_with()
            context.check_hostname = False
            with mock.patch.object(socket, "create_connection") as dial:
                with self.assertRaises(ValueError): connect_verified_https(endpoint, context, 3, data_transport="ssh-forward")
                dial.assert_not_called()

        def test_forward_server_binding_requires_explicit_transport(self):
            spec = {"kind": "server", "data_transport": "ssh-forward", "bind": "127.0.0.1", "port": 24000}
            argv = lab_command(Path("/tmp/not-created"), spec)
            self.assertEqual(argv[argv.index("--listen") + 1], "127.0.0.1:24000")
            with self.assertRaises(ValueError): lab_command(Path("/tmp/not-created"), {**spec, "data_transport": "direct"})
            for address in ("0.0.0.0", "100.64.0.1", "8.8.8.8"):
                with self.assertRaises(ValueError): lab_command(Path("/tmp/not-created"), {**spec, "bind": address})

        def test_probe_stager_syntax(self):
            compile(PROBE_CODE, "<read-only-remote-probe>", "exec")
            compile(STAGE_CODE, "<fixed-stdin-stager>", "exec")

        def test_percentiles_and_atomic_checkpoint(self):
            self.assertEqual(distribution([5, 1, 4, 2, 3])["p50"], 3)
            self.assertIsNone(distribution([])["p99"])
            self.assertEqual(percentile([9], .99), 9)
            with tempfile.TemporaryDirectory() as temporary:
                file = Path(temporary) / "checkpoint.json"
                atomic_json(file, {"completed": ["a"]})
                atomic_json(file, {"completed": ["a", "b"]})
                self.assertEqual(json.loads(file.read_text()), {"completed": ["a", "b"]})
                self.assertEqual(stat.S_IMODE(file.stat().st_mode), 0o600)
                self.assertEqual(list(Path(temporary).glob("*.tmp")), [])

    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Boundaries))
    return 0 if result.wasSuccessful() else 1


def parser():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--self-test", action="store_true", help="run local boundary/orchestration unit checks; no SSH or benchmark")
    p.add_argument("--binary", help="prebuilt Linux fabric-lab; main builds it on the cluster")
    p.add_argument("--pki-helper", help="prebuilt standalone tools/reality/pki.go helper")
    p.add_argument("--source-root", default=str(Path(__file__).resolve().parents[2]))
    p.add_argument("--out", help="new artifact directory, or an existing directory with --resume")
    p.add_argument("--resume", action="store_true", help="verify and skip completed task IDs; reuse no live processes")
    p.add_argument("--studios", default="/root/mscompute/gradio-terminal/studios.json")
    p.add_argument("--workers", default=".reality-input/authorized-workers.json")
    p.add_argument("--ssh", default="ssh", help="OpenSSH executable, not a command string")
    p.add_argument("--known-hosts", help="existing trusted OpenSSH known_hosts file; strict checking stays enabled")
    p.add_argument("--origins", type=int, default=2, help="desired distinct remote origins, 2..4; one available host is an explicit two-port control")
    p.add_argument("--phases", default="network,baseline,recovery")
    p.add_argument("--data-transport", choices=("direct", "ssh-forward"), default="direct",
        help="direct Tailscale TLS (default), or explicit loopback TLS through strict authorized SSH -L; double-encryption/SSH confounds recorded")
    p.add_argument("--probe-concurrency", type=int, default=4)
    p.add_argument("--refresh-seconds", type=int, default=30)
    p.add_argument("--port-base", type=int, default=24000, help="only this port through port+63, on observed Tailscale addresses")
    p.add_argument("--request-timeout-seconds", type=int, default=15)
    p.add_argument("--chunk-timeout-seconds", type=int, default=15,
                   help="H2 total seconds per chunk attempt, including setup/body; shorter body/caller limits win")
    p.add_argument("--run-timeout-seconds", type=int, default=180)
    p.add_argument("--deadline-seconds", type=int, default=3600)
    # Fixed internal entry points. No arbitrary executable, URL or bind flag is exposed.
    p.add_argument("--agent", choices=("launch", "collect", "stop", "clear-client-artifacts", "erase-credentials"), help=argparse.SUPPRESS)
    p.add_argument("--watch", help=argparse.SUPPRESS)
    p.add_argument("--task-dir", help=argparse.SUPPRESS)
    p.add_argument("--owner", help=argparse.SUPPRESS)
    return p


def main():
    args = parser().parse_args()
    os.umask(0o077)
    if args.self_test:
        return self_test()
    if args.watch:
        if not OWNED_NAME.fullmatch(args.watch): raise ValueError("invalid watchdog name")
        watchdog(args.task_dir, args.owner, args.watch)
        return 0
    if args.agent:
        data = sys.stdin.buffer.read((1 << 20) + 1)
        if len(data) > (1 << 20): raise ValueError("agent request limit")
        result = agent(args.agent, args.task_dir, args.owner, json.loads(data or b"{}"))
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return 0
    if not sys.platform.startswith("linux"):
        raise ValueError("run this harness on the authorized Linux HEAD via ms-offload")
    if not args.binary or not args.pki_helper:
        raise ValueError("--binary and --pki-helper must name cluster-built executables")
    args.workers = str((Path(args.source_root) / args.workers).resolve()) if not Path(args.workers).is_absolute() else args.workers
    args.phases = args.phases.split(",")
    if (not args.phases or len(set(args.phases)) != len(args.phases)
            or any(p not in ("network", "baseline", "recovery") for p in args.phases)):
        raise ValueError("phases must be unique network,baseline,recovery entries")
    if not 2 <= args.origins <= 4 or not 1 <= args.probe_concurrency <= 16 or not 5 <= args.refresh_seconds <= 3600:
        raise ValueError("origin, probe concurrency or refresh bound exceeded")
    if not 20000 <= args.port_base <= 44937 or not 1 <= args.request_timeout_seconds <= 120:
        raise ValueError("port or request timeout bound exceeded")
    client_timeout_spec(None, args.request_timeout_seconds, args.chunk_timeout_seconds)
    if not 10 <= args.run_timeout_seconds <= 600 or not 300 <= args.deadline_seconds <= 10800:
        raise ValueError("process/experiment deadline out of bounds")
    if args.out is None:
        if args.resume: raise ValueError("--resume requires --out")
        args.out = str(Path(args.source_root) / "artifacts/reality" /
                       ("network-" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]))
    out = Path(args.out).resolve()
    if args.resume:
        if not (out / "checkpoint.json").is_file(): raise ValueError("resume checkpoint missing")
    else:
        out.mkdir(mode=0o700, parents=True, exist_ok=False)
    if Path(args.out).is_symlink() or out.stat().st_uid != os.getuid():
        raise ValueError("artifact directory must be owned and not a symlink")
    os.chmod(out, 0o700)
    with open(out / ".orchestrator.lock", "a+b") as lock:
        try: fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc: raise ValueError("another orchestrator owns this checkpoint") from exc
        experiment = Experiment(args)
        status = experiment.execute()
        print(json.dumps({"event": "network_experiment_finished", "status": experiment.report["status"],
            "report": str(out / "report.json"), "checkpoint": str(out / "checkpoint.json"),
            "all_preregistered_tasks_passed": experiment.report.get("all_preregistered_tasks_passed", False)}, sort_keys=True))
        return status


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, RuntimeError) as exc:
        print(json.dumps({"event": "network_harness_error", "error": str(exc)}, sort_keys=True), file=sys.stderr)
        sys.exit(1)
