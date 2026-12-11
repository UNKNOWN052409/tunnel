#!/usr/bin/env python3
"""Bounded HEAD controller; invoke through ms-offload, never on the desktop.

Manifest: {"source":{"root":".","files":["go.mod",...],"digest":"sha256"},
 "tasks":[{"id":"race","argv":["go","test","-race","./..."],
 "resources":{"cpu":1,"memory_mb":768},"deps":[],"timeout":600,
 "retry_safe":true,"max_attempts":2,"outputs":["result.json"]}]}.
`snapshot MANIFEST` computes the digest without dispatch. Put that digest back
in source.digest (each task may also assert source_digest). No implicit globbing.
Retries are at-least-once: retry_safe promises no effects outside the workdir.
Only result publication is exactly-once/fenced. Workdirs are not a security sandbox.
Worker credentials stay in SSH's existing configuration; registry fields are
allowlisted. stdout/stderr belong to bounded artifacts, never controller output.
"""

import argparse
import base64
import concurrent.futures
import contextlib
import dataclasses
import hashlib
import io
import json
import math
import os
from pathlib import Path, PurePosixPath
import queue
import re
import shlex
import signal
import shutil
import socket
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import uuid


MIB = 1024 * 1024
MAX_SOURCE = 64 * MIB
MAX_RESULT = 16 * MIB
MAX_LOG = 2 * MIB
MAX_NATIVE_BUNDLE = 2 * MAX_RESULT
WORKER_OVERHEAD = 3 * MAX_SOURCE + 2 * MAX_RESULT + 16 * MIB
PREFIX = b"ELASTIC/1 "
DEFAULT_STUDIOS = "/root/mscompute/gradio-terminal/studios.json"
DEFAULT_WORKERS = ".reality-input/authorized-workers.json"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def relative(value):
    if not isinstance(value, str):
        raise ValueError("expected a relative POSIX path")
    p = PurePosixPath(value)
    if not isinstance(value, str) or not value or p.is_absolute() or ".." in p.parts or "\\" in value or ":" in value:
        raise ValueError("expected a relative POSIX path")
    return p.as_posix()


def number(value, name, lower=0, upper=1e12):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or not lower < value <= upper:
        raise ValueError("invalid " + name)
    return value


def validate_manifest(manifest):
    source = manifest["source"]
    if not re.fullmatch(r"[0-9a-f]{64}", source.get("digest", "")):
        raise ValueError("source.digest must be a SHA256")
    if not source.get("files") or len(set(source["files"])) != len(source["files"]):
        raise ValueError("source.files must be nonempty and unique")
    for item in source["files"]:
        relative(item)
    tasks = {}
    for raw in manifest["tasks"]:
        task = dict(raw)
        name = task["id"]
        if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}", name) or name in tasks:
            raise ValueError("invalid or duplicate task ID")
        argv = task.get("argv")
        if not isinstance(argv, list) or not argv or any(not isinstance(a, str) or "\0" in a for a in argv) or not argv[0]:
            raise ValueError("task argv must be a nonempty string array")
        resources = task["resources"]
        number(resources["cpu"], "CPU", upper=100000)
        number(resources["memory_mb"], "memory", upper=100000000)
        file_mb = resources.get("file_mb", MAX_SOURCE // MIB)
        if type(file_mb) is not int or not 1 <= file_mb <= 1024:
            raise ValueError("invalid per-file byte limit")
        task.setdefault("deps", [])
        if not isinstance(task["deps"], list) or len(set(task["deps"])) != len(task["deps"]):
            raise ValueError("invalid dependencies")
        task.setdefault("timeout", 600)
        number(task["timeout"], "timeout", upper=86400)
        task.setdefault("max_attempts", 1)
        if type(task["max_attempts"]) is not int or not 1 <= task["max_attempts"] <= 20:
            raise ValueError("invalid attempts")
        if task["max_attempts"] > 1 and task.get("retry_safe") is not True:
            raise ValueError("retries require retry_safe=true")
        task.setdefault("cwd", ".")
        relative(task["cwd"])
        task.setdefault("outputs", [])
        if not isinstance(task["outputs"], list) or len(set(task["outputs"])) != len(task["outputs"]):
            raise ValueError("invalid outputs")
        for output in task["outputs"]:
            relative(output)
            if output.startswith(".elastic"):
                raise ValueError("reserved output name")
        if task.get("source_digest", source["digest"]) != source["digest"]:
            raise ValueError("task source digest differs")
        # Values are passed to execve, never to a shell. No inherited task secrets.
        env = task.setdefault("env", {})
        if not isinstance(env, dict) or any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", k) or not isinstance(v, str) or "\0" in v for k, v in env.items()):
            raise ValueError("invalid environment")
        tasks[name] = task
    if not tasks:
        raise ValueError("manifest has no tasks")
    if any(dep not in tasks for t in tasks.values() for dep in t["deps"]):
        raise ValueError("unknown dependency")
    indegree = {name: len(t["deps"]) for name, t in tasks.items()}
    children = {name: [] for name in tasks}
    for name, task in tasks.items():
        for dep in task["deps"]:
            children[dep].append(name)
    ready = [name for name, n in indegree.items() if n == 0]
    count = 0
    while ready:
        count += 1
        for name in children[ready.pop()]:
            indegree[name] -= 1
            if not indegree[name]:
                ready.append(name)
    if count != len(tasks):
        raise ValueError("dependency cycle")
    return tasks


def snapshot(source, base):
    """Canonical uncompressed tar: byte content and executable bit define identity."""
    root = (base / source.get("root", ".")).resolve()
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w", format=tarfile.USTAR_FORMAT) as archive:
        for name in sorted(source["files"]):
            name = relative(name)
            if PurePosixPath(name).parts[0].startswith(".elastic"):
                raise ValueError("reserved source name")
            file = root / name
            if file.is_symlink() or not file.is_file() or root not in file.resolve().parents:
                raise ValueError("input must be a regular file inside source root")
            if out.tell() + file.stat().st_size > MAX_SOURCE:
                raise ValueError("source exceeds byte budget")
            data = file.read_bytes()
            if out.tell() + len(data) > MAX_SOURCE:
                raise ValueError("source exceeds byte budget")
            info = tarfile.TarInfo(name)
            info.size, info.mode = len(data), 0o755 if file.stat().st_mode & 0o111 else 0o644
            archive.addfile(info, io.BytesIO(data))
    data = out.getvalue()
    if len(data) > MAX_SOURCE:
        raise ValueError("source exceeds byte budget")
    return data


@dataclasses.dataclass(frozen=True)
class Worker:
    host: str
    user: str = ""
    port: int = 22
    local: bool = False
    name: str = ""

    @property
    def key(self):
        return "head" if self.local else "%s@%s:%s" % (self.user, self.host, self.port)


def discover(studios=DEFAULT_STUDIOS, workers=DEFAULT_WORKERS):
    """Read both registries on every call; never retain removed authorization."""
    configs, diagnostics = [], []
    for file in (studios, workers):
        try:
            configs.append(json.loads(Path(file).read_text(encoding="utf-8-sig")))
        except (OSError, ValueError):
            configs.append({})
            diagnostics.append({"registry": str(file), "status": "unreadable"})
    staged = configs[1]
    defaults = staged.get("defaults", {}) if isinstance(staged, dict) else {}
    tailnet = defaults.get("tailnet", "tail42abc9.ts.net")
    result = {}
    for index, config in enumerate(configs):
        rows = config if isinstance(config, list) else config.get("studios" if index == 0 else "workers", []) if isinstance(config, dict) else []
        for row in rows:
            try:
                if row.get("enabled") is False or row.get("authorized") is False:
                    continue
                name = str(row.get("name", ""))
                local = row.get("local") is True or index == 0 and name in ("vps-head", "local")
                host = row.get("host") or row.get("ts_host") or ("ms-" + name if name else "")
                if index == 0 and not local and "." not in host and ":" not in host and "{{" not in host:
                    host += "." + tailnet
                user = row.get("user", defaults.get("user", "ms-terminal") if index == 0 else "")
                port = row.get("port", defaults.get("port", 2222) if index == 0 else 22)
                if not local and (not re.fullmatch(r"[A-Za-z0-9_{}.:%-]+", host) or host.startswith("-")):
                    raise ValueError("host")
                if user and (not re.fullmatch(r"[A-Za-z0-9_.-]+", user) or user.startswith("-")):
                    raise ValueError("user")
                if type(port) is not int or not 1 <= port <= 65535:
                    raise ValueError("port")
                worker = Worker(host, user, port, local, name or host)
                result[worker.key] = worker
            except (ValueError, TypeError, AttributeError):
                diagnostics.append({"registry": str((studios, workers)[index]), "status": "invalid_entry"})
    return result, diagnostics


def text(file, default=""):
    try:
        return Path(file).read_text().strip()
    except OSError:
        return default


def cgroup_dirs(proc="/proc", fs="/"):
    """Resolve v1/v2 mount roots, including ancestor limits, without escaping mounts."""
    groups = {}
    for line in text(Path(proc) / "self/cgroup").splitlines():
        _, controllers, name = line.split(":", 2)
        for controller in controllers.split(","):
            groups[controller] = name
    found = []
    for line in text(Path(proc) / "self/mountinfo").splitlines():
        left, sep, right = line.partition(" - ")
        if not sep:
            continue
        fields, mount = left.split(), right.split()
        if mount[0] not in ("cgroup", "cgroup2"):
            continue
        controllers = [""] if mount[0] == "cgroup2" else mount[2].split(",")
        for controller in controllers:
            if controller not in groups:
                continue
            base = Path(fs) / fields[4].lstrip("/")
            try:
                suffix = PurePosixPath(groups[controller]).relative_to(fields[3])
                if ".." in suffix.parts:
                    raise ValueError("outside namespace")
                leaf = base.joinpath(*suffix.parts)
            except ValueError:
                leaf = base  # Namespaced cgroup root still has effective limits.
            for directory in (leaf, *leaf.parents):
                if directory != base and base not in directory.parents:
                    break
                if directory not in found:
                    found.append(directory)
                if directory == base:
                    break
    return found


def effective_budget(affinity, mem_available, samples):
    cpu, memory, pids = float(len(affinity)), int(mem_available), None
    for sample in samples:
        quota, period = sample.get("cpu_max", "max 100000").split()
        if quota != "max":
            cpu = min(cpu, max(0.0, float(quota) / float(period)))
        limit, current = sample.get("memory_max", "max"), sample.get("memory_current")
        if limit != "max":
            # Unknown usage cannot make a finite cgroup appear unused.
            memory = min(memory, max(0, int(limit) - int(current)) if current is not None else 0)
        maximum = sample.get("pids_max", "max")
        if maximum != "max":
            available = max(0, int(maximum) - int(sample.get("pids_current", "0")))
            pids = available if pids is None else min(pids, available)
    return {"cpu": cpu, "memory_bytes": max(0, memory), "pids_available": pids}


def pressure(value, kind):
    for line in value.splitlines():
        parts = line.split()
        if parts and parts[0] == kind:
            return float(dict(item.split("=", 1) for item in parts[1:]).get("avg10", 0))
    return 0.0


def resource_probe():
    affinity = sorted(os.sched_getaffinity(0))
    meminfo = dict((k, int(v.split()[0]) * 1024) for k, v in (line.split(":", 1) for line in text("/proc/meminfo").splitlines()))
    samples, cpu_pressure, memory_pressure = [], 0.0, 0.0
    directories = cgroup_dirs()
    for directory in directories:
        sample = {}
        for key in ("cpu.max", "memory.max", "memory.current", "pids.max", "pids.current"):
            value = text(directory / key)
            if value:
                sample[key.replace(".", "_")] = value
        quota, period = text(directory / "cpu.cfs_quota_us"), text(directory / "cpu.cfs_period_us")
        if quota and period:
            sample["cpu_max"] = (quota if int(quota) > 0 else "max") + " " + period
        limit, current = text(directory / "memory.limit_in_bytes"), text(directory / "memory.usage_in_bytes")
        if limit:
            sample["memory_max"] = limit if int(limit) < 1 << 60 else "max"
            if current:
                sample["memory_current"] = current
        samples.append(sample)
        cpu_pressure = max(cpu_pressure, pressure(text(directory / "cpu.pressure"), "some"))
        memory_pressure = max(memory_pressure, pressure(text(directory / "memory.pressure"), "full"))
    if not directories or not any("cpu_max" in s for s in samples) or not any("memory_max" in s for s in samples):
        raise RuntimeError("cgroup accounting unavailable")
    budget = effective_budget(affinity, meminfo.get("MemAvailable", 0), samples)
    identity = "|".join((socket.gethostname(), text("/proc/sys/kernel/random/boot_id"), text("/proc/self/cgroup"), str(os.stat("/proc/self/ns/pid").st_ino)))
    budget.update(identity=digest(identity.encode()), hostname=socket.gethostname(), affinity=affinity,
                  cpu_pressure=cpu_pressure, memory_pressure=memory_pressure,
                  sampled_at=time.time(), accounting="affinity+cgroup_ancestors+MemAvailable",
                  cgroup_count=len(directories))
    return budget


@dataclasses.dataclass(frozen=True)
class Policy:
    cpu_fraction: float = 1.0
    memory_reserve: int = 128 * MIB
    cpu_pressure: float = 90.0
    memory_pressure: float = 10.0
    freshness: float = 30.0


def fits(sample, resources, reserved=(0.0, 0, 0), now=None, policy=Policy()):
    now = time.time() if now is None else now
    if sample.get("error") or not 0 <= now - sample["sampled_at"] <= policy.freshness:
        return False
    if sample["cpu_pressure"] >= policy.cpu_pressure or sample["memory_pressure"] >= policy.memory_pressure:
        return False
    return (reserved[0] + resources["cpu"] <= sample["cpu"] * policy.cpu_fraction + 1e-9
            and reserved[1] + math.ceil(resources["memory_mb"] * MIB) + WORKER_OVERHEAD <= sample["memory_bytes"] - policy.memory_reserve
            and (sample.get("pids_available") is None or reserved[2] + 8 <= sample["pids_available"]))


class Store:
    """All task transitions are fenced, transactional, and restartable."""

    def __init__(self, file, manifest, clock=time.time):
        self.clock = clock
        self.tasks = validate_manifest(manifest)
        self.db = sqlite3.connect(str(file), timeout=30, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
            CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY, spec TEXT NOT NULL,
              state TEXT NOT NULL, fence INTEGER NOT NULL DEFAULT 0, result TEXT);
            CREATE TABLE IF NOT EXISTS task_failures(task TEXT PRIMARY KEY REFERENCES tasks(id), reason TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS attempts(task TEXT, fence INTEGER, token TEXT UNIQUE,
              worker TEXT, source TEXT, lease REAL, acquired REAL, heartbeat REAL,
              started REAL, ended REAL, remote_started REAL, remote_ended REAL,
              state TEXT NOT NULL, result TEXT, PRIMARY KEY(task,fence));
            CREATE TABLE IF NOT EXISTS samples(at REAL, worker TEXT, value TEXT);
            CREATE TABLE IF NOT EXISTS quarantine(worker TEXT PRIMARY KEY, until REAL);
        """)
        signature = digest(canonical({"source": manifest["source"]["digest"], "tasks": self.tasks}))
        try:
            with self.transaction():
                old = self.db.execute("SELECT value FROM meta WHERE key='manifest'").fetchone()
                if old and old[0] != signature:
                    raise ValueError("state belongs to a different manifest/source")
                self.db.execute("INSERT OR IGNORE INTO meta VALUES('manifest',?)", (signature,))
                for name, task in self.tasks.items():
                    self.db.execute("INSERT OR IGNORE INTO tasks(id,spec,state) VALUES(?,?,'pending')", (name, canonical(task).decode()))
        except BaseException:
            self.db.close()
            raise
        self.source = manifest["source"]["digest"]
        self.namespace = signature[:24]

    @contextlib.contextmanager
    def transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise

    def states(self):
        return dict(self.db.execute("SELECT id,state FROM tasks"))

    def expire(self):
        now = self.clock()
        with self.transaction():
            rows = self.db.execute("SELECT * FROM attempts WHERE state='running' AND lease<=?", (now,)).fetchall()
            for row in rows:
                self.db.execute("UPDATE attempts SET state='expired',ended=? WHERE token=?", (now, row["token"]))
                self.quarantine(row)
                state = "pending" if row["fence"] < self.tasks[row["task"]]["max_attempts"] else "failed"
                self.db.execute("UPDATE tasks SET state=? WHERE id=? AND fence=?", (state, row["task"], row["fence"]))
            states = self.states()
            for name, task in self.tasks.items():
                if states[name] == "pending" and any(states[d] in ("failed", "blocked") for d in task["deps"]):
                    self.db.execute("UPDATE tasks SET state='blocked' WHERE id=?", (name,))
        return [dict(row) for row in rows]

    def ready(self):
        states = self.states()
        return [name for name, task in self.tasks.items() if states[name] == "pending" and all(states[d] == "done" for d in task["deps"])]

    def fail_pending(self, name, reason):
        """Persist a permanent preparation failure without inventing an attempt."""
        with self.transaction():
            if name not in self.ready():
                return False  # Another controller may already own or have finished it.
            self.db.execute("UPDATE tasks SET state='failed' WHERE id=? AND state='pending'", (name,))
            self.db.execute("INSERT INTO task_failures(task,reason) VALUES(?,?)", (name, reason))
        return True

    def reservations(self, worker):
        rows = self.db.execute("SELECT task FROM attempts WHERE worker=? AND state='running' AND lease>?", (worker, self.clock()))
        resources = [self.tasks[row[0]]["resources"] for row in rows]
        return sum(r["cpu"] for r in resources), sum(math.ceil(r["memory_mb"] * MIB) + WORKER_OVERHEAD for r in resources), 8 * len(resources)

    def quarantine(self, attempt):
        until = self.clock() + max(1, attempt["lease"] - attempt["heartbeat"]) + 10
        self.db.execute("INSERT INTO quarantine VALUES(?,?) ON CONFLICT(worker) DO UPDATE SET until=MAX(until,excluded.until)",
                        (attempt["worker"], until))

    def quarantined(self, worker):
        return self.db.execute("SELECT 1 FROM quarantine WHERE worker=? AND until>?", (worker, self.clock())).fetchone() is not None

    def acquire(self, name, worker, lease_seconds, sample=None, policy=Policy()):
        now, token = self.clock(), uuid.uuid4().hex
        with self.transaction():
            if name not in self.ready() or self.quarantined(worker):
                return None
            if sample is not None and not fits(sample, self.tasks[name]["resources"], self.reservations(worker), now, policy):
                return None
            row = self.db.execute("SELECT fence FROM tasks WHERE id=?", (name,)).fetchone()
            fence = row[0] + 1
            if fence > self.tasks[name]["max_attempts"]:
                return None
            self.db.execute("UPDATE tasks SET state='running',fence=? WHERE id=?", (fence, name))
            self.db.execute("INSERT INTO attempts(task,fence,token,worker,source,lease,acquired,heartbeat,state) VALUES(?,?,?,?,?,?,?,?,'running')",
                            (name, fence, token, worker, self.source, now + lease_seconds, now, now))
        return dict(self.db.execute("SELECT * FROM attempts WHERE token=?", (token,)).fetchone())

    def heartbeat(self, token, lease_seconds, remote_started=None):
        now = self.clock()
        with self.transaction():
            row = self.db.execute("SELECT * FROM attempts WHERE token=?", (token,)).fetchone()
            if not row or row["state"] != "running" or row["lease"] <= now:
                return False
            self.db.execute("UPDATE attempts SET lease=?,heartbeat=?,started=COALESCE(started,?),remote_started=COALESCE(remote_started,?) WHERE token=?",
                            (now + lease_seconds, now, now if remote_started is not None else None, remote_started, token))
        return True

    def finish(self, token, result, exit_code, remote_ended=None):
        now = self.clock()
        with self.transaction():
            row = self.db.execute("SELECT * FROM attempts WHERE token=?", (token,)).fetchone()
            if not row:
                return False
            if row["state"] == "done" and row["result"] == result:
                return True
            task = self.db.execute("SELECT fence,state FROM tasks WHERE id=?", (row["task"],)).fetchone()
            if row["state"] != "running" or row["lease"] <= now or row["fence"] != task["fence"] or task["state"] != "running":
                return False
            state = "done" if exit_code == 0 else "failed"
            if exit_code == 255:
                self.quarantine(row)
            next_state = state if state == "done" or row["fence"] >= self.tasks[row["task"]]["max_attempts"] else "pending"
            self.db.execute("UPDATE attempts SET state=?,ended=?,remote_ended=?,result=? WHERE token=?", (state, now, remote_ended, result, token))
            self.db.execute("UPDATE tasks SET state=?,result=? WHERE id=? AND fence=?", (next_state, result if state == "done" else None, row["task"], row["fence"]))
        return True

    def report(self):
        attempts = [dict(row) for row in self.db.execute("SELECT * FROM attempts ORDER BY acquired,task,fence")]
        events = []
        for row in attempts:
            if row["started"] is not None:
                # Expiry is a detection time, not an observed process end.
                end = row["heartbeat"] if row["state"] == "expired" else row["ended"] or row["heartbeat"]
                if end > row["started"]:
                    events.extend([(row["started"], 1, row["worker"]), (end, -1, row["worker"])])
            row.pop("token")
        active, peak, peak_nodes, area, previous = {}, 0, 0, 0.0, None
        for at, delta, worker in sorted(events):
            if previous is not None:
                area += sum(active.values()) * (at - previous)
            active[worker] = active.get(worker, 0) + delta
            if not active[worker]:
                del active[worker]
            peak, peak_nodes = max(peak, sum(active.values())), max(peak_nodes, len(active))
            previous = at
        return {"source_digest": self.source, "namespace": self.namespace, "states": self.states(), "attempts": attempts,
                "task_failures": dict(self.db.execute("SELECT task,reason FROM task_failures ORDER BY task")),
                "peak_observed_task_overlap": peak, "peak_observed_node_overlap": peak_nodes,
                "observed_task_seconds": area, "agent_processes_claimed": 0,
                "interval_basis": "HEAD receipt times; includes transport delay; expired spans end at last heartbeat, not assumed exit",
                "interval_limit": "receipt overlap is not CPU utilization or clock-synchronized proof of process overlap",
                "quarantine": [dict(row) for row in self.db.execute("SELECT * FROM quarantine")],
                "sample_count": self.db.execute("SELECT COUNT(*) FROM samples").fetchone()[0],
                "samples": [dict(at=r[0], worker=r[1], **json.loads(r[2])) for r in self.db.execute(
                    "SELECT * FROM samples WHERE rowid IN (SELECT MAX(rowid) FROM samples GROUP BY worker) ORDER BY at")]}


def select_worker(samples, resources, store, now, policy):
    candidates, identities = [], set()
    for key, sample in sorted(samples.items()):
        identity = sample.get("identity")
        if not identity or identity in identities or store.quarantined(identity):
            continue
        reserved = store.reservations(identity)
        if fits(sample, resources, reserved, now, policy):
            identities.add(identity)
            candidates.append((reserved[0] / sample["cpu"], reserved[1], key))
    return min(candidates)[2] if candidates else None


def put_object(root, data):
    key = digest(data)
    root.mkdir(parents=True, exist_ok=True)
    target = root / key
    if target.exists():
        if digest(target.read_bytes()) != key:
            raise ValueError("corrupted content-addressed object")
        return key
    fd, temp = tempfile.mkstemp(dir=root)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, target)
        if hasattr(os, "O_DIRECTORY"):
            directory = os.open(root, os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(temp)
    return key


def add_result_member(archive, target, name):
    """Keep result artifacts private while retaining executable status."""
    info = tarfile.TarInfo(name)
    target_stat = target.stat()
    info.size = target_stat.st_size
    info.mode = 0o700 if target_stat.st_mode & 0o111 else 0o600
    with target.open("rb") as stream:
        archive.addfile(info, stream)


def unpack(data, directory):
    if len(data) > MAX_SOURCE:
        raise ValueError("oversized source")
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
        total, seen = 0, set()
        for member in archive:
            name = relative(member.name)
            total += member.size
            if not member.isfile() or name in seen or total > MAX_SOURCE:
                raise ValueError("invalid source member")
            seen.add(name)
            target = directory / name
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open("xb") as output, archive.extractfile(member) as source:
                output.write(source.read())
            target.chmod(member.mode & 0o755)


def process_rss(pid):
    """Conservative sum over live descendants; shared pages can be counted twice."""
    todo, seen, total = [pid], set(), 0
    while todo:
        child = todo.pop()
        if child in seen:
            continue
        seen.add(child)
        if len(seen) > 512:
            return 1 << 62
        status = text("/proc/%d/status" % child)
        for line in status.splitlines():
            if line.startswith("VmRSS:"):
                total += int(line.split()[1]) * 1024
        try:
            tids = list(Path("/proc/%d/task" % child).iterdir())
        except OSError:
            continue  # Process exited between status and thread enumeration.
        if len(tids) > 512:
            return 1 << 62
        for tid in tids:
            todo.extend(int(p) for p in text(tid / "children").split())
    return total


def worker_main():
    """Only called inside cluster processes bootstrapped over SSH stdin."""
    request = json.loads(sys.stdin.buffer.readline(MAX_SOURCE * 2))
    if request["op"] == "probe":
        print(json.dumps(resource_probe()), flush=True)
        return
    if request["op"] == "stage":
        source = base64.b64decode(request["archive"], validate=True)
        runner = base64.b64decode(request["runner"], validate=True)
        if digest(source) != request["source_digest"] or digest(runner) != request["runner_digest"]:
            raise ValueError("staging digest mismatch")
        root = Path(request["remote_root"])
        source_key = put_object(root / "inputs", source)
        runner_key = put_object(root / "runners", runner)
        (root / "inputs" / source_key).chmod(0o444)
        (root / "runners" / runner_key).chmod(0o555)
        print(json.dumps({"source_digest": source_key, "runner_digest": runner_key, **resource_probe()}), flush=True)
        return
    token = request["token"]
    lease_seconds = request["lease_seconds"]
    task = request["task"]
    root = Path(request["remote_root"]) / request["namespace"]
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    work = Path(tempfile.mkdtemp(prefix=token + "-", dir=root))
    state = {"deadline": time.monotonic() + lease_seconds, "proc": None, "stop": False, "phase": "staging", "reason": "", "remote_started": None}
    lock, output_lock = threading.Lock(), threading.Lock()

    def kill(reason):
        with lock:
            state["stop"], state["reason"] = True, reason
            proc = state["proc"]
        if proc and proc.poll() is None:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)

    def emit(kind, **data):
        try:
            with output_lock:
                sys.stdout.buffer.write(PREFIX + canonical(dict(kind=kind, token=token, **data)) + b"\n")
                sys.stdout.buffer.flush()
        except (BrokenPipeError, OSError):
            kill("controller_disconnected")

    def renewals():
        pending = b""
        while True:
            chunk = os.read(sys.stdin.fileno(), 4096)
            if not chunk:
                kill("controller_disconnected")
                return
            pending += chunk
            if len(pending) > 4096:
                kill("protocol")
                return
            while b"\n" in pending:
                line, pending = pending.split(b"\n", 1)
                try:
                    message = json.loads(line)
                    if message.get("token") != token:
                        continue
                    if message.get("op") == "renew":
                        with lock:
                            # A late renewal cannot resurrect expired execution.
                            if not state["stop"] and time.monotonic() < state["deadline"]:
                                state["deadline"] = time.monotonic() + lease_seconds
                    elif message.get("op") == "cancel":
                        kill("lease_revoked")
                        return
                except ValueError:
                    kill("protocol")
                    return

    def watch():
        # Do not emit here: a full stdout pipe must not block the lease watchdog.
        while not completed.wait(0.25):
            with lock:
                expired, stopped, proc = time.monotonic() >= state["deadline"], state["stop"], state["proc"]
            if expired:
                kill("lease_expired")
            if expired or stopped:
                return
            if proc and proc.poll() is None and process_rss(proc.pid) > task["resources"]["memory_mb"] * MIB:
                kill("rss_budget_exceeded")
                return

    def heartbeats():
        while not completed.wait(min(2.0, lease_seconds / 3)):
            emit("heartbeat", phase=state["phase"], remote_started=state["remote_started"])

    completed = threading.Event()
    threading.Thread(target=renewals, daemon=True).start()
    threading.Thread(target=watch, daemon=True).start()
    threading.Thread(target=heartbeats, daemon=True).start()
    emit("heartbeat", phase="staging")
    remote_started, remote_ended, code = None, None, 125
    try:
        data = base64.b64decode(request["archive"], validate=True)
        if digest(data) != request["source_digest"]:
            raise ValueError("source digest mismatch")
        # Cache identity is independent of task, attempt and scheduler job-N names.
        put_object(root / "inputs", data)
        unpack(data, work)
        total = len(data)
        for name, encoded in request.get("dependencies", {}).items():
            dep = base64.b64decode(encoded, validate=True)
            total += len(dep)
            if total > MAX_SOURCE or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}", name):
                raise ValueError("dependency byte budget")
            directory = work / ".elastic-deps" / name
            directory.mkdir(parents=True)
            unpack(dep, directory)
        if state["stop"]:
            raise RuntimeError("lease ended during staging")
        env = {k: v for k, v in os.environ.items() if k in ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "SSL_CERT_FILE", "SSL_CERT_DIR")}
        env.update(task.get("env", {}))
        cpu = max(1, math.ceil(task["resources"]["cpu"]))
        env.update(GOMAXPROCS=str(cpu), OMP_NUM_THREADS=str(cpu), OPENBLAS_NUM_THREADS=str(cpu),
                   ELASTIC_TASK=task["id"], ELASTIC_ATTEMPT=str(request["fence"]), ELASTIC_FENCE=token,
                   ELASTIC_SOURCE=request["source_digest"], ELASTIC_DEPS=str(work / ".elastic-deps"))
        # File-size and affinity bounds are set in a new Python exec wrapper,
        # avoiding unsafe preexec_fn in this multithreaded worker.
        wrapper = ("import ctypes,os,resource,sys;assert ctypes.CDLL(None).prctl(1,9,0,0,0)==0;"
                   "assert os.getppid()==int(sys.argv[3]);resource.setrlimit(resource.RLIMIT_FSIZE,(%d,%d));"
                   "a=sorted(os.sched_getaffinity(0));n=int(sys.argv[1]);s=int(sys.argv[2])%%len(a);"
                   "os.sched_setaffinity(0,{a[(s+i)%%len(a)] for i in range(min(n,len(a)))});"
                   "os.execvpe(sys.argv[4],sys.argv[4:],os.environ)") % (task["resources"].get("file_mb", MAX_SOURCE // MIB) * MIB,
                                                                      task["resources"].get("file_mb", MAX_SOURCE // MIB) * MIB)
        log_bytes = [0, 0]

        def capture(stream, file, index):
            with stream:
                while True:
                    data = stream.read(16384)
                    if not data:
                        return
                    if log_bytes[index] < MAX_LOG:
                        file.write(data[:MAX_LOG - log_bytes[index]])
                    log_bytes[index] += len(data)

        with (work / ".elastic.stdout").open("wb") as stdout, (work / ".elastic.stderr").open("wb") as stderr:
            proc = subprocess.Popen([sys.executable, "-c", wrapper, str(cpu), str(int(token[:8], 16)), str(os.getpid()), *task["argv"]],
                                    cwd=work / task.get("cwd", "."), env=env, stdin=subprocess.DEVNULL,
                                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
            captures = [threading.Thread(target=capture, args=(stream, file, index), daemon=True)
                        for index, (stream, file) in enumerate(((proc.stdout, stdout), (proc.stderr, stderr)))]
            for thread in captures:
                thread.start()
            with lock:
                state["proc"] = proc
                stopped = state["stop"]
            if stopped:
                kill("lease_revoked")
            remote_started = time.time()
            monotonic_start = time.monotonic()
            state.update(phase="executing", remote_started=remote_started)
            emit("started", remote_started=remote_started, hostname=socket.gethostname())
            try:
                code = proc.wait(timeout=task["timeout"])
            except subprocess.TimeoutExpired:
                kill("task_timeout")
                proc.wait()
                code = 124
            remote_ended = time.time()
            elapsed = time.monotonic() - monotonic_start
            # Descendants must not survive a task and overlap an admitted retry.
            with contextlib.suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)
            for thread in captures:
                thread.join(timeout=2)
                if thread.is_alive():
                    raise RuntimeError("descendant kept log stream open")
        state["phase"] = "collecting"
        result = io.BytesIO()
        with tarfile.open(fileobj=result, mode="w", format=tarfile.USTAR_FORMAT) as archive:
            for name in [".elastic.stdout", ".elastic.stderr", *task.get("outputs", [])]:
                name = relative(name)
                target = work / name
                if not target.exists():
                    if name in task.get("outputs", []):
                        code = code or 126
                    continue
                if target.is_symlink() or not target.is_file() or work not in target.resolve().parents or result.tell() + target.stat().st_size > MAX_RESULT - 10240:
                    raise ValueError("invalid or oversized artifact")
                add_result_member(archive, target, name)
        payload = result.getvalue()
        if len(payload) > MAX_RESULT:
            raise ValueError("oversized result")
        emit("finished", exit_code=code, remote_started=remote_started, remote_ended=remote_ended,
             reason=state["reason"], archive=base64.b64encode(payload).decode(), result_digest=digest(payload),
             process_elapsed_seconds=elapsed, log_bytes=log_bytes, logs_truncated=any(n > MAX_LOG for n in log_bytes),
             enforcement="admission+affinity+file_size+timeout+lease_process_group+sampled_descendant_RSS; no delegated cgroup hard limits")
    except Exception as error:
        kill("worker_" + type(error).__name__)
        emit("finished", exit_code=125, remote_started=remote_started, remote_ended=remote_ended,
             reason=state["reason"], archive="", result_digest=digest(b""))
    finally:
        completed.set()
        # Retain only content-addressed inputs and published results, not mutable
        # attempt directories. A killed worker may leave an unreferenced directory.
        if work.parent == root and not work.is_symlink():
            shutil.rmtree(work, ignore_errors=True)


BOOTSTRAP = "import base64,sys,types;m=types.ModuleType('_elastic_worker');sys.modules[m.__name__]=m;exec(compile(base64.b64decode(sys.stdin.buffer.readline()),'<elastic>','exec'),m.__dict__)"


def command(worker):
    argv = ["python3", "-u", "-c", BOOTSTRAP]
    if worker.local:
        return argv
    dest = worker.user + "@" + worker.host if worker.user else worker.host
    return ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=5",
            "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=2", "-p", str(worker.port), dest, shlex.join(argv)]


class Session:
    def __init__(self, worker, request, script):
        self.worker, self.request, self.script = worker, request, script
        self.proc = None
        self.outgoing = queue.Queue(maxsize=8)
        self.stopped = threading.Event()

    def send(self, value):
        with contextlib.suppress(queue.Full):
            self.outgoing.put_nowait(value)

    def write(self):
        try:
            self.proc.stdin.write(base64.b64encode(self.script) + b"\n" + canonical(self.request) + b"\n")
            self.proc.stdin.flush()
            while not self.stopped.is_set():
                try:
                    message = self.outgoing.get(timeout=0.25)
                except queue.Empty:
                    continue
                self.proc.stdin.write(canonical(message) + b"\n")
                self.proc.stdin.flush()
        except (BrokenPipeError, OSError, ValueError):
            pass
        finally:
            with contextlib.suppress(OSError, ValueError):
                self.proc.stdin.close()

    def run(self, events):
        token = self.request["token"]
        try:
            self.proc = subprocess.Popen(command(self.worker), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
            threading.Thread(target=self.write, daemon=True).start()
            while True:
                line = self.proc.stdout.readline(MAX_RESULT * 2)
                if not line:
                    break
                if not line.startswith(PREFIX):
                    continue
                try:
                    value = json.loads(line[len(PREFIX):])
                except ValueError:
                    break
                if value.get("token") == token:
                    events.put((token, value), timeout=5)
            return self.proc.wait(timeout=5)
        except Exception:
            return 255
        finally:
            self.close()
            if self.proc:
                self.proc.stdout.close()

    def close(self):
        if self.proc:
            self.send({"op": "cancel", "token": self.request["token"]})
            if self.proc.poll() is None:
                with contextlib.suppress(subprocess.TimeoutExpired):
                    self.proc.wait(timeout=1)
            self.stopped.set()
            if self.proc.poll() is None:
                self.proc.kill()  # EOF revokes remote leases; child also uses PDEATHSIG.
            with contextlib.suppress(subprocess.TimeoutExpired):
                self.proc.wait(timeout=5)


def probe_worker(worker, script, timeout=15):
    try:
        request = canonical({"op": "probe"})
        result = subprocess.run(command(worker), input=base64.b64encode(script) + b"\n" + request + b"\n",
                                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=timeout)
        sample = json.loads(result.stdout) if result.returncode == 0 else {"error": "probe_exit_%d" % result.returncode}
        # Wall time on a worker need not agree with HEAD. Freshness uses receipt.
        if "sampled_at" in sample:
            sample["remote_sampled_at"], sample["sampled_at"] = sample["sampled_at"], time.time()
        return sample
    except Exception as error:
        return {"error": type(error).__name__, "sampled_at": time.time()}


def native_command(task, source_digest, runner_digest, remote_root, wave):
    """Native batch commands carry no source/shell script interpolation."""
    if task.get("deps") or task.get("retry_safe") is not True:
        raise ValueError("native batches require independent retry_safe checks")
    if any(not re.fullmatch(r"[0-9a-f]{64}", value) for value in (source_digest, runner_digest)):
        raise ValueError("invalid native digest")
    if not re.fullmatch(r"wave-[0-9a-f]{32}", wave) or not Path(remote_root).is_absolute():
        raise ValueError("invalid native location")
    payload = base64.b64encode(canonical(task)).decode()
    if len(payload) > 32768:
        raise ValueError("native task command exceeds argument budget")
    return shlex.join(["python3", str(Path(remote_root) / "runners" / runner_digest), "native-task",
                       "--task-payload", payload, "--source-digest", source_digest,
                       "--runner-digest", runner_digest, "--remote-root", remote_root, "--wave", wave])


def prepare_batch(args, manifest, archive):
    """Stage to every currently registered worker before emitting a native wave.

    This is a stateless-check adapter. Native scheduling still uses its snapshot;
    each job rechecks real budgets. Use `run` for continuous discovery/admission.
    """
    tasks = validate_manifest(manifest)
    script = Path(__file__).read_bytes()
    runner_digest = digest(script)
    wave = "wave-" + uuid.uuid4().hex
    lines = [native_command(task, digest(archive), runner_digest, args.remote_root, wave) for task in tasks.values()]
    output = args.state.resolve() / wave
    output.mkdir(parents=True)
    workers, diagnostics = discover(args.studios, args.workers)
    request = canonical(dict(op="stage", archive=base64.b64encode(archive).decode(), runner=base64.b64encode(script).decode(),
                             source_digest=digest(archive), runner_digest=runner_digest, remote_root=args.remote_root))

    def stage(worker):
        try:
            proc = subprocess.run(command(worker), input=base64.b64encode(script) + b"\n" + request + b"\n",
                                  stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=max(30, args.probe_timeout))
            value = json.loads(proc.stdout) if proc.returncode == 0 else {"error": "stage_exit_%d" % proc.returncode}
            if not isinstance(value, dict) or not value.get("error") and (value.get("source_digest") != digest(archive) or value.get("runner_digest") != runner_digest):
                raise ValueError("staging receipt mismatch")
            return value
        except Exception as error:
            return {"error": type(error).__name__}

    head = resource_probe()
    jobs = max(1, min(args.probe_jobs, head["memory_bytes"] // WORKER_OVERHEAD))
    if len(tasks) * 3 * MAX_NATIVE_BUNDLE > max(0, head["memory_bytes"] - 256 * MIB):
        raise ValueError("native result budget exceeds HEAD memory; split the real checks into waves")
    with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
        futures = {key: pool.submit(stage, worker) for key, worker in workers.items()}
        staged = {key: future.result() for key, future in futures.items()}
    # Native batch has no verified binding to the successfully staged subset.
    # Keep every staging result, but publish runnable inputs only for a full stage.
    ready = bool(staged) and all("error" not in sample for sample in staged.values())
    receipt = dict(wave=wave, source_digest=digest(archive), runner_digest=runner_digest,
                   staged=staged, registry_diagnostics=diagnostics, native_retries=2, per_node=1,
                   status="ready" if ready else "blocked",
                   limits="all discovered workers must stage; native pool is not bound to staged identities; "
                          "unstaged/new nodes fail closed; run prepare-batch again for the next wave")
    if ready:
        tasks_file = output / "tasks.txt"
        tasks_file.write_text("\n".join(lines) + "\n")
        # MSCOMPUTE_STATE_DIR isolates Rust's global job-N checkpoint keys.
        scheduler_state = output / "scheduler-state"
        scheduler_state.mkdir()
        receipt.update(tasks_file=str(tasks_file), scheduler_state=str(scheduler_state),
                       head_command="msc rs status --json >/dev/null && " + shlex.join([
                           "env", "MSCOMPUTE_STATE_DIR=" + str(scheduler_state), "msc", "rs", "batch",
                           "--tasks-file", str(tasks_file), "--per-node", "1", "--retries", "2",
                           "--timeout", str(math.ceil(max(task["timeout"] for task in tasks.values()) + 180)),
                           "--transport", "ssh", "--json"]))
    else:
        receipt["blocked_reason"] = "staging_incomplete"
    (output / "staging.json").write_bytes(canonical(receipt) + b"\n")
    print(json.dumps(receipt, indent=2))
    return 0 if ready else 1


def native_bundle(state, wave, task):
    """ASCII JSON: the actual report and only its referenced CAS result objects."""
    if not re.fullmatch(r"wave-[0-9a-f]{32}", wave) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}", task):
        raise ValueError("invalid native artifact location")
    root = Path(state).resolve()
    prefix = PurePosixPath("artifacts/reality/native") / wave / task
    files, total = {}, 0

    def include(relative_path, limit, key=None):
        nonlocal total
        name = str(prefix / relative_path)
        if name in files:
            return base64.b64decode(files[name], validate=True)
        file = root / relative_path
        if file.is_symlink() or file.resolve() != file or not file.is_file():
            raise ValueError("native artifact must be a regular file inside state")
        with file.open("rb") as stream:
            data = stream.read(limit + 1)
        if len(data) > limit or key is not None and digest(data) != key:
            raise ValueError("native artifact exceeds budget or digest differs")
        total += len(data)
        if total > MAX_RESULT + 2 * MIB:
            raise ValueError("native decoded artifact budget exceeded")
        files[name] = base64.b64encode(data).decode("ascii")
        return data

    def include_object(key, limit):
        if not isinstance(key, str) or not re.fullmatch(r"[0-9a-f]{64}", key):
            raise ValueError("invalid native object reference")
        return include("objects/" + key, limit, key)

    report = json.loads(include("report.json", MIB))
    if not isinstance(report, dict) or set(report.get("states", {})) != {task} or not isinstance(report.get("attempts"), list):
        raise ValueError("native report differs from task")
    for attempt in report["attempts"]:
        if not isinstance(attempt, dict) or attempt.get("task") != task:
            raise ValueError("native attempt differs from task")
        key = attempt.get("result")
        if key is not None:
            if attempt.get("state") not in ("done", "failed"):
                raise ValueError("native result lacks a fenced terminal attempt")
            result = json.loads(include_object(key, 64 * 1024))
            if not isinstance(result, dict):
                raise ValueError("invalid native result metadata")
            archive_key = result["archive_digest"]
            if result.get("result_digest") != archive_key:
                raise ValueError("native result archive reference differs")
            include_object(archive_key, MAX_RESULT)
    payload = canonical(files)
    if len(payload) > MAX_NATIVE_BUNDLE:
        raise ValueError("native encoded artifact budget exceeded")
    return payload


def native_task(args):
    if not re.fullmatch(r"wave-[0-9a-f]{32}", args.wave or ""):
        raise ValueError("invalid native wave")
    if any(not re.fullmatch(r"[0-9a-f]{64}", value or "") for value in (args.source_digest, args.runner_digest)):
        raise ValueError("invalid native digest")
    if digest(Path(__file__).read_bytes()) != args.runner_digest:
        raise ValueError("native runner changed")
    task = json.loads(base64.b64decode(args.task_payload, validate=True))
    if task.get("retry_safe") is not True:
        raise ValueError("native retries require retry_safe=true")
    # The outer native scheduler owns retries; every execution has its own state.
    task["max_attempts"] = 1
    archive = (Path(args.remote_root) / "inputs" / args.source_digest).read_bytes()
    if len(archive) > MAX_SOURCE or digest(archive) != args.source_digest:
        raise ValueError("native source changed")
    manifest = {"source": {"digest": args.source_digest, "files": ["snapshot"]}, "tasks": [task]}
    task = validate_manifest(manifest)[task["id"]]
    if not fits(resource_probe(), task["resources"]):
        raise ValueError("native node has insufficient current budget")
    args.state = Path(args.remote_root) / args.wave / (task["id"] + "-" + uuid.uuid4().hex)
    args.state.mkdir(parents=True)
    args.workers = str(args.state / "worker.json")
    Path(args.workers).write_text('[{"host":"localhost","local":true,"name":"native-slot"}]')
    args.studios = str(args.state / "no-other-workers")
    args.max_running, args.probe_jobs, args.max_seconds = 1, 1, task["timeout"] + 120
    code = run_controller(args, manifest, archive)
    bundle = native_bundle(args.state, args.wave, task["id"])
    print(json.dumps({"kind": "native_receipt", "task": task["id"], "wave": args.wave,
                      "source_digest": args.source_digest, "runner_digest": args.runner_digest,
                      "hostname": socket.gethostname(), "exit_code": code, "state_dir": str(args.state),
                      "report_digest": digest((args.state / "report.json").read_bytes()),
                      "bundle_digest": digest(bundle), "bundle_bytes": len(bundle)}), flush=True)
    print("REALITY_BUNDLE_BEGIN\n" + bundle.decode("ascii") + "\nREALITY_BUNDLE_END", flush=True)
    return code


def run_controller(args, manifest, archive):
    args.state.mkdir(parents=True, exist_ok=True)
    store = Store(args.state / "state.sqlite3", manifest)
    put_object(args.state / "inputs", archive)
    script = Path(__file__).read_bytes()
    events = queue.Queue(maxsize=max(8, args.max_running * 4))
    running, probes, samples, workers = {}, {}, {}, {}
    policy = Policy(freshness=args.refresh * 2 + args.probe_timeout)
    start, next_refresh, next_report = time.monotonic(), 0.0, 0.0
    encoded_archive = base64.b64encode(archive).decode()
    controller_slots = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.probe_jobs) as probe_pool, concurrent.futures.ThreadPoolExecutor(max_workers=args.max_running) as pool:
        try:
            while True:
                now = time.monotonic()
                if now >= next_refresh:
                    head = resource_probe()
                    # Bound transport payloads/JSON decoding as well as task RAM.
                    controller_slots = max(0, (head["memory_bytes"] - 256 * MIB) // (2 * MAX_SOURCE + 4 * MAX_RESULT))
                    workers, diagnostics = discover(args.studios, args.workers)
                    samples = {k: v for k, v in samples.items() if k in workers}
                    for key, worker in workers.items():
                        if key not in probes:
                            probes[key] = probe_pool.submit(probe_worker, worker, script, args.probe_timeout)
                    next_refresh = now + args.refresh
                for key, future in list(probes.items()):
                    if future.done():
                        sample = future.result()
                        if key in workers:
                            samples[key] = sample
                            store.db.execute("INSERT INTO samples VALUES(?,?,?)", (time.time(), key, canonical(sample).decode()))
                        del probes[key]
                for old in store.expire():
                    if old["token"] in running:
                        running[old["token"]][0].send({"op": "cancel", "token": old["token"]})
                while True:
                    try:
                        token, event = events.get_nowait()
                    except queue.Empty:
                        break
                    if token not in running:
                        continue
                    session, future = running[token]
                    kind = event.get("kind")
                    if kind in ("heartbeat", "started"):
                        if store.heartbeat(token, args.lease, event.get("remote_started")):
                            session.send({"op": "renew", "token": token})
                        else:
                            session.send({"op": "cancel", "token": token})
                    elif kind == "finished":
                        payload = base64.b64decode(event["archive"], validate=True)
                        if len(payload) > MAX_RESULT or digest(payload) != event["result_digest"]:
                            store.finish(token, None, 125)
                        else:
                            result = {k: v for k, v in event.items() if k not in ("token", "archive")}
                            result["archive_digest"] = put_object(args.state / "objects", payload)
                            key = put_object(args.state / "objects", canonical(result))
                            store.finish(token, key, event["exit_code"], event.get("remote_ended"))
                        session.send({"op": "cancel", "token": token})
                for token, (session, future) in list(running.items()):
                    if future.done():
                        # Drain its last events before declaring a disconnect.
                        if not events.empty():
                            continue
                        store.finish(token, None, 255)
                        del running[token]
                for name in store.ready():
                    if len(running) >= min(args.max_running, controller_slots):
                        break
                    task = store.tasks[name]
                    key = select_worker(samples, task["resources"], store, time.time(), policy)
                    if key is None:
                        continue
                    dependencies, total = {}, len(archive)
                    for dep in task["deps"]:
                        result_key = store.db.execute("SELECT result FROM tasks WHERE id=?", (dep,)).fetchone()[0]
                        metadata = (args.state / "objects" / result_key).read_bytes()
                        if digest(metadata) != result_key:
                            raise ValueError("corrupted dependency metadata")
                        result = json.loads(metadata)
                        payload = (args.state / "objects" / result["archive_digest"]).read_bytes()
                        if digest(payload) != result["archive_digest"]:
                            raise ValueError("corrupted dependency object")
                        total += len(payload)
                        dependencies[dep] = base64.b64encode(payload).decode()
                    if total > MAX_SOURCE:
                        store.fail_pending(name, "combined input byte budget exceeded (%d > %d bytes)" % (total, MAX_SOURCE))
                        continue
                    lease = store.acquire(name, samples[key]["identity"], args.lease, samples[key], policy)
                    if lease is None:
                        continue
                    request = dict(op="run", token=lease["token"], fence=lease["fence"], namespace=store.namespace,
                                   task=task, lease_seconds=args.lease, source_digest=store.source,
                                   archive=encoded_archive, dependencies=dependencies, remote_root=args.remote_root)
                    session = Session(workers[key], request, script)
                    running[lease["token"]] = (session, pool.submit(session.run, events))
                states = store.states()
                done = all(s in ("done", "failed", "blocked") for s in states.values()) and not running
                timed_out = time.monotonic() - start >= args.max_seconds
                if now >= next_report or done or timed_out:
                    report = store.report()
                    report.update(registry_diagnostics=diagnostics, registered_workers=len(workers),
                                  currently_probed_workers=len(samples), controller_hostname=socket.gethostname(),
                                  controller_digest=digest(script), controller_payload_slots=controller_slots)
                    data = canonical(report)
                    temporary = args.state / ("report." + uuid.uuid4().hex + ".tmp")
                    temporary.write_bytes(data + b"\n")
                    os.replace(temporary, args.state / "report.json")
                    next_report = now + 1
                    if done or timed_out:
                        put_object(args.state / "reports", data)
                if done:
                    return 0 if all(s == "done" for s in states.values()) else 1
                if timed_out:
                    return 2  # Pending tasks remain resumable; no invented success.
                time.sleep(0.1)
        finally:
            for token, (session, future) in running.items():
                session.send({"op": "cancel", "token": token})
                session.close()
            store.db.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("mode", choices=("discover", "probe", "snapshot", "run", "prepare-batch", "native-task"))
    parser.add_argument("manifest", nargs="?", type=Path)
    parser.add_argument("--studios", default=DEFAULT_STUDIOS)
    parser.add_argument("--workers", default=DEFAULT_WORKERS)
    parser.add_argument("--state", type=Path, default=Path("artifacts/reality/elastic"))
    parser.add_argument("--refresh", type=float, default=10)
    parser.add_argument("--lease", type=float, default=60)
    parser.add_argument("--probe-timeout", type=float, default=15)
    parser.add_argument("--probe-jobs", type=int, default=16)
    parser.add_argument("--max-running", type=int, default=128)
    parser.add_argument("--max-seconds", type=float, default=3600)
    parser.add_argument("--remote-root", default="/tmp/fabric-elastic")
    parser.add_argument("--task-payload")
    parser.add_argument("--source-digest")
    parser.add_argument("--runner-digest")
    parser.add_argument("--wave")
    args = parser.parse_args(argv)
    for name in ("refresh", "lease", "probe_timeout", "max_seconds"):
        number(getattr(args, name), name)
    if args.lease < 6 or not 1 <= args.probe_jobs <= 128 or not 1 <= args.max_running <= 1024:
        parser.error("lease >=6; 1..128 probe jobs; 1..1024 running processes")
    if args.mode == "native-task":
        return native_task(args)
    if args.mode in ("discover", "probe"):
        workers, diagnostics = discover(args.studios, args.workers)
        result = {"workers": {key: dataclasses.asdict(value) for key, value in workers.items()}, "diagnostics": diagnostics}
        if args.mode == "probe":
            script = Path(__file__).read_bytes()
            with concurrent.futures.ThreadPoolExecutor(max_workers=args.probe_jobs) as pool:
                futures = {key: pool.submit(probe_worker, w, script, args.probe_timeout) for key, w in workers.items()}
                result["samples"] = {key: future.result() for key, future in futures.items()}
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0
    if not args.manifest:
        parser.error("manifest required")
    manifest = json.loads(args.manifest.read_text(encoding="utf-8-sig"))
    archive = snapshot(manifest["source"], args.manifest.resolve().parent)
    if args.mode == "snapshot":
        print(json.dumps({"source_digest": digest(archive), "archive_bytes": len(archive)}))
        return 0
    validate_manifest(manifest)
    if digest(archive) != manifest["source"]["digest"]:
        parser.error("source digest mismatch; snapshot the intended inputs first")
    if args.mode == "prepare-batch":
        return prepare_batch(args, manifest, archive)
    return run_controller(args, manifest, archive)


if __name__ == "_elastic_worker":
    worker_main()
elif __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, KeyError, TypeError) as error:
        # Do not dump manifests, environment values, registry contents, or SSH stderr.
        print("elastic: invalid input (" + type(error).__name__ + ")", file=sys.stderr)
        sys.exit(2)
