"""Remote transport helper. Commands are data on stdin; snapshots and runs are fresh.

This is transport and source integrity, not an OS security sandbox.
"""
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import shutil
import stat
import subprocess
import sys
import tarfile
import time
import zipfile


SSH = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=5"]
MAX_BYTES = 4 * 1024 ** 3
MAX_FILES = 100000


def require(ok, message):
    if not ok:
        raise ValueError(message)


def relative(value):
    require(isinstance(value, str) and value and not re.search(r"[\\:\x00-\x1f]", value)
            and not value.startswith(("/", "-")), "invalid relative path")
    require(all(p not in ("", ".", "..") and not p.endswith((".", " ")) for p in value.split("/")), "invalid path component")
    return value


def plain(path):
    for part in (path, *path.parents):
        require(not part.is_symlink(), "linked path")
    return path


def sha(path):
    value = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def write_json(path, value):
    temporary = path.with_suffix(".tmp-" + secrets.token_hex(6))
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    os.replace(temporary, path)


def source_map(items):
    require(isinstance(items, list) and 0 < len(items) <= MAX_FILES, "invalid manifest count")
    result = {}
    for item in items:
        name = relative(item["path"])
        require(name not in result and type(item["bytes"]) is int and 0 <= item["bytes"] <= MAX_BYTES
                and re.fullmatch(r"[0-9a-f]{64}", item["sha256"]), "invalid source record")
        result[name] = item
    require(sum(x["bytes"] for x in result.values()) <= MAX_BYTES, "source exceeds byte limit")
    return result


def verify_tree(root, items):
    expected = source_map(items)
    actual = {}
    for path in root.rglob("*"):
        require(not path.is_symlink(), "linked snapshot member")
        if path.is_file():
            name = path.relative_to(root).as_posix()
            require(name in expected, "unexpected snapshot file: " + name)
            require(path.stat().st_size == expected[name]["bytes"] and sha(path) == expected[name]["sha256"], "source mismatch: " + name)
            actual[name] = True
    require(set(actual) == set(expected), "missing source files")


def extract_source(archive, destination, items):
    expected = source_map(items)
    destination.mkdir(parents=True, exist_ok=False)
    seen = set()
    with tarfile.open(plain(archive), "r:gz") as stream:
        for member in stream:
            name = member.name.removeprefix("./")
            relative(name)
            require(member.isfile() and name in expected and name not in seen
                    and member.size == expected[name]["bytes"], "invalid archive member")
            seen.add(name)
            target = destination / name
            target.parent.mkdir(parents=True, exist_ok=True)
            with stream.extractfile(member) as source, target.open("xb") as output:
                shutil.copyfileobj(source, output)
            target.chmod(0o755 if member.mode & 0o111 else 0o644)
    require(seen == set(expected), "archive path set differs from manifest")
    verify_tree(destination, items)


def context(payload):
    project, run_id = payload["project"], payload["run_id"]
    require(re.fullmatch(r"[a-z0-9-]+-[a-f0-9]{12}", project) and re.fullmatch(r"[a-f0-9]{32}", run_id), "invalid run identity")
    base = Path("/root/projects") / project / ".ms-offload"
    return plain(base), run_id


def stage(payload):
    base, _ = context(payload)
    source_id = payload["source_id"]
    require(re.fullmatch(r"[a-f0-9]{32}", source_id), "invalid source identity")
    snapshot = base / "snapshots" / source_id
    snapshot.mkdir(parents=True, exist_ok=False)
    archive = Path(payload["archive"])
    require(archive == base / "uploads" / payload["run_id"] / "source.tar.gz", "invalid upload location")
    plain(archive)
    require(sha(archive) == payload["archive_sha256"], "archive transfer checksum mismatch")
    shutil.copyfile(archive, snapshot / "source.tar.gz")
    extract_source(archive, snapshot / "source", payload["files"])
    write_json(snapshot / "source.json", {"files": payload["files"], "source_digest": payload["source_digest"]})
    archive.unlink()
    print(json.dumps({"source_id": source_id, "source_digest": payload["source_digest"], "files": len(payload["files"])}))


def scp_args(target, download=False):
    args = ["scp", "-q", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=5", "-P", str(target["port"])]
    return args, target["user"] + "@" + target["host"]


def ssh_args(target, command):
    return SSH + ["-p", str(target["port"]), target["user"] + "@" + target["host"], command]


def select_target(payload, command):
    if payload.get("head") or re.search(r"\b(?:msc|mscompute|docker|ms-sync)\b", command):
        return None
    registry = json.loads(Path("/root/mscompute/gradio-terminal/studios.json").read_text())
    rows = registry if isinstance(registry, list) else registry.get("studios", [])
    allowed = {row["name"]: row for row in rows if isinstance(row, dict) and row.get("enabled") is not False
               and row.get("authorized") is not False and isinstance(row.get("name"), str)}
    cache = Path("/tmp/.ms_ready_cache")
    choices = []
    for line in cache.read_text().splitlines() if cache.is_file() else []:
        name, separator, host = line.partition("|")
        row = allowed.get(name)
        if not separator or row is None or host == "local" or row.get("ts_host") != host:
            continue
        # These defaults are the existing dispatcher's SSH contract, not credentials.
        host = host if "." in host else host + ".tail42abc9.ts.net"
        user, port = row.get("user", "ms-terminal"), row.get("port", 2222)
        if (re.fullmatch(r"[a-zA-Z0-9_.-]+", host) and not host.startswith("-")
                and re.fullmatch(r"[a-zA-Z0-9_.-]+", user) and not user.startswith("-")
                and type(port) is int and 1 <= port <= 65535):
            choices.append({"name": name, "host": host, "user": user, "port": port})
    require(choices, "no registered ready worker; use -Head explicitly or repair node discovery")
    return choices[int(payload["run_id"], 16) % len(choices)]


def command_env(run_root, command):
    env = dict(os.environ)
    env["PATH"] = "/tmp/fabric-audit-tools/go/bin:/usr/local/go/bin:/root/.cargo/bin:/root/.local/bin:" + env.get("PATH", "")
    env["MSCOMPUTE_NO_TUI"] = "1"
    env["MSCOMPUTE_TRANSPORT"] = "ssh"
    native = Path("/root/mscompute/rust-scheduler/mscompute-rs")
    if re.search(r"\bmsc\s+rs\b", command):
        require(os.access(native, os.X_OK) and native.is_file(), "native Rust scheduler is not installed")
    if os.access(native, os.X_OK) and native.is_file():
        bin_dir = run_root / "bin"
        bin_dir.mkdir(exist_ok=True)
        shim = bin_dir / "msc"
        shim.write_text('#!/bin/sh\n[ "$1" = rs ] || exit 64\nshift\nexec ' + shlex.quote(str(native)) + ' "$@"\n')
        shim.chmod(0o755)
        env["PATH"] = str(bin_dir) + ":" + env["PATH"]
    return env


def execute_local(payload, work, run_root):
    command = base64.b64decode(payload["command_b64"], validate=True).decode("utf-8")
    started = time.time()
    receipt = {"schema": 2, "run_id": payload["run_id"], "source_digest": payload["source_digest"],
               "work": str(work), "started_at": started, "status": "started", "exit_code": None}
    write_json(run_root / "receipt.json", receipt)
    try:
        env = command_env(run_root, command)
        code = subprocess.run(["bash", "-c", command], cwd=work, env=env, stdin=subprocess.DEVNULL).returncode
        receipt.update(status="completed", exit_code=code)
    except Exception as error:
        receipt.update(status="infrastructure_failed", exit_code=125, error=type(error).__name__ + ": " + str(error))
        print("[ms-offload-error] " + receipt["error"], file=sys.stderr, flush=True)
    receipt["ended_at"] = time.time()
    write_json(run_root / "receipt.json", receipt)
    return receipt["exit_code"]


def run(payload):
    base, run_id = context(payload)
    source_id = payload["source_id"]
    require(re.fullmatch(r"[a-f0-9]{32}", source_id), "invalid source identity")
    snapshot = plain(base / "snapshots" / source_id)
    source = json.loads((snapshot / "source.json").read_text())
    require(source["source_digest"] == payload["source_digest"], "source identity changed")
    verify_tree(snapshot / "source", source["files"])
    run_root = base / "runs" / run_id
    run_root.mkdir(parents=True, exist_ok=False)
    command = base64.b64decode(payload["command_b64"], validate=True).decode("utf-8")
    target = select_target(payload, command)
    transport = {"schema": 2, "run_id": run_id, "project": payload["project"], "source_id": source_id,
                 "source_digest": source["source_digest"], "status": "started", "execution": target, "exit_code": None}
    write_json(run_root / "transport.json", transport)
    code = 125
    try:
        if target is None:
            work = run_root / "work"
            shutil.copytree(snapshot / "source", work)
            transport["work"] = str(work)
            print("[ms-offload] node=vps-head run=" + run_id, flush=True)
            code = execute_local(payload, work, run_root)
        else:
            worker_root = "/tmp/ms-offload-v2/" + payload["project"] + "/" + run_id
            transport.update(work=worker_root + "/work", worker_root=worker_root)
            subprocess.run(ssh_args(target, "mkdir -p " + worker_root), check=True, stdin=subprocess.DEVNULL, timeout=20)
            args, address = scp_args(target)
            subprocess.run(args + [str(Path(__file__)), str(snapshot / "source.tar.gz"), address + ":" + worker_root + "/"], check=True, stdin=subprocess.DEVNULL, timeout=120)
            worker_payload = dict(payload, files=source["files"], worker_root=worker_root)
            print("[ms-offload] node=" + target["name"] + " run=" + run_id, flush=True)
            invocation = "python3 -I -B " + worker_root + "/" + Path(__file__).name + " worker"
            code = subprocess.run(ssh_args(target, invocation), input=json.dumps(worker_payload), text=True).returncode
            subprocess.run(args + [address + ":" + worker_root + "/receipt.json", str(run_root / "worker-receipt.json")], check=True, stdin=subprocess.DEVNULL, timeout=30)
            receipt = json.loads((run_root / "worker-receipt.json").read_text())
            require(receipt["run_id"] == run_id and receipt["source_digest"] == source["source_digest"]
                    and receipt["exit_code"] == code, "worker execution receipt mismatch")
        transport.update(status="completed", exit_code=code)
    except Exception as error:
        transport.update(status="infrastructure_failed", exit_code=125, error=type(error).__name__ + ": " + str(error))
        code = 125
    finally:
        write_json(run_root / "transport.json", transport)
        print("[ms-offload-receipt] " + json.dumps(transport), flush=True)
    return code


def worker(payload):
    root = Path(payload["worker_root"])
    require(re.fullmatch(r"/tmp/ms-offload-v2/[a-z0-9-]+-[a-f0-9]{12}/[a-f0-9]{32}", str(root)), "invalid worker location")
    plain(root)
    extract_source(root / "source.tar.gz", root / "work", payload["files"])
    return execute_local(payload, root / "work", root)


def pack_local(work, paths, archive):
    work = plain(Path(work))
    files = {}
    for name in paths:
        path = plain(work / relative(name))
        require(path.exists(), "requested artifact is absent: " + name)
        for item in sorted(path.rglob("*")) if path.is_dir() else [path]:
            plain(item)
            if item.is_file():
                require(stat.S_ISREG(item.stat().st_mode), "nonregular artifact")
                files[item.relative_to(work).as_posix()] = item
    require(len(files) <= MAX_FILES and sum(p.stat().st_size for p in files.values()) <= MAX_BYTES, "artifacts exceed budget")
    with zipfile.ZipFile(archive, "x", compression=zipfile.ZIP_DEFLATED) as output:
        for name, path in sorted(files.items()):
            output.write(path, name)
    return {"archive": str(archive), "sha256": sha(archive), "bytes": archive.stat().st_size, "files": len(files)}


def pack(payload):
    base, run_id = context(payload)
    record = json.loads((plain(base / "runs" / run_id) / "transport.json").read_text())
    require(record["run_id"] == run_id, "wrong execution receipt")
    archive = Path("/tmp/ms-offload-pull-" + secrets.token_hex(16) + ".zip")
    target = record["execution"]
    if target is None:
        require(record["work"] == str(base / "runs" / run_id / "work"), "invalid recorded work directory")
        value = pack_local(record["work"], payload["paths"], archive)
    else:
        expected = "/tmp/ms-offload-v2/" + payload["project"] + "/" + run_id
        require(record["worker_root"] == expected and record["work"] == expected + "/work", "invalid worker execution location")
        require(re.fullmatch(r"[a-zA-Z0-9_.-]+", target["host"]) and not target["host"].startswith("-")
                and re.fullmatch(r"[a-zA-Z0-9_.-]+", target["user"]) and not target["user"].startswith("-")
                and type(target["port"]) is int and 1 <= target["port"] <= 65535, "invalid recorded worker")
        request = {"work": record["work"], "paths": payload["paths"], "archive": str(archive)}
        invocation = "python3 -I -B " + record["worker_root"] + "/" + Path(__file__).name + " pack-local"
        result = subprocess.run(ssh_args(target, invocation), input=json.dumps(request), text=True, capture_output=True, check=True, timeout=120)
        remote = json.loads(result.stdout)
        args, address = scp_args(target)
        subprocess.run(args + [address + ":" + str(archive), str(archive)], check=True, stdin=subprocess.DEVNULL, timeout=120)
        require(sha(archive) == remote["sha256"], "worker artifact transfer mismatch")
        value = dict(remote, archive=str(archive))
    print(json.dumps(value))


def main():
    mode = sys.argv[1]
    payload = json.load(sys.stdin)
    if mode == "stage":
        stage(payload)
    elif mode == "run":
        return run(payload)
    elif mode == "worker":
        return worker(payload)
    elif mode == "pack":
        pack(payload)
    elif mode == "pack-local":
        require(re.fullmatch(r"/tmp/ms-offload-pull-[a-f0-9]{32}\.zip", payload["archive"]), "invalid artifact location")
        require(re.fullmatch(r"/tmp/ms-offload-v2/[a-z0-9-]+-[a-f0-9]{12}/[a-f0-9]{32}/work", payload["work"]), "invalid worker artifact root")
        print(json.dumps(pack_local(payload["work"], payload["paths"], Path(payload["archive"]))))
    else:
        raise ValueError("unknown operation")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as error:
        print("[ms-offload-error] " + type(error).__name__ + ": " + str(error), file=sys.stderr)
        sys.exit(125)
