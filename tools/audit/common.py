"""Cluster-side tooling; no third-party Python dependencies."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import time
import tempfile
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "artifacts/agent-audit"


def extract_go_archive(stream, directory):
    """Extract a bounded Go tree using only regular files and directories."""
    directory = Path(directory).resolve(strict=True)
    members = stream.getmembers()
    if len(members) > 100000 or sum(m.size for m in members) > 1024 * 1024 * 1024:
        raise ValueError("Go archive exceeds member or byte budget")
    seen = set()
    for member in members:
        name = member.name.rstrip("/")
        parts = name.split("/")
        if (not name or parts[0] != "go" or any(p in ("", ".", "..") for p in parts)
                or "\\" in name or ":" in name or "\x00" in name
                or name in seen or member.size < 0
                or not (member.isdir() or member.isfile())):
            raise ValueError("invalid Go archive member")
        seen.add(name)
        target = directory.joinpath(*parts)
        if target.is_symlink() or directory not in target.resolve().parents:
            raise ValueError("Go archive escapes destination")
    for member in members:
        target = directory.joinpath(*member.name.rstrip("/").split("/"))
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.is_symlink() or directory not in target.resolve().parents:
            raise ValueError("Go archive escapes destination")
        if member.isdir():
            target.mkdir(exist_ok=True)
        else:
            with target.open("xb") as output, stream.extractfile(member) as source:
                shutil.copyfileobj(source, output)
            target.chmod(0o755 if member.mode & 0o111 else 0o644)


def go_env():
    version = "go" + (ROOT / "go.mod").read_text().split("\ngo ")[1].split()[0]
    candidates = [shutil.which("go"), "/tmp/fabric-audit-tools/go/bin/go", "/usr/local/go/bin/go", "/opt/go/bin/go", str(Path.home() / "go/bin/go")]
    go = None
    for candidate in candidates:
        if candidate and Path(candidate).is_file():
            detected = subprocess.run([candidate, "version"], capture_output=True, text=True, timeout=20)
            if detected.returncode == 0 and version in detected.stdout.split():
                go = candidate
                break
    if not go:
        name = version + ".linux-amd64.tar.gz"
        manifest = json.load(urllib.request.urlopen("https://go.dev/dl/?mode=json&include=all", timeout=45))
        entry = next(f for r in manifest if r["version"] == version for f in r["files"] if f["filename"] == name)
        base = Path("/tmp/fabric-audit-tools")
        base.mkdir(exist_ok=True)
        archive = base / name
        failures = []
        for origin in ["https://go.dev/dl/", "https://dl.google.com/go/", "https://golang.google.cn/dl/"]:
            try:
                with urllib.request.urlopen(origin + name, timeout=45) as response, archive.open("wb") as target:
                    shutil.copyfileobj(response, target)
                break
            except Exception as exc:
                failures.append(str(exc))
        else:
            raise RuntimeError("Go download failed: " + "; ".join(failures))
        if hashlib.sha256(archive.read_bytes()).hexdigest() != entry["sha256"]:
            raise RuntimeError("Go archive checksum mismatch")
        with tempfile.TemporaryDirectory(prefix="go-extract-", dir=base) as temporary:
            with tarfile.open(archive) as stream:
                extract_go_archive(stream, temporary)
            if (base / "go").exists():
                raise RuntimeError("existing invalid toolchain preserved; refusing replacement")
            os.rename(Path(temporary) / "go", base / "go")
        go = str(base / "go/bin/go")
    env = dict(os.environ, PATH=str(Path(go).parent) + os.pathsep + os.environ.get("PATH", ""), GOMAXPROCS="2")
    return go, env


def run(args, cwd=ROOT, env=None, timeout=300):
    start = time.monotonic()
    try:
        p = subprocess.run(args, cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout)
        result = dict(code=p.returncode, seconds=time.monotonic() - start, stdout=p.stdout, stderr=p.stderr)
    except subprocess.TimeoutExpired:
        result = dict(code=124, seconds=time.monotonic() - start, stderr="timeout")
    return result


def save(name, value):
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / name).write_text(json.dumps(value, indent=2) + "\n")


def receipt(paths):
    return {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}
