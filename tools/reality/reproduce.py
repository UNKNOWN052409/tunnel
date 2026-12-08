#!/usr/bin/env python3
"""Verify saved evidence and print finite cluster rerun argv; never execute it.

Index schema_version=1: manifest and source_manifest are {path, sha256} refs;
receipts is a list of {path, sha256, scope} refs. Refs may also pin bytes.
manifest is the finalized elastic task manifest, including its real tar digest.
source_manifest uses {schema:1, manifest:[{path,bytes,sha256,mode?}],
manifest_sha256}. Optional mode is "0644" or "0755", normalized from executable bits.
Byte-only rows do not pin live modes; frozen modes remain pinned by the tar digest.
Index reference paths are repository-relative POSIX paths.
Exit 0 means evidence integrity verified, not that receipt checks passed.
"""

import argparse
import hashlib
import io
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import stat
import sys
import tarfile

from elastic import validate_manifest

MAX_JSON = 16 * 1024 * 1024
MAX_SOURCE = 64 * 1024 * 1024
MAX_FILES = 10000


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def pin(value):
    require(isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value), "invalid SHA-256")
    return value


def pairs(items):
    result = {}
    for key, value in items:
        require(key not in result, "duplicate JSON key: " + key)
        result[key] = value
    return result


def decode(data):
    def invalid_constant(value):
        raise ValueError("non-finite JSON number: " + value)
    def finite_float(value):
        number = float(value)
        require(math.isfinite(number), "non-finite JSON number")
        return number
    return json.loads(data.decode("utf-8-sig"), object_pairs_hook=pairs,
                      parse_constant=invalid_constant, parse_float=finite_float)


def relative(value):
    require(isinstance(value, str) and 0 < len(value) <= 1024, "invalid relative path")
    require(not any(ord(c) < 32 or ord(c) == 127 for c in value), "control character in path")
    require(not value.startswith("/") and "\\" not in value and ":" not in value, "unsafe relative path")
    require(all(p not in ("", ".", "..") for p in value.split("/")), "path traversal or noncanonical path")
    return value


def safe_path(root, name, directory=False):
    if name == "." and directory:
        return root
    name = relative(name)
    path = root
    for part in PurePosixPath(name).parts:
        path = path / part
        info = path.lstat()
        require(not stat.S_ISLNK(info.st_mode) and not getattr(info, "st_file_attributes", 0) & 0x400,
                "symlink or reparse point: " + name)
    require(root in path.resolve(strict=True).parents, "path escapes root: " + name)
    require(path.is_dir() if directory else path.is_file(), "wrong file kind: " + name)
    return path


def read_file(root, name, limit):
    file = safe_path(root, name)
    identity = lambda s: (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns, s.st_mode)
    opening = file.lstat()
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    with os.fdopen(os.open(file, flags), "rb") as stream:
        before = os.fstat(stream.fileno())
        require(stat.S_ISREG(before.st_mode) and before.st_size <= limit, "file exceeds budget: " + name)
        require(identity(opening) == identity(before), "file changed while opening: " + name)
        data = stream.read(limit + 1)
        after = os.fstat(stream.fileno())
    current = safe_path(root, name).lstat()
    require(len(data) == before.st_size and len(data) <= limit
            and identity(before) == identity(after) == identity(current),
            "file changed while reading: " + name)
    return data, before.st_mode


def checked_ref(root, ref):
    require(isinstance(ref, dict), "file reference must be an object")
    expected = pin(ref.get("sha256"))
    name = relative(ref.get("path"))
    data, _ = read_file(root, name, MAX_JSON)
    require(sha(data) == expected, "SHA-256 drift: " + name)
    if "bytes" in ref:
        require(type(ref["bytes"]) is int and ref["bytes"] == len(data), "byte count drift: " + name)
    return decode(data)


def source_directory(root, manifest_name, value):
    require(isinstance(value, str) and value and "\\" not in value and ":" not in value
            and not value.startswith("/") and not any(ord(c) < 32 or ord(c) == 127 for c in value),
            "unsafe source.root")
    if value != ".":
        parts = value.split("/")
        while parts and parts[0] == "..":
            parts = parts[1:]
        require(all(part not in ("", ".", "..") for part in parts), "noncanonical source.root")
    # Existing elastic manifests use ../.reality-input relative to reality/.
    candidate = Path(os.path.abspath(root / PurePosixPath(manifest_name).parent / value))
    try:
        name = candidate.relative_to(root).as_posix()
    except ValueError:
        raise ValueError("source.root escapes repository") from None
    return safe_path(root, name, directory=True)


def executable_mode(mode):
    return "0755" if mode & 0o111 else "0644"


def tar_digest(files):
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w", format=tarfile.USTAR_FORMAT) as archive:
        for name in sorted(files):
            data, mode = files[name]
            entry = tarfile.TarInfo(name)
            entry.size, entry.mode = len(data), int(executable_mode(mode), 8)
            archive.addfile(entry, io.BytesIO(data))
    require(out.tell() <= MAX_SOURCE, "source tar exceeds budget")
    return sha(out.getvalue())


def observations(receipt):
    """Keep semantic fields, process exit codes and scheduler states distinct."""
    result, visited = [], 0
    def walk(value, pointer="", depth=0):
        nonlocal visited
        visited += 1
        require(visited <= 100000 and depth <= 64, "receipt structure exceeds budget")
        if isinstance(value, dict):
            for key, child in value.items():
                where = pointer + "/" + key.replace("~", "~0").replace("/", "~1")
                if key in ("status", "passed", "complete", "blocked", "incomplete", "outcome", "verdict", "success", "ok") and isinstance(child, (str, bool)):
                    result.append(dict(pointer=where, kind="semantic", value=child))
                elif key in ("code", "exit_code", "returncode") and type(child) is int:
                    result.append(dict(pointer=where, kind="process_exit", value=child))
                elif key == "state" and isinstance(child, str):
                    result.append(dict(pointer=where, kind="reported_state", value=child))
                elif key == "states" and isinstance(child, dict):
                    if all(isinstance(v, str) for v in child.values()):
                        kind = "scheduler_states"
                    else:
                        require(all(type(v) is int and v >= 0 for v in child.values()), "invalid scheduler states")
                        kind = "scheduler_state_counts"
                    result.append(dict(pointer=where, kind=kind, value=child))
                walk(child, where, depth + 1)
        elif isinstance(value, list):
            for index, child in enumerate(value):
                walk(child, pointer + "/" + str(index), depth + 1)
        require(len(result) <= 4096, "too many receipt status observations")
    walk(receipt)
    return result


def verify(root, index_name="reality/result-index.json", index_sha256=None, max_seconds=3600):
    root = Path(root).resolve(strict=True)
    require(root.is_dir(), "repository root must be a directory")
    index_name = relative(index_name)
    require(type(max_seconds) is int and 1 <= max_seconds <= 86400, "max-seconds must be 1..86400")
    raw, _ = read_file(root, index_name, MAX_JSON)
    if index_sha256 is not None:
        require(sha(raw) == pin(index_sha256), "result index SHA-256 drift")
    index = decode(raw)
    require(isinstance(index, dict) and type(index.get("schema_version")) is int
            and index["schema_version"] == 1, "unsupported result index schema")
    manifest = checked_ref(root, index["manifest"])
    source = checked_ref(root, index["source_manifest"])
    require(isinstance(manifest, dict) and isinstance(source, dict), "invalid manifest objects")
    require(type(source.get("schema")) is int and source["schema"] == 1, "unsupported source manifest schema")
    rows = source.get("manifest")
    require(isinstance(rows, list) and 0 < len(rows) <= MAX_FILES, "invalid source manifest entries")
    compact = json.dumps(rows, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    require(sha(compact) == pin(source.get("manifest_sha256")), "source manifest digest drift")
    expected, seen = {}, set()
    for row in rows:
        require(isinstance(row, dict), "invalid source entry")
        name = relative(row.get("path"))
        require(name.casefold() not in seen, "duplicate source path")
        seen.add(name.casefold())
        require(type(row.get("bytes")) is int and 0 <= row["bytes"] <= MAX_SOURCE, "invalid source byte count")
        mode = row.get("mode")
        if "mode" in row:
            require(isinstance(mode, str) and mode in ("0644", "0755"), "invalid normalized source mode: " + name)
        expected[name] = (row["bytes"], pin(row.get("sha256")), mode)
    require(sum(size for size, _, _ in expected.values()) <= MAX_SOURCE, "source bytes exceed budget")
    spec = manifest["source"]
    require(isinstance(spec, dict), "invalid elastic source")
    files = spec.get("files")
    require(isinstance(files, list) and all(isinstance(n, str) for n in files)
            and len(files) == len(expected) and set(files) == set(expected), "elastic/source manifest file sets differ")
    source_digest = pin(spec.get("digest"))
    require(source_digest != "0" * 64, "elastic source digest has not been finalized")
    frozen = source_directory(root, index["manifest"]["path"], spec.get("root", "."))
    frozen_files = {}
    for name, (size, digest, expected_mode) in expected.items():
        current, current_mode = read_file(root, name, MAX_SOURCE)
        require(len(current) == size and sha(current) == digest, "current source drift: " + name)
        if expected_mode is not None:
            require(executable_mode(current_mode) == expected_mode, "current source mode drift: " + name)
        data, mode = read_file(frozen, name, MAX_SOURCE)
        require(len(data) == size and sha(data) == digest, "frozen source drift: " + name)
        if expected_mode is not None:
            require(executable_mode(mode) == expected_mode, "frozen source mode drift: " + name)
        frozen_files[name] = (data, mode)
    require(tar_digest(frozen_files) == source_digest, "elastic tar digest drift (including executable modes)")
    tasks = manifest.get("tasks")
    require(isinstance(tasks, list) and 0 < len(tasks) <= 1024, "invalid task list")
    task_ids = set()
    for task in tasks:
        require(isinstance(task, dict) and isinstance(task.get("id"), str)
                and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}", task["id"])
                and task["id"] not in task_ids, "invalid or duplicate task ID")
        task_ids.add(task["id"])
        argv = task.get("argv")
        require(isinstance(argv, list) and argv and all(isinstance(a, str) and "\0" not in a for a in argv)
                and argv[0], "invalid task argv")
        timeout = task.get("timeout", 600)
        require(type(timeout) in (int, float) and 0 < timeout <= 86400 and math.isfinite(timeout), "invalid task timeout")
        attempts = task.get("max_attempts", 1)
        require(type(attempts) is int and 1 <= attempts <= 20
                and (attempts == 1 or task.get("retry_safe") is True), "invalid task retry bound")
        require(task.get("source_digest", source_digest) == source_digest, "task source digest differs")
    # A printed rerun must satisfy the same admission contract as an actual run.
    try:
        validate_manifest(manifest)
    except (ValueError, KeyError, TypeError, OverflowError) as error:
        raise ValueError("elastic manifest rejected: " + str(error)) from error
    refs = index.get("receipts")
    require(isinstance(refs, list) and 0 < len(refs) <= 256, "invalid receipt list")
    receipts, receipt_paths, status_count = [], set(), 0
    for ref in refs:
        require(isinstance(ref, dict) and isinstance(ref.get("scope"), str)
                and 0 < len(ref["scope"]) <= 256, "receipt scope required")
        name = relative(ref.get("path"))
        require(name.casefold() not in receipt_paths, "duplicate receipt path")
        receipt_paths.add(name.casefold())
        receipt = checked_ref(root, ref)
        require(isinstance(receipt, dict), "receipt must be a JSON object")
        observed = receipt.get("source_digest")
        if observed is not None:
            pin(observed)
        binding = "not_reported" if observed is None else "matches" if observed == source_digest else "different_source"
        statuses = observations(receipt)
        status_count += len(statuses)
        require(status_count <= 32768, "combined receipt status budget exceeded")
        receipts.append(dict(path=name, scope=ref["scope"], source_binding=binding,
                             reported_source_digest=observed, observations=statuses))
    manifest_name = relative(index["manifest"]["path"])
    remote = ["python3", "tools/reality/elastic.py", "run", manifest_name,
              "--state", "artifacts/reality/reproduce-" + sha(raw)[:16], "--max-seconds", str(max_seconds)]
    mode_rows = sum(mode is not None for _, _, mode in expected.values())
    return dict(integrity="verified", index_sha256=sha(raw), index_anchored=index_sha256 is not None,
                source_manifest_sha256=source["manifest_sha256"], source_digest=source_digest,
                verified_source_files=len(expected), tasks=len(tasks), receipts=receipts,
                mode_pinning=dict(explicit_rows=mode_rows, byte_only_rows=len(expected) - mode_rows,
                                  frozen_tar_modes_verified=True),
                rerun_argv=[["ms-offload", shlex.join(remote)]],
                limits=["Integrity is separate from semantic success; absent status is unknown.",
                        "Without an independently saved index hash, checks establish internal consistency only.",
                        "Rows without mode pin live bytes only; frozen executable modes remain checked by the tar digest.",
                        "Scope labels come from the index; receipt pointers carry the actual status.",
                        "Only listed source files and receipts are covered; no mission-wide pass is inferred.",
                        "A rerun uses the saved frozen source and a deterministic separate controller state."])


def self_test():
    import tempfile
    import unittest
    from unittest import mock

    class Properties(unittest.TestCase):
        def setUp(self):
            self.temp = tempfile.TemporaryDirectory()
            self.addCleanup(self.temp.cleanup)
            self.root = Path(self.temp.name)
            (self.root / "frozen").mkdir()
            self.data = b"observed input\n"
            (self.root / "input.txt").write_bytes(self.data)
            (self.root / "frozen/input.txt").write_bytes(self.data)
            mode = (self.root / "frozen/input.txt").stat().st_mode
            self.digest = tar_digest({"input.txt": (self.data, mode)})
            rows = [dict(path="input.txt", bytes=len(self.data), sha256=sha(self.data))]
            self.write("source.json", dict(schema=1, manifest=rows,
                                          manifest_sha256=sha(json.dumps(rows, separators=(",", ":")).encode())))
            self.write("manifest.json", dict(source=dict(root="frozen", files=["input.txt"], digest=self.digest),
                                            tasks=[dict(id="unit", argv=["python3", "check.py"], timeout=5,
                                                        resources=dict(cpu=1, memory_mb=64))]))
            self.write("receipt.json", dict(source_digest=self.digest, states=dict(unit="done"), code=0,
                                           checks=dict(passed=False, status="blocked", complete=False)))
            self.index = dict(schema_version=1, manifest=self.ref("manifest.json"), source_manifest=self.ref("source.json"),
                              receipts=[dict(self.ref("receipt.json"), scope="unit")])
            self.write("index.json", self.index)

        def write(self, name, value):
            (self.root / name).write_text(json.dumps(value) + "\n", encoding="utf-8")

        def ref(self, name):
            return dict(path=name, sha256=sha((self.root / name).read_bytes()))

        def verify(self):
            return verify(self.root, "index.json", sha((self.root / "index.json").read_bytes()), 30)

        def write_source(self, source):
            source["manifest_sha256"] = sha(json.dumps(source["manifest"], ensure_ascii=False,
                                                       separators=(",", ":")).encode("utf-8"))
            self.write("source.json", source)
            self.index["source_manifest"] = self.ref("source.json")
            self.write("index.json", self.index)

        def pin_mode(self):
            source = decode((self.root / "source.json").read_bytes())
            source["manifest"][0]["mode"] = executable_mode((self.root / "input.txt").stat().st_mode)
            self.write_source(source)

        def change_mode(self, path):
            before = executable_mode(path.stat().st_mode)
            path.chmod(0o644 if before == "0755" else 0o755)
            if executable_mode(path.stat().st_mode) == before:
                self.skipTest("filesystem cannot change executable bits")

        def test_explicit_mode_rows_verified(self):
            self.pin_mode()
            self.assertEqual(self.verify()["mode_pinning"], dict(explicit_rows=1, byte_only_rows=0,
                                                               frozen_tar_modes_verified=True))

        def test_live_mode_change_rejected(self):
            self.pin_mode()
            self.change_mode(self.root / "input.txt")
            with self.assertRaisesRegex(ValueError, "current source mode drift"):
                self.verify()

        def test_frozen_mode_change_rejected(self):
            self.pin_mode()
            self.change_mode(self.root / "frozen/input.txt")
            with self.assertRaisesRegex(ValueError, "frozen source mode drift"):
                self.verify()

        def test_legacy_rows_keep_live_modes_unpinned(self):
            self.change_mode(self.root / "input.txt")
            result = self.verify()
            self.assertEqual(result["mode_pinning"], dict(explicit_rows=0, byte_only_rows=1,
                                                        frozen_tar_modes_verified=True))
            self.assertIn("Rows without mode pin live bytes only; frozen executable modes remain checked by the tar digest.",
                          result["limits"])

        def test_legacy_frozen_modes_still_tar_pinned(self):
            self.change_mode(self.root / "frozen/input.txt")
            with self.assertRaisesRegex(ValueError, "tar digest drift"):
                self.verify()

        def test_invalid_explicit_modes_rejected(self):
            source = decode((self.root / "source.json").read_bytes())
            for mode in (None, True, 493, "0777", "755"):
                with self.subTest(mode=mode):
                    source["manifest"][0]["mode"] = mode
                    self.write_source(source)
                    with self.assertRaisesRegex(ValueError, "invalid normalized source mode"):
                        self.verify()

        def test_file_mutation_during_read_rejected(self):
            actual_fstat, calls = os.fstat, 0
            def observe(fd):
                nonlocal calls
                calls += 1
                if calls == 2:
                    (self.root / "input.txt").write_bytes(self.data + b"changed")
                return actual_fstat(fd)
            with mock.patch.object(os, "fstat", side_effect=observe):
                with self.assertRaisesRegex(ValueError, "file changed while reading"):
                    read_file(self.root, "input.txt", MAX_SOURCE)

        def test_invalid_task_timeouts_rejected(self):
            manifest = decode((self.root / "manifest.json").read_bytes())
            for timeout in (None, True, "5", 0, -1, 86401, 10**400, -(10**400)):
                with self.subTest(timeout=timeout):
                    manifest["tasks"][0]["timeout"] = timeout
                    self.write("manifest.json", manifest)
                    self.index["manifest"] = self.ref("manifest.json")
                    self.write("index.json", self.index)
                    with self.assertRaisesRegex(ValueError, "invalid task timeout"):
                        self.verify()

        def test_failed_semantics_are_not_a_process_pass(self):
            result = self.verify()
            items = result["receipts"][0]["observations"]
            self.assertIn(dict(pointer="/checks/passed", kind="semantic", value=False), items)
            self.assertIn(dict(pointer="/code", kind="process_exit", value=0), items)
            self.assertIn(dict(pointer="/states", kind="scheduler_states", value=dict(unit="done")), items)
            self.assertNotIn("passed", result)
            self.assertEqual(result["rerun_argv"][0][0], "ms-offload")
            self.assertIn("--max-seconds 30", result["rerun_argv"][0][1])

        def test_missing_or_invalid_resources_reject_rerun(self):
            original = decode((self.root / "manifest.json").read_bytes())
            for resources in (None, {}, dict(cpu=1), dict(cpu=True, memory_mb=64),
                              dict(cpu=1, memory_mb=0), dict(cpu=10**400, memory_mb=64)):
                with self.subTest(resources=resources):
                    manifest = decode(json.dumps(original).encode())
                    if resources is None:
                        del manifest["tasks"][0]["resources"]
                    else:
                        manifest["tasks"][0]["resources"] = resources
                    self.write("manifest.json", manifest)
                    self.index["manifest"] = self.ref("manifest.json")
                    self.write("index.json", self.index)
                    with self.assertRaisesRegex(ValueError, "elastic manifest rejected"):
                        self.verify()

        def test_scheduler_admission_contract_rejects_unexecutable_rerun(self):
            original = decode((self.root / "manifest.json").read_bytes())
            for change in (dict(deps=["missing"]), dict(deps=["unit"]), dict(cwd="../escape"),
                           dict(outputs=[".elastic/private"]), dict(env={"BAD-NAME": "x"})):
                with self.subTest(change=change):
                    manifest = decode(json.dumps(original).encode())
                    manifest["tasks"][0].update(change)
                    self.write("manifest.json", manifest)
                    self.index["manifest"] = self.ref("manifest.json")
                    self.write("index.json", self.index)
                    with self.assertRaisesRegex(ValueError, "elastic manifest rejected"):
                        self.verify()

        def test_task_source_digest_mismatch_rejected(self):
            manifest = decode((self.root / "manifest.json").read_bytes())
            manifest["tasks"][0]["source_digest"] = "f" * 64
            self.write("manifest.json", manifest)
            self.index["manifest"] = self.ref("manifest.json")
            self.write("index.json", self.index)
            with self.assertRaisesRegex(ValueError, "task source digest differs"):
                self.verify()

        def test_current_frozen_receipt_and_index_drift(self):
            for name in ("input.txt", "frozen/input.txt", "receipt.json"):
                with self.subTest(path=name):
                    saved = (self.root / name).read_bytes()
                    (self.root / name).write_bytes(saved + b"drift")
                    with self.assertRaises(ValueError):
                        self.verify()
                    (self.root / name).write_bytes(saved)
            with self.assertRaisesRegex(ValueError, "index SHA"):
                verify(self.root, "index.json", "0" * 64)

        def test_paths_and_duplicate_json_rejected(self):
            for name in ("../outside", "/absolute", "C:/drive", "a\\b", "a/../b", "a//b", "./input.txt"):
                with self.subTest(path=name), self.assertRaises(ValueError):
                    safe_path(self.root, name)
            with self.assertRaises(ValueError):
                source_directory(self.root, "manifest.json", "../escape")
            with self.assertRaises(ValueError):
                source_directory(self.root, "manifest.json", "frozen/../frozen")
            with self.assertRaises(ValueError):
                decode(b'{"status":"passed","status":"failed"}')

        def test_source_set_and_tar_mismatch_rejected(self):
            manifest = decode((self.root / "manifest.json").read_bytes())
            for change in (dict(files=[]), dict(digest="f" * 64)):
                with self.subTest(change=change):
                    altered = dict(manifest, source=dict(manifest["source"], **change))
                    self.write("manifest.json", altered)
                    self.index["manifest"] = self.ref("manifest.json")
                    self.write("index.json", self.index)
                    with self.assertRaises(ValueError):
                        self.verify()

        def test_different_source_is_reported_as_different(self):
            self.write("receipt.json", dict(source_digest="f" * 64, status="passed"))
            self.index["receipts"] = [dict(self.ref("receipt.json"), scope="prior crosshost")]
            self.write("index.json", self.index)
            self.assertEqual(self.verify()["receipts"][0]["source_binding"], "different_source")

        def test_scheduler_counts_do_not_become_semantic_pass(self):
            self.write("receipt.json", dict(states=dict(done=12, failed=6)))
            self.index["receipts"] = [dict(self.ref("receipt.json"), scope="cluster wave08")]
            self.write("index.json", self.index)
            result = self.verify()
            receipt = result["receipts"][0]
            self.assertEqual(receipt["source_binding"], "not_reported")
            self.assertEqual(receipt["observations"], [dict(pointer="/states", kind="scheduler_state_counts",
                                                          value=dict(done=12, failed=6))])
            self.assertNotIn("passed", result)
            with self.assertRaises(ValueError):
                observations(dict(states=dict(done=True)))

        def test_symlink_rejected(self):
            try:
                (self.root / "link").symlink_to(self.root / "input.txt")
            except (OSError, NotImplementedError):
                self.skipTest("symlink creation unavailable")
            with self.assertRaises(ValueError):
                read_file(self.root, "link", MAX_SOURCE)

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(Properties)
    return 0 if unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful() else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--index", default="reality/result-index.json")
    parser.add_argument("--index-sha256", help="independently saved raw-byte hash anchoring the index")
    parser.add_argument("--max-seconds", type=int, default=3600, help="printed rerun controller bound (1..86400)")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args(argv)
    if args.self_test:
        return self_test()
    try:
        result = verify(args.root, args.index, args.index_sha256, args.max_seconds)
    except (OSError, ValueError, KeyError, TypeError, RecursionError, tarfile.TarError) as error:
        print(json.dumps(dict(integrity="rejected", error=str(error), rerun_argv=[])), file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, ensure_ascii=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
