#!/usr/bin/env python3
"""Pin an explicitly supplied completed snapshot; emit JSON without modifying files.

The caller owns the no-writers boundary. Stable per-file reads do not prove a
globally atomic logical commit. Read the supplied manifest's source.files plus the
six post-wave09 verification tools, all from the supplied snapshot.
"""
import argparse
import json
from pathlib import Path
import sys
import tarfile

from reproduce import (MAX_FILES, MAX_JSON, MAX_SOURCE, decode, executable_mode,
                       read_file, relative, require, safe_path, sha, tar_digest)

POST_WAVE09_TOOLS = (
    "tools/reality/cohort.py",
    "tools/reality/reproduce.py",
    "tools/reality/finalize.py",
    "tools/reality/test_cohort.py",
    "tools/reality/recover_cohort.py",
    "tools/reality/test_recover_cohort.py",
)


def directory(path):
    path = Path(path)
    if not path.is_absolute():
        path = Path.cwd() / path
    anchor = Path(path.anchor)
    return safe_path(anchor, path.relative_to(anchor).as_posix(), directory=True)


def finalize(snapshot_root, manifest_path):
    snapshot = directory(snapshot_root)
    path = Path(manifest_path)
    raw, _ = read_file(directory(path.parent), path.name, MAX_JSON)
    manifest = decode(raw)
    require(isinstance(manifest, dict) and isinstance(manifest.get("source"), dict), "invalid source manifest")
    names = manifest["source"].get("files")
    require(isinstance(names, list) and 0 < len(names) <= MAX_FILES, "invalid source file list")
    selected, seen = [], set()
    for name in names:
        name = relative(name)
        require(name.casefold() not in seen, "duplicate source path")
        seen.add(name.casefold())
        selected.append(name)
    for name in POST_WAVE09_TOOLS:
        if name not in selected:
            require(name.casefold() not in seen, "conflicting verification tool path")
            seen.add(name.casefold())
            selected.append(name)
    require(len(selected) <= MAX_FILES, "source file list including verification tools exceeds budget")
    rows, files, total = [], {}, 0
    for name in selected:
        data, mode = read_file(snapshot, name, MAX_SOURCE - total)
        total += len(data)
        rows.append(dict(path=name, bytes=len(data), sha256=sha(data), mode=executable_mode(mode)))
        files[name] = (data, mode)
    source = dict(schema=1, manifest=rows, manifest_sha256=sha(
        json.dumps(rows, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")))
    return dict(source_digest=tar_digest(files), files=rows, file_count=len(rows), source_manifest=source)


def self_test():
    import tempfile
    import unittest
    from unittest import mock

    class Properties(unittest.TestCase):
        def setUp(self):
            self.temp = tempfile.TemporaryDirectory()
            self.addCleanup(self.temp.cleanup)
            self.root = Path(self.temp.name)
            self.snapshot = self.root / "snapshot"
            self.snapshot.mkdir()
            self.data = b"completed snapshot\n"
            (self.snapshot / "input.txt").write_bytes(self.data)
            (self.root / "input.txt").write_bytes(b"different live bytes\n")
            for name in POST_WAVE09_TOOLS:
                path = self.snapshot / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(("snapshot fixture: " + name + "\n").encode())
            self.manifest = self.root / "manifest.json"
            self.write_names(["input.txt"])

        def write_names(self, names):
            self.manifest.write_text(json.dumps(dict(source=dict(files=names))) + "\n", encoding="utf-8")

        def test_snapshot_bytes_modes_and_read_only_manifest(self):
            original = self.manifest.read_bytes()
            result = finalize(self.snapshot, self.manifest)
            expected, files = [], {}
            for name in ["input.txt", *POST_WAVE09_TOOLS]:
                path = self.snapshot / name
                data, mode = path.read_bytes(), path.stat().st_mode
                expected.append(dict(path=name, bytes=len(data), sha256=sha(data), mode=executable_mode(mode)))
                files[name] = (data, mode)
            self.assertEqual(result["files"], expected)
            self.assertEqual(result["source_digest"], tar_digest(files))
            source = result["source_manifest"]
            self.assertEqual(source["schema"], 1)
            self.assertEqual(source["manifest"], result["files"])
            self.assertEqual(source["manifest_sha256"], sha(json.dumps(source["manifest"],
                                                                     separators=(",", ":")).encode()))
            self.assertEqual(self.manifest.read_bytes(), original)
            self.assertEqual((self.root / "input.txt").read_bytes(), b"different live bytes\n")

        def test_discovery_and_recovery_tools_included_once(self):
            tools = ("tools/reality/test_cohort.py", "tools/reality/recover_cohort.py",
                     "tools/reality/test_recover_cohort.py")
            for listed in (["input.txt"], ["input.txt", *POST_WAVE09_TOOLS]):
                with self.subTest(listed=listed):
                    self.write_names(listed)
                    result = finalize(self.snapshot, self.manifest)
                    self.assertEqual(result["file_count"], 1 + len(POST_WAVE09_TOOLS))
                    for tool in tools:
                        rows = [row for row in result["files"] if row["path"] == tool]
                        self.assertEqual(len(rows), 1)
                        self.assertEqual(rows[0]["sha256"], sha((self.snapshot / tool).read_bytes()))
                    self.assertEqual({row["path"] for row in result["files"]}, {"input.txt", *POST_WAVE09_TOOLS})

        def test_duplicate_and_unsafe_names_rejected(self):
            for names in (["input.txt", "INPUT.txt"], ["../input.txt"], ["/input.txt"], []):
                with self.subTest(names=names):
                    self.write_names(names)
                    with self.assertRaises(ValueError):
                        finalize(self.snapshot, self.manifest)

        def test_source_byte_budget_enforced(self):
            with mock.patch.dict(globals(), MAX_SOURCE=len(self.data) - 1):
                with self.assertRaisesRegex(ValueError, "budget"):
                    finalize(self.snapshot, self.manifest)

        def test_nonregular_input_rejected(self):
            (self.snapshot / "folder").mkdir()
            self.write_names(["folder"])
            with self.assertRaisesRegex(ValueError, "file kind"):
                finalize(self.snapshot, self.manifest)

        def test_file_and_root_links_rejected(self):
            try:
                (self.snapshot / "link").symlink_to(self.root / "input.txt")
                (self.root / "linked-root").symlink_to(self.snapshot, target_is_directory=True)
            except (OSError, NotImplementedError):
                self.skipTest("symlink creation unavailable")
            self.write_names(["link"])
            with self.assertRaisesRegex(ValueError, "symlink or reparse"):
                finalize(self.snapshot, self.manifest)
            self.write_names(["input.txt"])
            with self.assertRaisesRegex(ValueError, "symlink or reparse"):
                finalize(self.root / "linked-root", self.manifest)

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(Properties)
    return 0 if unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful() else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-root", type=Path, help="completed snapshot directory; caller must stop writers")
    parser.add_argument("--manifest", type=Path, help="elastic source.files list, augmented by six post-wave09 verification tools")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args(argv)
    if args.self_test:
        return self_test()
    if args.snapshot_root is None or args.manifest is None:
        parser.error("--snapshot-root and --manifest are required")
    try:
        result = finalize(args.snapshot_root, args.manifest)
    except (OSError, ValueError, KeyError, TypeError, RecursionError, tarfile.TarError) as error:
        print(json.dumps(dict(integrity="rejected", error=str(error))), file=sys.stderr)
        return 1
    print(json.dumps(result, separators=(",", ":"), allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
