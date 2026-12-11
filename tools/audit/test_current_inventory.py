"""Temporary-tree probes; no Git repository, toolchain, network, or model calls."""
import contextlib
import copy
import hashlib
import io
import json
import os
from pathlib import Path
import stat
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import current_inventory as inventory


class CurrentInventoryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def put(self, name, raw=b"Keep this unreviewed.\n"):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        return path

    def invoke(self, *arguments):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = inventory.main(["--root", str(self.root), *arguments])
        return code, out.getvalue(), err.getvalue()

    def link(self, path, target, directory=False):
        try:
            path.symlink_to(target, target_is_directory=directory)
        except (OSError, NotImplementedError) as error:
            self.skipTest("symlink creation unavailable: " + str(error))

    def test_recursive_untracked_docs_rules_skills_and_raw_hashes(self):
        names = [
            "AGENTS.md", "untracked.md", "docs/design.markdown", "docs/interface.rst",
            "docs/spec.adoc", "docs/notes.txt", ".cursorrules", ".clinerules/transport",
            ".cursor/rules/storage.mdc", "rules/contract.rule", "transport.rules",
            ".claude/skills/retry/SKILL.md", ".claude/skills/retry/references/guide.txt",
            ".claude/skills/retry/references/sample.yaml", ".claude/commands/check",
            ".github/agents/reviewer.prompt", ".roo/rules-code/safety.json",
        ]
        raw_by_path = {name: b"First claim.\r\n\r\n- Second claim.\r\n" for name in names}
        raw_by_path["README.md"] = b"\xef\xbb\xbf# Header\r\n\r\nDo not normalize bytes.\r\n"
        raw_by_path["docs/non-utf8.md"] = b"\xff\xfe\x00\n"
        raw_by_path["docs/empty.md"] = b""
        for name, raw in raw_by_path.items():
            self.put(name, raw)
        self.put(".claude/skills/retry/helper.py", b"raise AssertionError('must not execute')")
        self.put(".claude/skills/retry/image.png", b"not a text reference")
        self.put("pkg/source.go", b"package source")
        first = inventory.scan(self.root)
        self.assertEqual(first, inventory.scan(self.root))
        self.assertEqual(inventory.validate(first, first), [])
        self.assertEqual([item["path"] for item in first["files"]], sorted(raw_by_path))
        self.assertEqual(first["excluded"], [])
        for item in first["files"]:
            raw = raw_by_path[item["path"]]
            self.assertEqual(item["bytes"], len(raw))
            self.assertEqual(item["sha256"], hashlib.sha256(raw).hexdigest())
            expected_lines = [number for number, line in enumerate(raw.splitlines(), 1) if line.strip()]
            self.assertEqual(item["units"], [{"line": number, "status": "unreviewed"}
                                             for number in expected_lines])
        self.assertIn("not semantic claims", first["policy"]["units"])
        self.assertIn("no deletion permission", first["policy"]["classification"])

    def test_changed_agent_new_claude_doc_cursor_skill_and_deleted_doc_drift(self):
        agent = self.put("AGENTS.md", b"Original.\n")
        deleted = self.put("docs/deleted.md")
        baseline = inventory.scan(self.root)
        agent.write_bytes(b"Changed.\n")
        deleted.unlink()
        additions = ["docs/new.md", "CLAUDE.md", ".cursor/rules/new.mdc",
                     ".claude/skills/new/SKILL.md"]
        for name in additions:
            self.put(name)
        problems = inventory.validate(baseline, inventory.scan(self.root))
        self.assertEqual(set(problems), {"changed: AGENTS.md", "deleted: docs/deleted.md",
                                        *("missing from manifest: " + name for name in additions)})

    def test_required_exclusions_and_sensitive_names_are_never_opened(self):
        excluded_directories = [
            ".git", "node_modules", "vendor", ".venv", "__pycache__", ".cache",
            ".pytest_cache", ".audit-input", ".audit-work", ".reality-input",
            "build", "dist", "target", "artifacts", "evidence", "snapshots",
            "audit/evidence", ".claude/projects", ".codex/sessions",
        ]
        for directory in excluded_directories:
            self.put(directory + "/nested/AGENTS.md")
        sensitive = [
            ".env", ".env.local", ".env.production/hidden.md", ".mcp.json",
            ".claude/settings.json", ".claude/settings.local.json", ".claude/settingsLocal.json",
            ".claude/skills/demo/mcpServers.json", ".claude/skills/demo/credentials.txt",
            ".claude/skills/demo/settings.yaml",
            ".claude/skills/demo/mcp-server.yaml", "docs/credentials.md",
            "docs/settings-guide.md", ".ssh/secret.md", "rules/key.pem", "skills/id_ecdsa",
        ]
        for name in sensitive:
            self.put(name)
        safe = self.put("current.md")
        read = inventory._read_regular
        scandir = os.scandir

        def guarded_read(path, *args):
            self.assertEqual(path, safe, "an excluded file was opened")
            return read(path, *args)

        def guarded_scandir(path):
            relative = path.relative_to(self.root).as_posix()
            self.assertFalse(any(relative == name or relative.startswith(name + "/")
                                 for name in excluded_directories), "excluded directory was traversed")
            return scandir(path)

        with patch.object(inventory, "_read_regular", side_effect=guarded_read) as opened:
            with patch.object(inventory.os, "scandir", side_effect=guarded_scandir):
                manifest = inventory.scan(self.root)
        self.assertEqual([item["path"] for item in manifest["files"]], ["current.md"])
        self.assertEqual(opened.call_count, 1)
        exclusions = {item["path"]: item["reason"] for item in manifest["excluded"]}
        for directory in excluded_directories:
            self.assertEqual(exclusions[directory], "pruned_directory")
        self.assertEqual(exclusions[".env.production"], "sensitive_name")
        for name in sensitive:
            if "/" not in name or name.split("/")[0] not in {".env.production", ".ssh"}:
                self.assertEqual(exclusions[name], "sensitive_name")

    def test_symlinks_dangling_links_and_root_ancestors_are_not_followed(self):
        outside = tempfile.TemporaryDirectory()
        self.addCleanup(outside.cleanup)
        target = Path(outside.name)
        (target / "nested").mkdir()
        (target / "private.md").write_bytes(b"must not be read")
        self.link(self.root / "linked.md", target / "private.md")
        self.link(self.root / "linked-dir", target, directory=True)
        self.link(self.root / "dangling.md", target / "missing.md")
        self.link(self.root / ".env", target / "private.md")
        with patch.object(inventory, "_read_regular", side_effect=AssertionError("target read")):
            with patch.object(inventory.os, "scandir", wraps=os.scandir) as directories:
                with patch.object(inventory.os, "readlink", side_effect=AssertionError("target lookup")):
                    manifest = inventory.scan(self.root)
            self.assertEqual(directories.call_count, 1)
            for root in (self.root / "linked-dir", self.root / "linked-dir/nested"):
                with self.assertRaises(ValueError):
                    inventory.scan(root)
        self.assertEqual(manifest["files"], [])
        self.assertEqual(manifest["excluded"], [
            {"path": name, "reason": "symlink_or_reparse_point"}
            for name in sorted(["linked.md", "linked-dir", "dangling.md", ".env"])
        ])
        baseline = copy.deepcopy(manifest)
        baseline["excluded"].pop()
        self.assertEqual(inventory.validate(baseline, manifest), ["excluded paths or reasons changed"])

    def test_windows_reparse_directory_is_excluded_on_every_platform(self):
        info = SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=0x400)
        entry = SimpleNamespace(name="junction", stat=Mock(return_value=info))
        entries = Mock()
        entries.__enter__ = Mock(return_value=iter([entry]))
        entries.__exit__ = Mock(return_value=False)
        with patch.object(inventory.os, "scandir", return_value=entries) as directories:
            with patch.object(inventory, "_read_regular", side_effect=AssertionError("target read")):
                manifest = inventory.scan(self.root)
        directories.assert_called_once_with(self.root)
        entry.stat.assert_called_once_with(follow_symlinks=False)
        self.assertEqual(manifest["excluded"], [
            {"path": "junction", "reason": "symlink_or_reparse_point"},
        ])
        self.assertEqual(manifest["files"], [])

    @unittest.skipUnless(hasattr(os, "mkfifo"), "FIFO creation unavailable")
    def test_nonregular_doc_cannot_block_the_scan(self):
        os.mkfifo(self.root / "pipe.md")
        with patch.object(inventory, "_read_regular", side_effect=AssertionError("FIFO opened")):
            manifest = inventory.scan(self.root)
        self.assertEqual(manifest["files"], [])
        self.assertEqual(manifest["excluded"], [{"path": "pipe.md", "reason": "non_regular"}])

    def test_malformed_manifests_and_policy_changes_fail_closed(self):
        self.put("AGENTS.md")
        good = inventory.scan(self.root)
        malformed = [None, [], {}, {**good, "unknown": True}, {**good, "schema": True},
                     {**good, "schema": 2}, {**good, "files": {}}, {**good, "excluded": None}]
        for key, value in (("bytes", -1), ("bytes", True), ("sha256", "not-a-hash"),
                           ("sha256", "A" * 64), ("units", None),
                           ("units", [{"line": 1, "status": "reviewed"}]),
                           ("units", [{"line": True, "status": "unreviewed"}]),
                           ("units", [{"line": 9999, "status": "unreviewed"}])):
            bad = copy.deepcopy(good)
            bad["files"][0][key] = value
            malformed.append(bad)
        duplicate = copy.deepcopy(good)
        duplicate["files"] *= 2
        malformed.append(duplicate)
        policy = copy.deepcopy(good)
        policy["policy"]["classification"] = "reviewed; delete freely"
        malformed.append(policy)
        for bad in malformed:
            with self.subTest(manifest=bad), self.assertRaises(ValueError):
                inventory.validate(bad, good)
        with self.assertRaises(ValueError):
            inventory.validate(good, policy)
        with self.assertRaises(ValueError):
            inventory.validate(policy, policy)

    def test_traversing_and_noncanonical_manifest_paths_do_not_trigger_reads(self):
        self.put("AGENTS.md")
        good = inventory.scan(self.root)
        unsafe = ["../escape.md", "/AGENTS.md", "a/../../escape.md", "./AGENTS.md",
                  "a//AGENTS.md", "a/./AGENTS.md", "C:/AGENTS.md", "C:\\AGENTS.md",
                  "a\\AGENTS.md", "AGENTS.md\x00", "a. /AGENTS.md"]
        with patch.object(inventory, "_read_regular", side_effect=AssertionError("manifest path opened")):
            for path in unsafe:
                for field in ("files", "excluded"):
                    bad = copy.deepcopy(good)
                    if field == "files":
                        bad["files"][0]["path"] = path
                    else:
                        bad["excluded"] = [{"path": path, "reason": "symlink_or_reparse_point"}]
                    with self.subTest(path=path, field=field), self.assertRaises(ValueError):
                        inventory.validate(bad, good)

    def test_cli_scan_and_summary_do_not_create_a_baseline(self):
        self.put("AGENTS.md")
        full_code, full, _ = self.invoke("--scan")
        summary_code, summary, _ = self.invoke("--scan", "--summary")
        self.assertEqual(full_code, 0)
        self.assertEqual(summary_code, 0)
        self.assertEqual(json.loads(full), inventory.scan(self.root))
        index = json.loads(summary)
        self.assertEqual(index["unreviewed_lines"], 1)
        self.assertEqual(index["files"][0]["path"], "AGENTS.md")
        self.assertNotIn("units", index["files"][0])
        self.assertEqual(sorted(path.name for path in self.root.iterdir()), ["AGENTS.md"])
        self.assertEqual(self.invoke("--summary", "--write", "manifest.json")[0], 2)

    def test_cli_write_check_all_drift_kinds_and_no_autowrite(self):
        agent = self.put("AGENTS.md", b"Original.\n")
        deleted = self.put("docs/deleted.md")
        self.assertEqual(self.invoke("--write", "manifest.json")[0], 0)
        target = self.root / "manifest.json"
        saved = target.read_bytes()
        self.assertEqual(self.invoke("--check", str(target))[0], 0)
        added = self.put("CLAUDE.md")
        self.assertEqual(self.invoke("--check", "manifest.json")[0], 1)
        self.assertEqual(target.read_bytes(), saved)
        added.unlink()
        agent.write_bytes(b"Changed.\n")
        self.assertEqual(self.invoke("--check", "manifest.json")[0], 1)
        self.assertEqual(target.read_bytes(), saved)
        agent.write_bytes(b"Original.\n")
        deleted.unlink()
        self.assertEqual(self.invoke("--check", "manifest.json")[0], 1)
        self.assertEqual(target.read_bytes(), saved)
        self.assertEqual(self.invoke("--write", "manifest.json")[0], 2)
        self.assertEqual(target.read_bytes(), saved)
        self.assertEqual(self.invoke("--check", "absent.json")[0], 2)
        self.assertFalse((self.root / "absent.json").exists())

    def test_cli_invalid_json_duplicate_keys_and_policy_never_rebaseline(self):
        self.put("AGENTS.md")
        baseline = inventory.scan(self.root)
        invalid_policy = copy.deepcopy(baseline)
        invalid_policy["policy"]["links"] = "follow links"
        for raw in (b"{", b"{}", b'{"schema":1,"schema":1}', json.dumps(invalid_policy).encode()):
            target = self.put("manifest.json", raw)
            self.assertEqual(self.invoke("--check", "manifest.json")[0], 2)
            self.assertEqual(target.read_bytes(), raw)

    def test_cli_rejects_sensitive_traversing_and_self_inventoried_manifests(self):
        unsafe = ["../outside.json", str(self.root.parent / "outside.json"), ".env.json",
                  ".mcp.json", ".claude/settings.json", "credentials.json",
                  "rules/baseline.json", "audit/evidence/baseline.json"]
        with patch.object(inventory.os, "open", side_effect=AssertionError("unsafe file opened")):
            for path in unsafe:
                for mode in ("--check", "--write"):
                    with self.subTest(mode=mode, path=path):
                        self.assertEqual(self.invoke(mode, path)[0], 2)

    def test_cli_manifest_symlink_is_not_opened(self):
        target = self.put("actual.json", b"{}")
        self.link(self.root / "manifest.json", target)
        with patch.object(inventory.os, "open", side_effect=AssertionError("symlink target opened")):
            self.assertEqual(self.invoke("--check", "manifest.json")[0], 2)
        self.assertEqual(target.read_bytes(), b"{}")


if __name__ == "__main__":
    unittest.main()
