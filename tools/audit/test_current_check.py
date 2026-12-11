"""Properties of current-tree receipts. No subprocesses, network or model calls."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import current_check as C


class CurrentEvidenceTests(unittest.TestCase):
    def tree(self, root):
        for name, content in {"go.mod": "module test\n\ngo 1.26.3\n",
                              "pkg/x.go": "package x\n", "pkg/x_test.go": "package x\n",
                              "tools/audit/check.py": "pass\n", "audit/policy.json": "{}\n",
                              ".github/workflows/check.yml": "name: check\n",
                              ".claude/skills/demo/SKILL.md": "A skill.\n",
                              ".cursor/rules/demo.mdc": "A rule.\n"}.items():
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")
        return C.source_receipt(root)

    def evidence(self, source):
        return {"schema": 1, "source_before": dict(source), "source_after": dict(source),
                "results": {name: {"status": "completed", "code": 0, "seconds": 0.01,
                                   "command": ["fixture", name]} for name in C.STAGES}}

    def test_unchanged_complete_receipt_passes(self):
        with tempfile.TemporaryDirectory() as directory:
            source = self.tree(Path(directory))
            self.assertTrue(C.validate(self.evidence(source), source))

    def test_changes_to_code_tests_tools_or_policies_invalidate_old_evidence(self):
        for name in ("pkg/x.go", "pkg/x_test.go", "tools/audit/check.py", "audit/policy.json",
                     ".github/workflows/check.yml", ".claude/skills/demo/SKILL.md", ".cursor/rules/demo.mdc", "go.mod"):
            with self.subTest(path=name), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                before = self.tree(root)
                value = self.evidence(before)
                (root / name).write_bytes((root / name).read_bytes() + b"\n")
                with self.assertRaisesRegex(ValueError, "stale"):
                    C.validate(value, C.source_receipt(root))

    def test_mutation_during_command_is_not_success(self):
        source = {"go.mod": "frozen"}
        value = self.evidence(source)
        value["source_before"] = {"go.mod": "other"}
        with self.assertRaisesRegex(ValueError, "source changed"):
            C.validate(value, source)

    def test_empty_missing_extra_and_nonzero_stages_fail(self):
        source = {"go.mod": "frozen"}
        mutations = [lambda r: r.clear(), lambda r: r.pop("build"),
                     lambda r: r.update(extra={"code": 0}), lambda r: r["race"].update(code=1),
                     lambda r: r["race"].update(code=False), lambda r: r["race"].update(status="timeout"),
                     lambda r: r["race"].update(command=[]), lambda r: r["race"].update(seconds=float("nan")),
                     lambda r: r["race"].update(seconds=float("inf"))]
        for mutate in mutations:
            value = self.evidence(source)
            mutate(value["results"])
            with self.subTest(results=value["results"]), self.assertRaises(ValueError):
                C.validate(value, source)

    def test_generated_artifacts_and_credentials_are_not_inputs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            before = self.tree(root)
            for name in ("artifacts/new.json", "audit/evidence/new.json", "tools/.env",
                         "tools/credentials.json", ".github/settings.local.json", ".claude/projects/session.json"):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"excluded")
            self.assertEqual(C.source_receipt(root), before)

    def test_new_or_deleted_source_invalidates_old_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            before = self.tree(root)
            (root / "pkg/new.go").write_bytes(b"package x\n")
            with self.assertRaises(ValueError):
                C.validate(self.evidence(before), C.source_receipt(root))
            (root / "pkg/new.go").unlink()
            (root / "pkg/x_test.go").unlink()
            with self.assertRaises(ValueError):
                C.validate(self.evidence(before), C.source_receipt(root))

    def test_symlinked_source_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as outside:
            root = Path(directory)
            self.tree(root)
            try:
                (root / "pkg/link.go").symlink_to(Path(outside) / "not-read")
            except OSError:
                self.skipTest("symlinks require OS permission")
            with self.assertRaisesRegex(ValueError, "linked input"):
                C.source_receipt(root)

    def test_runner_invalidates_old_success_before_toolchain_failure(self):
        import run as runner
        published = {"status": "completed", "results": {"build": {"code": 0}}}

        def publish(name, value):
            self.assertEqual(name, "check.json")
            published.clear()
            published.update(value)

        with patch.object(runner.sys, "argv", ["run.py", "check"]), \
                patch.object(runner, "save", side_effect=publish), \
                patch.object(runner, "python_syntax", return_value={"code": 0}), \
                patch.object(runner, "go_env", side_effect=ValueError("toolchain unavailable")), \
                patch("builtins.print"):
            with self.assertRaisesRegex(ValueError, "toolchain unavailable"):
                runner.main()
        self.assertEqual(published["status"], "started")
        self.assertEqual(published["results"], {})

    def test_current_stage_invalidates_stale_receipt_before_source_preflight(self):
        import json
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / "artifacts/agent-audit/current/build.json"
            output.parent.mkdir(parents=True)
            output.write_text('{"schema":1,"status":"completed","exit_code":0}', encoding="utf-8")

            def failed_preflight(_):
                fresh = json.loads(output.read_text(encoding="utf-8"))
                self.assertEqual(fresh["status"], "started")
                self.assertEqual(fresh["results"], {})
                raise ValueError("source preflight failed")

            with patch.object(C, "ROOT", root), patch.object(C.sys, "argv", ["current_check.py", "build"]), \
                    patch.object(C, "source_receipt", side_effect=failed_preflight), patch("builtins.print"):
                self.assertEqual(C.main(), 1)
            self.assertEqual(json.loads(output.read_text(encoding="utf-8"))["status"], "failed")

    def test_checks_use_existing_repository_entry_points(self):
        with patch.object(C, "go_tool", return_value="/pinned/go"):
            self.assertEqual(C.stage_command("race", Path(".")),
                             ["/pinned/go", "test", "-race", "-count=1", "-timeout=120s", "./..."])
        self.assertIn("tools/audit/current_inventory.py", C.stage_command("inventory", Path(".")))


if __name__ == "__main__":
    unittest.main()
