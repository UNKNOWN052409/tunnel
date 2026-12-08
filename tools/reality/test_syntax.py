"""CI wiring tests; subprocesses and affinity changes are mocked, not runtime evidence."""
import contextlib
import importlib.util
import io
import json
from pathlib import Path
import re
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools/audit"))
SPEC = importlib.util.spec_from_file_location("fabric_audit_run_tests", ROOT / "tools/audit/run.py")
audit_run = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit_run)


class SyntaxAndDispatch(unittest.TestCase):
    def tree(self, root):
        (root / "tools/audit").mkdir(parents=True)
        (root / "tools/reality/nested").mkdir(parents=True)

    def test_compile_does_not_import_execute_or_write_bytecode(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.tree(root)
            (root / "tools/audit/good.py").write_bytes(b"raise AssertionError('must not execute')\n")
            (root / "tools/reality/nested/encoded.py").write_bytes(b"\xef\xbb\xbfvalue = 1\n")
            result = audit_run.python_syntax(root)
            self.assertEqual(result["code"], 0, result)
            self.assertEqual(result["checked"], 2)
            self.assertEqual(len(result["source_sha256"]), 2)
            self.assertEqual(list(root.rglob("__pycache__")), [])

    def test_truncated_argument_and_bad_encoding_are_rejected_with_paths(self):
        for source in (b"args = ['-run=^\n", b"# coding: ascii\nvalue = '\xff'\n"):
            with self.subTest(source=source), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                self.tree(root)
                name = "tools/reality/nested/broken.py"
                (root / name).write_bytes(source)
                result = audit_run.python_syntax(root)
                self.assertEqual(result["code"], 1)
                self.assertEqual(result["errors"][0]["path"], name)
                self.assertIsNotNone(result["errors"][0]["line"])

    def test_missing_source_tree_is_not_an_empty_pass(self):
        with tempfile.TemporaryDirectory() as temporary:
            result = audit_run.python_syntax(Path(temporary))
            self.assertEqual(result["code"], 1)
            self.assertEqual(len(result["errors"]), 2)

    def test_bad_python_blocks_toolchain_and_expensive_modes(self):
        for mode in ("check", "fuzz", "scheduler-affinity", "red", "benchmark", "inspect", "prepare", "format"):
            with self.subTest(mode=mode), mock.patch.object(sys, "argv", ["run.py", mode]), \
                    mock.patch.object(audit_run, "python_syntax", return_value={"code": 1}), \
                    mock.patch.object(audit_run, "go_env", side_effect=AssertionError("toolchain dispatched")), \
                    mock.patch.object(audit_run, "scheduler_affinity", side_effect=AssertionError("affinity dispatched")), \
                    mock.patch.object(audit_run, "save"), mock.patch.object(audit_run, "emit_bundle"), \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(audit_run.main(), 1)

    def test_syntax_mode_does_not_require_go(self):
        with mock.patch.object(sys, "argv", ["run.py", "syntax"]), \
                mock.patch.object(audit_run, "python_syntax", return_value={"code": 0}), \
                mock.patch.object(audit_run, "go_env", side_effect=AssertionError("Go must not run")), \
                mock.patch.object(audit_run, "save"), mock.patch.object(audit_run, "emit_bundle"), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(audit_run.main(), 0)

    def test_affinity_mode_probes_capability_before_toolchain_setup(self):
        with mock.patch.object(sys, "argv", ["run.py", "scheduler-affinity"]), \
                mock.patch.object(audit_run, "python_syntax", return_value={"code": 0}), \
                mock.patch.object(audit_run, "scheduler_affinity", return_value={"code": 0, "status": "unsupported"}), \
                mock.patch.object(audit_run, "go_env", side_effect=AssertionError("Go dispatched")), \
                mock.patch.object(audit_run, "receipt", return_value={}), \
                mock.patch.object(audit_run, "save"), mock.patch.object(audit_run, "emit_bundle"), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(audit_run.main(), 0)

    def dispatch(self, mode):
        commands = []
        def execute(argv, **kwargs):
            commands.append((argv, kwargs))
            return dict(code=0, stdout="", stderr="")
        with mock.patch.object(sys, "argv", ["run.py", mode]), \
                mock.patch.object(audit_run, "python_syntax", return_value={"code": 0}), \
                mock.patch.object(audit_run, "go_env", return_value=("go", {})), \
                mock.patch.object(audit_run, "run", side_effect=execute), \
                mock.patch.object(audit_run, "receipt", return_value={}), \
                mock.patch.object(audit_run, "save"), mock.patch.object(audit_run, "emit_bundle"), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(audit_run.main(), 0)
        return commands

    def test_check_reuses_both_test_directories_and_original_go_contracts(self):
        commands = [argv for argv, _ in self.dispatch("check")]
        for directory in ("tools/audit", "tools/reality"):
            self.assertIn([sys.executable, "-m", "unittest", "discover", "-s", directory, "-p", "test_*.py"], commands)
        for args in (["run", "./tools/contracts"], ["vet", "./..."], ["build", "./..."],
                     ["test", "-race", "-count=1", "-timeout=120s", "./..."]):
            self.assertIn(["go", *args], commands)

    def test_fuzz_list_accounts_for_current_entrypoints_without_duplicates(self):
        discovered = set()
        pattern = re.compile(r"(?m)^func\s+(Fuzz\w+)\s*\(\s*\w+\s+\*testing\.F\s*\)")
        for directory in ("pkg/runtime", "cmd", "internal", "tools/contracts"):
            for path in (ROOT / directory).rglob("*_test.go"):
                package = "./" + path.parent.relative_to(ROOT).as_posix()
                discovered.update((package, name) for name in pattern.findall(path.read_text(encoding="utf-8-sig")))
        self.assertTrue(discovered)
        self.assertEqual(set(audit_run.FUZZ_TARGETS), discovered)
        self.assertEqual(len(audit_run.FUZZ_TARGETS), len(discovered))
        self.assertEqual(len({name for _, name in audit_run.FUZZ_TARGETS}), len(discovered))

    def test_every_fuzz_campaign_has_anchored_selector_and_bounded_budget(self):
        commands = [(argv, options) for argv, options in self.dispatch("fuzz") if argv[1] == "test"]
        self.assertEqual(len(commands), len(audit_run.FUZZ_TARGETS))
        for (argv, options), (package, name) in zip(commands, audit_run.FUZZ_TARGETS):
            self.assertIn("-fuzz=^" + name + "$", argv)
            self.assertIn("-fuzztime=5s", argv)
            self.assertIn("-timeout=30s", argv)
            self.assertIn("-parallel=2", argv)
            self.assertEqual(argv[-1], package)
            self.assertEqual(options["timeout"], 90)


class AffinityProof(unittest.TestCase):
    def test_unsupported_affinity_neither_dispatches_go_nor_claims_pass(self):
        with mock.patch.object(audit_run.os, "sched_getaffinity", None, create=True), \
                mock.patch.object(audit_run, "go_env", side_effect=AssertionError("Go dispatched")), \
                mock.patch.object(audit_run, "run", side_effect=AssertionError("child dispatched")):
            result = audit_run.scheduler_affinity()
        self.assertEqual(result["code"], 0)
        self.assertEqual(result["status"], "unsupported")
        self.assertFalse(result["tests_executed"])

    def test_affinity_denied_does_not_provision_go(self):
        with mock.patch.object(audit_run.os, "sched_getaffinity", return_value={2}, create=True), \
                mock.patch.object(audit_run.os, "sched_setaffinity", side_effect=OSError("affinity denied"), create=True), \
                mock.patch.object(audit_run, "go_env", side_effect=AssertionError("Go dispatched")):
            result = audit_run.scheduler_affinity()
        self.assertEqual(result["status"], "unsupported")
        self.assertEqual(result["code"], 0)
        self.assertFalse(result["tests_executed"])

    def affinity_case(self, cpu=1, gomaxprocs=1, skipped=False, test_code=0, bad_json=False, restore_error=False):
        state, changes, commands = {2, 7}, [], []
        def set_affinity(pid, cpus):
            changes.append(set(cpus))
            if restore_error and len(changes) == 2:
                raise OSError("restore denied")
            state.clear()
            state.update(cpus)
        def execute(argv, **kwargs):
            commands.append(argv)
            self.assertEqual(state, {2})
            self.assertEqual(kwargs["env"]["GOMAXPROCS"], "1")
            if argv[1] == "run":
                return dict(code=0, stdout=json.dumps(dict(num_cpu=cpu, gomaxprocs=gomaxprocs)), stderr="")
            self.assertIn("-json", argv)
            self.assertIn("-p=1", argv)
            events = [dict(Action="skip" if skipped and i == 0 else "pass", Test=name)
                      for i, name in enumerate(audit_run.SCHEDULER_AFFINITY_TESTS)]
            return dict(code=test_code, stdout="not JSON" if bad_json else "\n".join(map(json.dumps, events)), stderr="")
        with mock.patch.object(audit_run.os, "sched_getaffinity", side_effect=lambda pid: set(state), create=True), \
                mock.patch.object(audit_run.os, "sched_setaffinity", side_effect=set_affinity, create=True), \
                mock.patch.object(audit_run, "go_env", return_value=("go", {"GOMAXPROCS": "2"})), \
                mock.patch.object(audit_run, "run", side_effect=execute):
            result = audit_run.scheduler_affinity()
        self.assertEqual(changes, [{2}, {2, 7}])
        if not restore_error:
            self.assertEqual(state, {2, 7})
            self.assertTrue(result["affinity_restored"])
        return result, commands

    def test_supported_run_requires_go_observation_and_every_named_pass(self):
        result, commands = self.affinity_case()
        self.assertEqual(result["code"], 0, result)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(len(commands), 2)
        self.assertEqual(result["missing_named_passes"], [])

    def test_ineligible_observations_skips_and_failed_commands_cannot_pass(self):
        for options in (dict(cpu=2), dict(gomaxprocs=2), dict(skipped=True), dict(test_code=1), dict(bad_json=True)):
            with self.subTest(options=options):
                result, commands = self.affinity_case(**options)
                self.assertEqual(result["code"], 1, result)
                self.assertEqual(result["status"], "failed")
                if "cpu" in options or "gomaxprocs" in options:
                    self.assertEqual(len(commands), 1)
                    self.assertFalse(result["tests_executed"])

    def test_restore_failure_overrides_otherwise_passing_probes(self):
        result, _ = self.affinity_case(restore_error=True)
        self.assertEqual(result["code"], 1)
        self.assertEqual(result["status"], "failed")
        self.assertFalse(result["affinity_restored"])


if __name__ == "__main__":
    unittest.main()
