"""Offline receipt-bound driver tests; fixtures are never cohort measurements."""
import copy
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cohort_current as driver
import compare as c
import network


class CurrentDriverTests(unittest.TestCase):
    def receipt(self):
        return {"results": [{"command": ["go", "test", "-race", "-count=1", "-timeout=180s", "./internal/realitylab"], "code": 0}]}

    def test_unfiltered_uncached_race_command_and_split_count(self):
        value = self.receipt()
        self.assertEqual(driver.lab_race_command(value), value["results"][0]["command"])
        value["results"][0]["command"][3:4] = ["-count", "1"]
        self.assertEqual(driver.lab_race_command(value), value["results"][0]["command"])

    def test_failed_filtered_cached_duplicate_or_foreign_package_rejected(self):
        for extra in (("-run=TestOne",), ("-skip", "TestTLS"), ("-count=2",), ("-race=false",),
                      ("-args", "-test.run=TestOne"), ("./...",), ("-overlay=other.json",), ("-exec=/bin/true",)):
            value = self.receipt()
            value["results"][0]["command"].extend(extra)
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                driver.lab_race_command(value)
        for change in (lambda v: v["results"][0].update(code=1),
                       lambda v: v["results"].append(copy.deepcopy(v["results"][0])),
                       lambda v: v["results"][0]["command"].__setitem__(-1, "lookalike/internal/realitylab")):
            value = self.receipt()
            change(value)
            with self.assertRaises(ValueError):
                driver.lab_race_command(value)

    def test_passed_count_is_not_attempt_count_and_true_is_not_one(self):
        report = {"results": [{"passed": True}] * 57 + [{"passed": False}] * 7, "failed_attempts": [0] * 7}
        counts = driver.task_counts(report)
        self.assertEqual((counts["attempts"], counts["passed_tasks"], counts["failed_tasks"]), (64, 57, 7))
        self.assertEqual(driver.task_counts({"results": [{"passed": 1}, {}]})["passed_tasks"], 0)

    def test_json_duplicate_keys_and_nonfinite_values_fail_closed(self):
        for raw in (b'{"x":1,"x":2}', b'{"x":NaN}', b'[]'):
            with self.assertRaises(ValueError):
                driver.json_bytes(raw)

    def test_fresh_output_and_exclusive_registration_never_overwrite(self):
        with tempfile.TemporaryDirectory() as temp:
            parent = Path(temp)
            target = parent / "fresh.json"
            self.assertEqual(driver.fresh_destination(target, parent), target)
            driver.write_new(target, b"original\n")
            with self.assertRaises(ValueError):
                driver.fresh_destination(target, parent)
            with self.assertRaises(FileExistsError):
                driver.write_new(target, b"replacement\n")
            self.assertEqual(target.read_bytes(), b"original\n")

    def test_missing_actual_receipt_pins_cannot_register(self):
        with tempfile.TemporaryDirectory() as temp:
            bundle = {"snapshot": {"files": []}, "paths": {"snapshot": Path(temp)},
                      "out": driver.ROOT / "artifacts/reality/unit-never-created", "amendment_path": driver.ROOT / "reality/unit-never-created.json"}
            with mock.patch.object(driver, "write_new") as write:
                with self.assertRaises((KeyError, ValueError)):
                    driver.construct_amendment(bundle, c)
                write.assert_not_called()

    def test_compiled_defaults_are_extracted_from_guarded_source_and_hash_bound(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            file = root / "internal/realitylab/client.go"
            file.parent.mkdir(parents=True)
            raw = b"if cfg.RequestTimeout == 0 { cfg.RequestTimeout = 15 * time.Second }\nsetupTimeout := cfg.SetupTimeout\nif setupTimeout == 0 { setupTimeout = cfg.RequestTimeout }\nif cfg.BodyTimeout == 0 { cfg.BodyTimeout = 3 * time.Minute }\nif cfg.ChunkTimeout == 0 { cfg.ChunkTimeout = 15 * time.Second }\n"
            file.write_bytes(raw)
            source = {"files": [{"path": "internal/realitylab/client.go", "bytes": len(raw), "sha256": driver.digest(raw)}]}
            cli = root / "cmd/fabric-lab/main.go"
            cli.parent.mkdir(parents=True)
            cli_raw = b'chunkTimeout := f.Duration("chunk-timeout", 15*time.Second, "total attempt")\nClientConfig{ChunkTimeout: *chunkTimeout}\n'
            cli.write_bytes(cli_raw)
            source["files"].append({"path": "cmd/fabric-lab/main.go", "bytes": len(cli_raw), "sha256": driver.digest(cli_raw)})
            values = c.compiled_client_timeout_defaults(source, root)
            self.assertEqual((values["ChunkTimeout"]["seconds"], values["ChunkTimeoutCLI"]["seconds"]), (15, 15))
            legacy = c.compiled_client_timeout_defaults(source, root, include_chunk=False)
            self.assertNotIn("ChunkTimeout", legacy)
            self.assertNotIn("ChunkTimeoutCLI", legacy)
            self.assertEqual((values["RequestTimeout"]["seconds"], values["BodyTimeout"]["seconds"]), (15, 180))
            self.assertEqual(values["SetupTimeout"]["configured_zero_seconds"], 0)
            self.assertEqual(values["SetupTimeout"]["inherits"], "RequestTimeout")
            self.assertEqual(values["SetupTimeout"]["effective_default_seconds"], 15)
            cli.write_bytes(cli_raw.replace(b"15*time.Second", b"14*time.Second"))
            with self.assertRaises(c.Invalid):
                c.compiled_client_timeout_defaults(source, root)
            changed_cli = cli.read_bytes()
            source["files"][1].update(bytes=len(changed_cli), sha256=driver.digest(changed_cli))
            with self.assertRaises(c.Invalid):
                c.compiled_client_timeout_defaults(source, root)
            cli.write_bytes(cli_raw)
            source["files"][1].update(bytes=len(cli_raw), sha256=driver.digest(cli_raw))
            file.write_bytes(raw.replace(b"15 *", b"14 *"))
            with self.assertRaises(c.Invalid):
                c.compiled_client_timeout_defaults(source, root)


    def test_full64_entry_explicitly_pins_chunk_budget_and_keeps_recovery_policy(self):
        args = SimpleNamespace(studios="studios.json", workers="workers.json", known_hosts=None)
        bundle = {"out": Path("fresh")}
        result = driver.experiment_args(args, bundle, Path("private"), network, c)
        self.assertEqual(result.phases, ["network", "baseline", "recovery"])
        self.assertEqual((result.request_timeout_seconds, result.chunk_timeout_seconds,
                          result.run_timeout_seconds, result.deadline_seconds), (15, 15, 180, 10800))
        self.assertEqual(network.client_timeout_spec("timeout", result.request_timeout_seconds, result.chunk_timeout_seconds),
                         {"request_timeout": "1s", "setup_timeout": "15s", "chunk_timeout": "15s"})

    def test_real_native_lab_argv_with_safe_parallelism_and_cli_package(self):
        for parallelism in (("-p", "2"), ("-p2",), ("-p=2",)):
            value = self.receipt()
            value["results"][0]["command"][3:3] = parallelism
            value["results"][0]["command"].append("./cmd/fabric-lab")
            self.assertEqual(driver.lab_race_command(value), value["results"][0]["command"])

    def test_native_receipts_require_measured_go_mod_and_actual_helper_hash(self):
        source = {"files": [{"path": p, "sha256": driver.digest(p.encode())} for p in
            ("go.mod", "cmd/fabric-lab/main.go", "tools/reality/pki.go", "internal/realitylab/client.go")]}
        receipt = {"schema_version": 1, "hostname": "unit-test-node", "started_at": 1, "ended_at": 2,
                   "source_receipt": {f["path"]: f["sha256"] for f in source["files"]}, "exit_code": 0}
        build = {**copy.deepcopy(receipt), "mode": "build-lab", "binary": {"sha256": "b" * 64}, "pki_helper": {"sha256": "c" * 64},
                 "results": [{"command": ["go", "build", "-o", "lab", p], "code": 0} for p in ("./cmd/fabric-lab", "./tools/reality/pki.go")]}
        race = {**copy.deepcopy(receipt), "mode": "lab", **self.receipt()}
        race["results"][0].update(stdout="ok  github.com/fabric/fabric-runtime/internal/realitylab 1.000s\n", stderr="")
        driver.native_receipts(c, build, race, source, "b" * 64, "c" * 64)
        for edit in (lambda b, r: b["source_receipt"].pop("go.mod"), lambda b, r: r["source_receipt"].pop("go.mod"),
                     lambda b, r: b.pop("pki_helper"), lambda b, r: b["pki_helper"].update(sha256="d" * 64),
                     lambda b, r: r["results"][0].update(stdout="ok example/internal/realitylab (cached)\n")):
            bad_build, bad_race = copy.deepcopy(build), copy.deepcopy(race)
            edit(bad_build, bad_race)
            with self.assertRaises(ValueError):
                driver.native_receipts(c, bad_build, bad_race, source, "b" * 64, "c" * 64)


if __name__ == "__main__":
    unittest.main()
