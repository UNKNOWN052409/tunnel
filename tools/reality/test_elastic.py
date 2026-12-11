"""Deterministic controller tests. No subprocesses, SSH, sleeps, or live workers."""

import copy
import io
import json
from pathlib import Path
import sys
import tarfile
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import elastic


class Clock:
    def __init__(self, now=100.0):
        self.now = now

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


def manifest(*tasks):
    return {"source": {"digest": "a" * 64, "files": ["input.go"]},
            "tasks": [dict(id=name, argv=["go", "test", "./..."],
                           resources={"cpu": 1, "memory_mb": 128},
                           retry_safe=True, max_attempts=2, deps=deps)
                      for name, deps in (tasks or (("one", []),))]}


def sample(clock, identity="node", cpu=2, memory=1024):
    return dict(identity=identity, sampled_at=clock(), cpu=cpu, memory_bytes=memory * elastic.MIB,
                cpu_pressure=0.0, memory_pressure=0.0, pids_available=100)


class ImmediateExecutor:
    """Complete fixture calls inline using the same Future contract, without threads."""

    def __init__(self, **kwargs):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def submit(self, function, *args):
        future = elastic.concurrent.futures.Future()
        try:
            future.set_result(function(*args))
        except BaseException as exc:
            future.set_exception(exc)  # Future.result() must still propagate cancellation/errors.
        return future


class ElasticTests(unittest.TestCase):
    def test_per_file_limit_is_explicit_and_independent_of_export_budget(self):
        value = manifest()
        value["tasks"][0]["resources"]["file_mb"] = 256
        self.assertEqual(elastic.validate_manifest(value)["one"]["resources"]["file_mb"], 256)
        self.assertEqual(elastic.MAX_RESULT, 16 * elastic.MIB)
        for invalid in (0, -1, 1025, True, 1.5, "256"):
            with self.subTest(limit=invalid):
                value["tasks"][0]["resources"]["file_mb"] = invalid
                with self.assertRaisesRegex(ValueError, "per-file"):
                    elastic.validate_manifest(value)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.clock = Clock()
        self.stores = []

    def tearDown(self):
        for store in self.stores:
            store.db.close()
        self.temp.cleanup()

    def store(self, value=None, filename="state.sqlite3"):
        store = elastic.Store(self.root / filename, value or manifest(), self.clock)
        self.stores.append(store)
        return store

    def test_ancestor_quotas_and_usage_dominate_reported_cores_and_ram(self):
        result = elastic.effective_budget(range(32), 8 * 1024 * elastic.MIB, [
            {"cpu_max": "200000 100000", "memory_max": str(2048 * elastic.MIB), "memory_current": str(512 * elastic.MIB)},
            {"cpu_max": "50000 100000", "memory_max": str(4096 * elastic.MIB), "memory_current": str(4000 * elastic.MIB),
             "pids_max": "100", "pids_current": "94"},
        ])
        self.assertEqual(result, {"cpu": 0.5, "memory_bytes": 96 * elastic.MIB, "pids_available": 6})

    def test_unlimited_cgroup_still_respects_affinity_and_memavailable(self):
        result = elastic.effective_budget([4, 7], 400 * elastic.MIB, [{"cpu_max": "max 100000", "memory_max": "max"}])
        self.assertEqual(result["cpu"], 2)
        self.assertEqual(result["memory_bytes"], 400 * elastic.MIB)
        self.assertIsNone(result["pids_available"])

    def test_missing_cgroup_memory_usage_blocks_admission_until_refresh(self):
        request = {"cpu": 1, "memory_mb": 128}
        for version in ("v1", "v2"):
            with self.subTest(version=version):
                parent = self.root / version
                leaf = parent / "task"
                values = {"/proc/meminfo": "MemAvailable: 16777216 kB"}
                cpu, limit, usage = (("cpu.max", "memory.max", "memory.current") if version == "v2" else
                                     ("cpu.cfs_quota_us", "memory.limit_in_bytes", "memory.usage_in_bytes"))
                for directory, cores, memory in ((parent, 4, 8192), (leaf, 2, 1024)):
                    values[str(directory / cpu)] = str(cores * 100000) + (" 100000" if version == "v2" else "")
                    values[str(directory / limit)] = str(memory * elastic.MIB)
                    if version == "v1":
                        values[str(directory / "cpu.cfs_period_us")] = "100000"
                values[str(parent / usage)] = "0"
                store = self.store(filename=version + ".sqlite3")
                with mock.patch.object(elastic, "cgroup_dirs", return_value=[leaf, parent]), \
                     mock.patch.object(elastic, "text", side_effect=lambda path, default="": values.get(str(path), default)), \
                     mock.patch.object(elastic.os, "sched_getaffinity", return_value=set(range(32))), \
                     mock.patch.object(elastic.os, "stat", return_value=mock.Mock(st_ino=7)), \
                     mock.patch.object(elastic.socket, "gethostname", return_value="worker"), \
                     mock.patch.object(elastic.time, "time", self.clock):
                    for observed_usage, available in ((None, 0), ("900", 124), ("0", 1024)):
                        with self.subTest(usage_mb=observed_usage):
                            if observed_usage is not None:
                                values[str(leaf / usage)] = str(int(observed_usage) * elastic.MIB)
                            probe = elastic.resource_probe()
                            self.assertEqual(probe["cpu"], 2)
                            self.assertEqual(probe["memory_bytes"], available * elastic.MIB)
                            allowed = observed_usage == "0"
                            self.assertEqual(elastic.fits(probe, request, now=self.clock()), allowed)
                            lease = store.acquire("one", probe["identity"], 30, probe)
                            self.assertEqual(lease is not None, allowed)
                            if allowed:
                                self.assertEqual(lease["fence"], 1)
                            else:
                                self.assertEqual(store.states(), {"one": "pending"})
                                self.assertEqual(store.db.execute("SELECT COUNT(*) FROM attempts").fetchone()[0], 0)

    def test_memory_pressure_freshness_and_existing_reservations_gate_admission(self):
        probe, request = sample(self.clock), {"cpu": 1, "memory_mb": 128}
        self.assertTrue(elastic.fits(probe, request, (1, 128 * elastic.MIB, 8), self.clock()))
        self.assertFalse(elastic.fits(probe, request, (1.01, 0, 0), self.clock()))
        self.assertFalse(elastic.fits(probe, request, (0, 769 * elastic.MIB, 0), self.clock()))
        for change in ({"memory_pressure": 10}, {"cpu_pressure": 90}, {"pids_available": 7},
                       {"sampled_at": self.clock() - 31}, {"sampled_at": self.clock() + 1}):
            with self.subTest(change=change):
                self.assertFalse(elastic.fits(dict(probe, **change), request, now=self.clock()))

    def test_fractional_cpu_can_be_used_without_rounding_it_to_zero(self):
        probe = sample(self.clock, cpu=0.5)
        self.assertTrue(elastic.fits(probe, {"cpu": 0.25, "memory_mb": 128}, now=self.clock()))
        self.assertFalse(elastic.fits(probe, {"cpu": 1, "memory_mb": 128}, now=self.clock()))

    def test_cgroup_mount_resolution_includes_ancestors_and_namespace_root(self):
        proc = self.root / "proc"
        (proc / "self").mkdir(parents=True)
        (proc / "self/cgroup").write_text("0::/tenant/job\n")
        (proc / "self/mountinfo").write_text("42 30 0:27 / /sys/fs/cgroup rw - cgroup2 cgroup rw\n")
        base = self.root / "sys/fs/cgroup"
        self.assertEqual(elastic.cgroup_dirs(proc, self.root), [base / "tenant/job", base / "tenant", base])
        (proc / "self/cgroup").write_text("0::/../../outside\n")
        self.assertEqual(elastic.cgroup_dirs(proc, self.root), [base])

    def test_v1_cpu_and_memory_mounts_are_both_resolved(self):
        proc = self.root / "proc"
        (proc / "self").mkdir(parents=True)
        (proc / "self/cgroup").write_text("2:cpu,cpuacct:/jobs/test\n3:memory:/jobs/test\n")
        (proc / "self/mountinfo").write_text(
            "1 0 0:1 /jobs /sys/cpu rw - cgroup cgroup rw,cpu,cpuacct\n"
            "2 0 0:2 /jobs /sys/mem rw - cgroup cgroup rw,memory\n")
        self.assertEqual(elastic.cgroup_dirs(proc, self.root), [self.root / "sys/cpu/test", self.root / "sys/cpu",
                                                               self.root / "sys/mem/test", self.root / "sys/mem"])

    def test_pressure_parser_uses_the_requested_pressure_class(self):
        raw = "some avg10=84.2 avg60=2 total=123\nfull avg10=1.3 avg60=1 total=50\n"
        self.assertEqual(elastic.pressure(raw, "full"), 1.3)
        self.assertEqual(elastic.pressure(raw, "some"), 84.2)

    def test_expired_attempt_cannot_heartbeat_or_publish_after_retry(self):
        store = self.store()
        old = store.acquire("one", "old-node", 10)
        self.clock.advance(10)
        self.assertFalse(store.heartbeat(old["token"], 10))
        self.assertFalse(store.finish(old["token"], "old-output", 0))
        self.assertEqual(len(store.expire()), 1)
        new = store.acquire("one", "new-node", 10)
        self.assertEqual(new["fence"], old["fence"] + 1)
        self.assertNotEqual(new["token"], old["token"])
        self.assertFalse(store.finish(old["token"], "old-output", 0))
        self.assertTrue(store.finish(new["token"], "new-output", 0))
        self.assertEqual(store.db.execute("SELECT result FROM tasks").fetchone()[0], "new-output")

    def test_result_publication_is_idempotent_and_immutable(self):
        store = self.store()
        lease = store.acquire("one", "worker", 10)
        self.assertTrue(store.finish(lease["token"], "first", 0))
        self.clock.advance(100)
        self.assertTrue(store.finish(lease["token"], "first", 0))
        self.assertFalse(store.finish(lease["token"], "different", 0))
        self.assertIsNone(store.acquire("one", "worker", 10))

    def test_heartbeat_extends_only_its_own_unexpired_lease(self):
        store = self.store()
        lease = store.acquire("one", "worker", 10)
        self.clock.advance(9)
        self.assertTrue(store.heartbeat(lease["token"], 10, remote_started=42.0))
        self.assertFalse(store.heartbeat("unknown", 10))
        self.clock.advance(2)
        self.assertEqual(store.expire(), [])
        self.clock.advance(8)
        self.assertEqual(len(store.expire()), 1)
        row = store.db.execute("SELECT started,remote_started FROM attempts").fetchone()
        self.assertEqual(tuple(row), (109.0, 42.0))

    def test_restart_preserves_fences_and_checkpoints(self):
        store = self.store()
        old = store.acquire("one", "old", 10)
        restarted = self.store()
        self.assertEqual(restarted.states(), {"one": "running"})
        self.assertEqual(restarted.reservations("old"), (1, 128 * elastic.MIB + elastic.WORKER_OVERHEAD, 8))
        self.clock.advance(11)
        restarted.expire()
        new = restarted.acquire("one", "new", 10)
        self.assertEqual(new["fence"], 2)
        self.assertFalse(store.finish(old["token"], "stale", 0))

    def test_transactional_admission_prevents_two_controllers_oversubscribing(self):
        value = manifest(("first", []), ("second", []))
        first, second = self.store(value), self.store(value)
        probe = sample(self.clock, cpu=1)
        lease = first.acquire("first", "same-identity", 10, probe)
        self.assertIsNotNone(lease)
        self.assertIsNone(second.acquire("second", "same-identity", 10, probe))
        self.assertTrue(first.finish(lease["token"], "result", 0))
        self.assertIsNotNone(second.acquire("second", "same-identity", 10, probe))

    def test_failed_dependency_blocks_descendant_but_not_independent_work(self):
        value = manifest(("parent", []), ("dependent", ["parent"]), ("independent", []))
        value["tasks"][0]["max_attempts"] = 1
        store = self.store(value)
        lease = store.acquire("parent", "node", 10)
        self.assertTrue(store.finish(lease["token"], "failed-log", 1))
        store.expire()
        self.assertEqual(store.states()["dependent"], "blocked")
        self.assertEqual(store.ready(), ["independent"])

    @staticmethod
    def controller_archive(name, data):
        output = io.BytesIO()
        with tarfile.open(fileobj=output, mode="w", format=tarfile.USTAR_FORMAT) as archive:
            item = tarfile.TarInfo(name)
            item.size = len(data)
            archive.addfile(item, io.BytesIO(data))
        return output.getvalue()

    def controller_input_fixture(self, name):
        state = self.root / name
        state.mkdir()
        source = self.controller_archive("input.go", b"package fixture\n")
        value = manifest(("parent-a", []), ("parent-b", []), ("before", []),
                         ("overflow", ["parent-a", "parent-b"]),
                         ("grandchild", ["child"]), ("child", ["overflow"]), ("after", []))
        value["source"]["digest"] = elastic.digest(source)
        for task in value["tasks"]:
            task["resources"]["file_mb"] = 1  # Independent of the deliberately tiny input budget.
        store = elastic.Store(state / "state.sqlite3", value, self.clock)
        self.stores.append(store)
        results, payloads = {}, {}
        for parent in ("parent-a", "parent-b"):
            payloads[parent] = self.controller_archive(parent + ".txt", parent.encode())
            archive_key = elastic.put_object(state / "objects", payloads[parent])
            result_key = elastic.put_object(state / "objects", elastic.canonical(
                dict(archive_digest=archive_key, result_digest=archive_key, exit_code=0)))
            lease = store.acquire(parent, "fixture", 30)
            self.assertTrue(store.finish(lease["token"], result_key, 0))
            results[parent] = result_key
        store.db.close()
        limit = len(source) + sum(map(len, payloads.values())) - 1
        self.assertLess(len(source), limit)
        self.assertTrue(all(len(payload) <= elastic.MAX_RESULT for payload in payloads.values()))
        args = elastic.argparse.Namespace(state=state, max_running=2, probe_jobs=1, refresh=60,
                                         probe_timeout=1, lease=30, max_seconds=5,
                                         studios=state / "unused-studios.json", workers=state / "unused-workers.json",
                                         remote_root=str(state / "unused-remote"))
        return args, value, source, limit, results

    def run_controller_fixture(self, args, value, source, limit, sessions):
        clock, real_store = self.clock, elastic.Store
        payload = self.controller_archive(".elastic-stdout", b"fixture complete\n")

        class FixtureSession:
            def __init__(self, worker, request, script):
                self.request, self.messages, self.closed = request, [], False
                sessions.append(self)

            def run(self, events):
                events.put((self.request["token"], dict(
                    kind="finished", exit_code=0, result_digest=elastic.digest(payload),
                    archive=elastic.base64.b64encode(payload).decode())))

            def send(self, message):
                self.messages.append(message)

            def close(self):
                self.closed = True

        with mock.patch.object(elastic, "Store", side_effect=lambda file, manifest: real_store(file, manifest, clock)), \
             mock.patch.object(elastic, "MAX_SOURCE", limit), \
             mock.patch.object(elastic, "resource_probe", return_value=sample(clock, cpu=4, memory=4096)), \
             mock.patch.object(elastic, "discover", return_value=({"fixture": object()}, [])), \
             mock.patch.object(elastic, "probe_worker", return_value=sample(clock, cpu=4, memory=4096)), \
             mock.patch.object(elastic.concurrent.futures, "ThreadPoolExecutor", ImmediateExecutor), \
             mock.patch.object(elastic, "Session", FixtureSession), \
             mock.patch.object(elastic.time, "time", clock), \
             mock.patch.object(elastic.time, "monotonic", clock), \
             mock.patch.object(elastic.time, "sleep", side_effect=clock.advance), \
             mock.patch.object(elastic.subprocess, "Popen", side_effect=AssertionError("no fixture subprocess")), \
             mock.patch.object(elastic.subprocess, "run", side_effect=AssertionError("no fixture subprocess")):
            return elastic.run_controller(args, value, source)

    def test_controller_dependency_input_overflow_is_terminal_and_isolates_work_across_restart(self):
        args, value, source, limit, parents = self.controller_input_fixture("overflow")
        sessions = []
        self.assertEqual(self.run_controller_fixture(args, value, source, limit, sessions), 1)
        report = json.loads((args.state / "report.json").read_text())
        expected = {"parent-a": "done", "parent-b": "done", "before": "done", "overflow": "failed",
                    "child": "blocked", "grandchild": "blocked", "after": "done"}
        self.assertEqual(report["states"], expected)
        self.assertEqual([session.request["task"]["id"] for session in sessions], ["before", "after"])
        self.assertEqual(report["task_failures"], {
            "overflow": "combined input byte budget exceeded (%d > %d bytes)" % (limit + 1, limit)})
        self.assertEqual({row["task"] for row in report["attempts"]}, {"parent-a", "parent-b", "before", "after"})
        self.assertEqual(len(report["attempts"]), 4)
        checkpoint = elastic.Store(args.state / "state.sqlite3", value, self.clock)
        self.stores.append(checkpoint)
        self.assertEqual(checkpoint.db.execute("SELECT fence FROM tasks WHERE id='overflow'").fetchone()[0], 0)
        for parent, key in parents.items():
            self.assertEqual(checkpoint.db.execute("SELECT result FROM tasks WHERE id=?", (parent,)).fetchone()[0], key)
        checkpoint.db.close()
        self.assertTrue(list((args.state / "reports").iterdir()))

        # A second controller really reopens SQLite. Terminal input is never read or dispatched again.
        read_bytes = Path.read_bytes

        def reject_completed_input(path):
            if path.parent == args.state / "objects":
                raise AssertionError("terminal task dependency was read again")
            return read_bytes(path)

        resumed_sessions = []
        self.clock.advance(100)
        with mock.patch.object(Path, "read_bytes", autospec=True, side_effect=reject_completed_input):
            self.assertEqual(self.run_controller_fixture(args, value, source, limit, resumed_sessions), 1)
        resumed = json.loads((args.state / "report.json").read_text())
        self.assertEqual(resumed["states"], expected)
        self.assertEqual(resumed["task_failures"], report["task_failures"])
        self.assertEqual(resumed["attempts"], report["attempts"])
        self.assertEqual(resumed_sessions, [])

    def test_controller_dependency_preparation_errors_and_cancellation_propagate(self):
        cases = (("metadata", ValueError, "corrupted dependency metadata"),
                 ("archive", ValueError, "corrupted dependency object"),
                 ("io", OSError, "fixture read failure"),
                 ("cancel", KeyboardInterrupt, "fixture cancellation"))
        for name, error, message in cases:
            with self.subTest(case=name):
                args, value, source, limit, parents = self.controller_input_fixture(name)
                metadata_path = args.state / "objects" / parents["parent-a"]
                if name == "metadata":
                    metadata_path.write_bytes(b"corrupt metadata")
                elif name == "archive":
                    metadata = json.loads(metadata_path.read_bytes())
                    (args.state / "objects" / metadata["archive_digest"]).write_bytes(b"corrupt archive")
                read_bytes = Path.read_bytes

                def read_dependency(path):
                    if name in ("io", "cancel") and path == metadata_path:
                        raise error(message)
                    return read_bytes(path)

                sessions = []
                with mock.patch.object(Path, "read_bytes", autospec=True, side_effect=read_dependency), \
                     self.assertRaisesRegex(error, message):
                    self.run_controller_fixture(args, value, source, limit, sessions)
                self.assertEqual([session.request["task"]["id"] for session in sessions], ["before"])
                self.assertTrue(sessions[0].closed)
                self.assertTrue(any(event["op"] == "cancel" for event in sessions[0].messages))
                checkpoint = elastic.Store(args.state / "state.sqlite3", value, self.clock)
                self.stores.append(checkpoint)
                self.assertEqual(checkpoint.states()["overflow"], "pending")
                self.assertEqual(checkpoint.report()["task_failures"], {})

    def test_pending_input_failure_respects_fences_and_keeps_reason(self):
        value = manifest(("running", []), ("bad", []), ("child", ["bad"]))
        first = self.store(value)
        lease = first.acquire("running", "fixture", 30)
        # Simulate reopening a pre-fix checkpoint that lacks the additive reason table.
        first.db.execute("DROP TABLE task_failures")
        second = self.store(value)
        self.assertFalse(second.fail_pending("running", "must not revoke a lease"))
        self.assertFalse(second.fail_pending("child", "dependencies are not done"))
        self.assertTrue(first.fail_pending("bad", "input too large"))
        self.assertFalse(second.fail_pending("bad", "must not replace the first reason"))
        self.assertTrue(first.finish(lease["token"], "original-result", 0))
        self.assertFalse(second.fail_pending("running", "must not overwrite a completed result"))
        second.expire()
        self.assertEqual(second.states(), {"running": "done", "bad": "failed", "child": "blocked"})
        self.assertEqual(second.report()["task_failures"], {"bad": "input too large"})
        self.assertEqual(second.db.execute("SELECT COUNT(*) FROM attempts").fetchone()[0], 1)
        self.assertEqual(second.db.execute("SELECT fence FROM tasks WHERE id='bad'").fetchone()[0], 0)

    def test_exhausted_retry_budget_is_terminal(self):
        store = self.store()
        for expected in (1, 2):
            lease = store.acquire("one", "node-%d" % expected, 5)
            self.assertEqual(lease["fence"], expected)
            self.clock.advance(5)
            store.expire()
        self.assertEqual(store.states()["one"], "failed")
        self.assertIsNone(store.acquire("one", "node", 10))

    def test_expired_worker_is_quarantined_until_its_remote_lease_can_end(self):
        store = self.store()
        lease = store.acquire("one", "old", 10)
        self.clock.advance(10)
        store.expire()
        self.assertTrue(store.quarantined("old"))
        self.assertIsNone(store.acquire("one", "old", 10))
        probes = {"old": sample(self.clock, "old"), "new": sample(self.clock, "new")}
        self.assertEqual(elastic.select_worker(probes, store.tasks["one"]["resources"], store, self.clock(), elastic.Policy()), "new")
        self.clock.advance(20)
        self.assertFalse(store.quarantined("old"))

    def test_manifest_identity_rejects_changed_argv_source_and_dependencies(self):
        original = manifest(("first", []), ("second", []))
        self.store(original)
        changes = [copy.deepcopy(original) for _ in range(3)]
        changes[0]["tasks"][0]["argv"].append("-race")
        changes[1]["source"]["digest"] = "b" * 64
        changes[2]["tasks"][1]["deps"] = ["first"]
        for value in changes:
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    db = None
                    try:
                        db = elastic.Store(self.root / "state.sqlite3", value, self.clock)
                    finally:
                        if db:
                            db.db.close()

    def test_invalid_dependency_graphs_are_rejected_before_dispatch(self):
        for value in (manifest(("a", ["missing"])), manifest(("a", ["a"])),
                      manifest(("a", ["b"]), ("b", ["a"])), manifest(("a", []), ("a", [])),
                      manifest(("a", []), ("b", ["a", "a"]))):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    elastic.validate_manifest(value)

    def test_large_dependency_chain_uses_no_recursive_walk(self):
        value = manifest(*[("t%d" % i, ["t%d" % (i - 1)] if i else []) for i in range(2000)])
        self.assertEqual(len(elastic.validate_manifest(value)), 2000)

    def test_retry_requires_an_explicit_repeat_safe_promise(self):
        value = manifest()
        del value["tasks"][0]["retry_safe"]
        with self.assertRaises(ValueError):
            elastic.validate_manifest(value)

    def test_new_registered_worker_joins_without_reconstructing_store(self):
        registry, staged = self.root / "studios.json", self.root / "workers.json"
        registry.write_text(json.dumps({"studios": [{"name": "first", "ts_host": "first.tail.example", "secret": "must-not-leak"}]}))
        staged.write_text(json.dumps({"workers": [], "defaults": {"user": "runner", "port": 2222}}))
        old, errors = elastic.discover(registry, staged)
        self.assertFalse(errors)
        store = self.store(manifest(("a", []), ("b", [])))
        first_key = next(iter(old))
        probes = {first_key: sample(self.clock, "first", cpu=1)}
        store.acquire("a", "first", 30)
        self.assertIsNone(elastic.select_worker(probes, store.tasks["b"]["resources"], store, self.clock(), elastic.Policy()))
        registry.write_text(json.dumps({"studios": [{"name": "first", "ts_host": "first.tail.example"},
                                                     {"name": "second", "ts_host": "second.tail.example"}]}))
        new, errors = elastic.discover(registry, staged)
        joined = (set(new) - set(old)).pop()
        probes[joined] = sample(self.clock, "second", cpu=1)
        self.assertEqual(elastic.select_worker(probes, store.tasks["b"]["resources"], store, self.clock(), elastic.Policy()), joined)
        self.assertNotIn("secret", json.dumps([elastic.dataclasses.asdict(w) for w in new.values()]))
        registry.write_text('{"studios": []}')
        self.assertEqual(elastic.discover(registry, staged)[0], {})

    def test_staged_workers_and_registry_defaults_are_merged_without_credentials(self):
        registry, staged = self.root / "studios.json", self.root / "workers.json"
        registry.write_text('{"studios": [{"name":"vps-head"},{"name":"third","ts_host":"ms-third"}]}')
        staged.write_text(json.dumps([{"host": "explicit.example", "user": "runner", "port": 2222, "token": "hidden"},
                                     {"host": "denied.example", "authorized": False}]))
        workers, errors = elastic.discover(registry, staged)
        self.assertIn("head", workers)
        self.assertIn("runner@explicit.example:2222", workers)
        self.assertIn("ms-terminal@ms-third.tail42abc9.ts.net:2222", workers)
        self.assertNotIn("hidden", repr(workers))
        self.assertEqual(errors, [])

    def test_unreadable_registry_revokes_authorization_instead_of_caching_it(self):
        registry, staged = self.root / "studios.json", self.root / "workers.json"
        registry.write_text('{"studios":[{"name":"one"}]}')
        staged.write_text("[]")
        self.assertEqual(len(elastic.discover(registry, staged)[0]), 1)
        registry.write_text("incomplete JSON")
        workers, errors = elastic.discover(registry, staged)
        self.assertEqual(workers, {})
        self.assertEqual(errors[0]["status"], "unreadable")

    def test_duplicate_aliases_share_one_resource_reservation(self):
        store = self.store(manifest(("a", []), ("b", [])))
        store.acquire("a", "same-machine", 10)
        probes = {"alias-1": sample(self.clock, "same-machine", cpu=1), "alias-2": sample(self.clock, "same-machine", cpu=1)}
        self.assertIsNone(elastic.select_worker(probes, store.tasks["b"]["resources"], store, self.clock(), elastic.Policy()))

    def test_loaded_worker_does_not_win_over_idle_eligible_worker(self):
        store = self.store(manifest(("a", []), ("b", [])))
        store.acquire("a", "loaded", 10)
        probes = {"a-loaded": sample(self.clock, "loaded", cpu=4), "z-idle": sample(self.clock, "idle", cpu=2)}
        self.assertEqual(elastic.select_worker(probes, store.tasks["b"]["resources"], store, self.clock(), elastic.Policy()), "z-idle")

    def test_observed_overlap_uses_execution_receipts_not_lease_count(self):
        store = self.store(manifest(("a", []), ("b", []), ("never-started", [])))
        a, b = store.acquire("a", "node-a", 20), store.acquire("b", "node-b", 20)
        store.acquire("never-started", "node-c", 20)
        store.heartbeat(a["token"], 20, remote_started=2000)
        self.clock.advance(2)
        store.heartbeat(b["token"], 20, remote_started=10)
        self.clock.advance(3)
        store.finish(a["token"], "a", 0, remote_ended=2005)
        self.clock.advance(2)
        store.finish(b["token"], "b", 0, remote_ended=15)
        report = store.report()
        self.assertEqual(report["peak_observed_task_overlap"], 2)
        self.assertEqual(report["peak_observed_node_overlap"], 2)
        self.assertEqual(report["observed_task_seconds"], 10)
        self.assertNotIn("token", report["attempts"][0])
        self.assertEqual(report["agent_processes_claimed"], 0)

    def test_touching_intervals_do_not_fabricate_parallelism(self):
        store = self.store(manifest(("a", []), ("b", [])))
        a = store.acquire("a", "node", 20)
        store.heartbeat(a["token"], 20, remote_started=1)
        self.clock.advance(3)
        store.finish(a["token"], "a", 0)
        b = store.acquire("b", "node", 20)
        store.heartbeat(b["token"], 20, remote_started=2)
        self.clock.advance(2)
        store.finish(b["token"], "b", 0)
        self.assertEqual(store.report()["peak_observed_task_overlap"], 1)

    def test_expired_observation_ends_at_last_heartbeat_not_timeout_detection(self):
        store = self.store()
        lease = store.acquire("one", "node", 10)
        store.heartbeat(lease["token"], 10, remote_started=1)
        self.clock.advance(2)
        store.heartbeat(lease["token"], 10)
        self.clock.advance(20)
        store.expire()
        self.assertEqual(store.report()["observed_task_seconds"], 2)

    def test_snapshot_is_reproducible_but_changes_with_content(self):
        (self.root / "a").write_bytes(b"first")
        (self.root / "b").write_bytes(b"second")
        source = {"files": ["b", "a"]}
        first = elastic.snapshot(source, self.root)
        self.assertEqual(first, elastic.snapshot({"files": ["a", "b"]}, self.root))
        (self.root / "a").write_bytes(b"changed")
        self.assertNotEqual(elastic.digest(first), elastic.digest(elastic.snapshot(source, self.root)))
        work = self.root / "work"
        work.mkdir()
        elastic.unpack(first, work)
        self.assertEqual((work / "a").read_bytes(), b"first")

    @unittest.skipIf(sys.platform == "win32", "requires POSIX permission bits")
    def test_worker_result_archive_roundtrips_private_modes_and_content(self):
        cases = (
            ("build/fabric-lab", b"\x00\xffbinary\r\n", 0o755, 0o700),
            ("build/privileged-binary", b"executable", 0o6755, 0o700),
            ("task-build-lab.json", b'{"exit_code": 0}\n', 0o644, 0o600),
            ("privileged-receipt", b"private receipt", 0o6644, 0o600),
        )
        output = io.BytesIO()
        with tarfile.open(fileobj=output, mode="w", format=tarfile.USTAR_FORMAT) as archive:
            for name, data, source_mode, expected_mode in cases:
                target = self.root / name
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(data)
                target.chmod(source_mode)
                elastic.add_result_member(archive, target, name)
        payload = output.getvalue()
        with tarfile.open(fileobj=io.BytesIO(payload), mode="r:") as archive:
            for name, data, source_mode, expected_mode in cases:
                with self.subTest(name=name, stage="archive"):
                    self.assertEqual(archive.getmember(name).mode, expected_mode)
                    self.assertEqual(archive.extractfile(name).read(), data)
        restored = self.root / "restored"
        restored.mkdir()
        elastic.unpack(payload, restored)
        for name, data, source_mode, expected_mode in cases:
            with self.subTest(name=name, stage="unpacked"):
                self.assertEqual((restored / name).stat().st_mode & 0o7777, expected_mode)
                self.assertEqual((restored / name).read_bytes(), data)

    def test_archive_rejects_links_absolute_paths_and_parent_traversal(self):
        for name, kind in (("../escape", tarfile.REGTYPE), ("/absolute", tarfile.REGTYPE), ("link", tarfile.SYMTYPE)):
            out = io.BytesIO()
            with tarfile.open(fileobj=out, mode="w") as archive:
                item = tarfile.TarInfo(name)
                item.type, item.linkname = kind, "../../outside"
                archive.addfile(item)
            with self.subTest(name=name), self.assertRaises(ValueError):
                elastic.unpack(out.getvalue(), self.root)

    def test_content_addressed_publication_is_idempotent_and_detects_corruption(self):
        objects = self.root / "objects"
        key = elastic.put_object(objects, b"result")
        self.assertEqual(elastic.put_object(objects, b"result"), key)
        (objects / key).write_bytes(b"corrupt")
        with self.assertRaises(ValueError):
            elastic.put_object(objects, b"result")

    def test_ssh_payload_uses_posix_argument_quoting_and_existing_credentials(self):
        worker = elastic.Worker("authorized.example", "runner", 2222)
        argv = elastic.command(worker)
        self.assertEqual(argv[0], "ssh")
        self.assertIn("BatchMode=yes", argv)
        self.assertIn("StrictHostKeyChecking=yes", argv)
        self.assertNotIn("-i", argv)
        self.assertEqual(elastic.shlex.split(argv[-1]), ["python3", "-u", "-c", elastic.BOOTSTRAP])
        compile(elastic.BOOTSTRAP, "<bootstrap>", "exec")

    def test_native_command_roundtrips_hostile_argv_without_shell_interpolation(self):
        task = elastic.validate_manifest(manifest())["one"]
        task["argv"] = ["python3", "a b.py", "$(touch unwanted); `id`", "single'quote"]
        wave = "wave-" + "c" * 32
        command = elastic.native_command(task, "a" * 64, "b" * 64, "/tmp/space ' root", wave)
        argv = elastic.shlex.split(command)
        self.assertEqual(argv[:3], ["python3", "/tmp/space ' root/runners/" + "b" * 64, "native-task"])
        payload = argv[argv.index("--task-payload") + 1]
        self.assertEqual(json.loads(elastic.base64.b64decode(payload)), task)
        self.assertNotIn("touch unwanted", command)
        self.assertEqual(argv[argv.index("--source-digest") + 1], "a" * 64)

    def test_native_adapter_rejects_dependencies_unsafe_retries_and_unbounded_arguments(self):
        original = elastic.validate_manifest(manifest())["one"]
        for changes in ({"deps": ["upstream"]}, {"retry_safe": False}, {"argv": ["x", "x" * 33000]}):
            task = dict(original, **changes)
            with self.subTest(changes=list(changes)), self.assertRaises(ValueError):
                elastic.native_command(task, "a" * 64, "b" * 64, "/tmp/root", "wave-" + "c" * 32)
        with self.assertRaises(ValueError):
            elastic.native_command(original, "../../escape", "b" * 64, "/tmp/root", "wave-" + "c" * 32)

    def test_native_waves_stage_exact_bytes_and_isolate_scheduler_checkpoints(self):
        args = elastic.argparse.Namespace(state=self.root / "waves", studios="unused", workers="unused",
                                         remote_root="/tmp/fabric-elastic", probe_timeout=15, probe_jobs=2)
        source, value = b"frozen source archive", manifest()
        value["source"]["digest"] = elastic.digest(source)
        seen = []

        def stage(argv, **kwargs):
            runner, payload = kwargs["input"].split(b"\n", 1)
            request = json.loads(payload)
            self.assertEqual(elastic.base64.b64decode(request["archive"]), source)
            self.assertEqual(elastic.digest(elastic.base64.b64decode(runner)), request["runner_digest"])
            seen.append(request)
            receipt = dict(sample(self.clock), source_digest=request["source_digest"], runner_digest=request["runner_digest"])
            return elastic.subprocess.CompletedProcess(argv, 0, elastic.canonical(receipt))

        workers = {name: elastic.Worker(name) for name in ("registered", "also-registered")}
        with mock.patch.object(elastic, "discover", return_value=(workers, [])), \
             mock.patch.object(elastic, "resource_probe", return_value=sample(self.clock, memory=4096)), \
             mock.patch.object(elastic.subprocess, "run", side_effect=stage), \
             mock.patch("builtins.print"):
            self.assertEqual(elastic.prepare_batch(args, value, source), 0)
            self.assertEqual(elastic.prepare_batch(args, value, source), 0)
        receipts = [json.loads(file.read_text()) for file in args.state.glob("*/staging.json")]
        self.assertEqual(len(receipts), 2)
        self.assertNotEqual(receipts[0]["scheduler_state"], receipts[1]["scheduler_state"])
        for receipt in receipts:
            self.assertEqual(receipt["status"], "ready")
            self.assertEqual(set(receipt["staged"]), set(workers))
            self.assertTrue(all("error" not in item for item in receipt["staged"].values()))
            self.assertEqual(receipt["source_digest"], elastic.digest(source))
            command = elastic.shlex.split(receipt["head_command"].split(" && ", 1)[1])
            self.assertEqual(command[:1], ["env"])
            self.assertEqual(command[1], "MSCOMPUTE_STATE_DIR=" + receipt["scheduler_state"])
            self.assertEqual(command[2:5], ["msc", "rs", "batch"])
            self.assertEqual(command[command.index("--transport") + 1], "ssh")
            self.assertEqual(command[command.index("--timeout") + 1], "780")
            task_line = Path(receipt["tasks_file"]).read_text().strip()
            self.assertIn(receipt["runner_digest"], task_line)
        self.assertEqual(len(seen), 4)

    def test_native_partial_staging_retains_all_diagnostics_without_runnable_wave(self):
        args = elastic.argparse.Namespace(state=self.root / "waves", studios="unused", workers="unused",
                                         remote_root="/tmp/fabric-elastic", probe_timeout=15, probe_jobs=2)
        source, value = b"frozen source archive", manifest()
        value["source"]["digest"] = elastic.digest(source)
        workers = {name: elastic.Worker(name) for name in ("ready", "timeout", "ssh-failure")}
        diagnostics = [{"registry": "fixture", "status": "invalid_entry"}]
        seen = []

        def stage(argv, **kwargs):
            seen.append(argv[0])
            if argv[0] == "timeout":
                raise elastic.subprocess.TimeoutExpired(argv, kwargs["timeout"])
            if argv[0] == "ssh-failure":
                return elastic.subprocess.CompletedProcess(argv, 255, b"")
            request = json.loads(kwargs["input"].split(b"\n", 1)[1])
            receipt = dict(sample(self.clock), source_digest=request["source_digest"],
                           runner_digest=request["runner_digest"])
            return elastic.subprocess.CompletedProcess(argv, 0, elastic.canonical(receipt))

        with mock.patch.object(elastic, "discover", return_value=(workers, diagnostics)), \
             mock.patch.object(elastic, "resource_probe", return_value=sample(self.clock, memory=4096)), \
             mock.patch.object(elastic, "command", side_effect=lambda worker: [worker.host]), \
             mock.patch.object(elastic.subprocess, "run", side_effect=stage), \
             mock.patch.object(elastic.concurrent.futures, "ThreadPoolExecutor", ImmediateExecutor), \
             mock.patch("builtins.print") as printed:
            self.assertEqual(elastic.prepare_batch(args, value, source), 1)
        self.assertCountEqual(seen, workers)
        receipts = list(args.state.glob("*/staging.json"))
        self.assertEqual(len(receipts), 1)
        receipt = json.loads(receipts[0].read_text())
        self.assertEqual(json.loads(printed.call_args.args[0]), receipt)
        self.assertEqual(receipt["status"], "blocked")
        self.assertEqual(receipt["blocked_reason"], "staging_incomplete")
        self.assertEqual(receipt["registry_diagnostics"], diagnostics)
        self.assertEqual(set(receipt["staged"]), set(workers))
        self.assertEqual(receipt["staged"]["ready"]["source_digest"], elastic.digest(source))
        self.assertEqual(receipt["staged"]["ready"]["runner_digest"], receipt["runner_digest"])
        self.assertEqual(receipt["staged"]["timeout"], {"error": "TimeoutExpired"})
        self.assertEqual(receipt["staged"]["ssh-failure"], {"error": "stage_exit_255"})
        for field in ("tasks_file", "head_command", "scheduler_state"):
            self.assertNotIn(field, receipt)
        self.assertEqual({entry.name for entry in receipts[0].parent.iterdir()}, {"staging.json"})

    def native_export_fixture(self, exit_code=0):
        value = manifest()
        value["tasks"][0]["max_attempts"] = 1  # Native scheduler owns retries.
        store = self.store(value)
        output = io.BytesIO()
        binary = b"\x00\xff\x80\r\n\x1a" * 80
        with tarfile.open(fileobj=output, mode="w") as archive:
            for name, data in (("build/network-harness", binary), (".elastic-stdout", b"bounded log\n")):
                item = tarfile.TarInfo(name)
                item.size = len(data)
                archive.addfile(item, io.BytesIO(data))
        archive = output.getvalue()
        archive_key = elastic.put_object(self.root / "objects", archive)
        result = elastic.canonical(dict(archive_digest=archive_key, result_digest=archive_key,
                                        exit_code=exit_code, remote_started=2000.25, remote_ended=2002.75))
        result_key = elastic.put_object(self.root / "objects", result)
        lease = store.acquire("one", "actual-node", 10)
        store.heartbeat(lease["token"], 10, remote_started=2000.25)
        self.clock.advance(3)
        store.finish(lease["token"], result_key, exit_code, remote_ended=2002.75)
        report = elastic.canonical(store.report()) + b"\n"
        (self.root / "report.json").write_bytes(report)
        return "wave-" + "c" * 32, report, result_key, archive_key, archive, binary

    def test_native_bundle_roundtrips_binary_and_raw_execution_intervals_without_private_inputs(self):
        wave, report, result_key, archive_key, archive, binary = self.native_export_fixture()
        (self.root / "inputs").mkdir()
        (self.root / "inputs" / ("a" * 64)).write_bytes(b"private source input")
        (self.root / "worker.json").write_bytes(b"private worker configuration")
        (self.root / "private-workdir").mkdir()
        (self.root / "private-workdir" / "secret").write_bytes(b"private work file")
        elastic.put_object(self.root / "objects", b"unreferenced private object")
        prefix = "artifacts/reality/native/" + wave + "/one/"
        payload = elastic.native_bundle(self.root, wave, "one")
        files = json.loads(payload)
        self.assertEqual(set(files), {prefix + "report.json", prefix + "objects/" + result_key,
                                      prefix + "objects/" + archive_key})
        self.assertEqual(elastic.base64.b64decode(files[prefix + "report.json"]), report)
        recovered = elastic.base64.b64decode(files[prefix + "objects/" + archive_key], validate=True)
        self.assertEqual(recovered, archive)
        with tarfile.open(fileobj=io.BytesIO(recovered), mode="r:") as tar:
            self.assertEqual(tar.extractfile("build/network-harness").read(), binary)
        attempt = json.loads(report)["attempts"][0]
        self.assertEqual((attempt["remote_started"], attempt["remote_ended"]), (2000.25, 2002.75))
        self.assertEqual(payload, elastic.native_bundle(self.root, wave, "one"))
        self.assertLessEqual(len(payload), elastic.MAX_NATIVE_BUNDLE)

    def test_native_bundle_preserves_failed_task_results_and_rejects_corrupt_objects(self):
        wave, report, result_key, archive_key, archive, binary = self.native_export_fixture(exit_code=1)
        files = json.loads(elastic.native_bundle(self.root, wave, "one"))
        self.assertTrue(any(name.endswith("/objects/" + archive_key) for name in files))
        self.assertEqual(json.loads(report)["states"], {"one": "failed"})
        (self.root / "objects" / archive_key).write_bytes(b"corrupted binary")
        with self.assertRaises(ValueError):
            elastic.native_bundle(self.root, wave, "one")

    def test_native_bundle_rejects_path_injection_and_oversized_export(self):
        wave, report, result_key, archive_key, archive, binary = self.native_export_fixture()
        for bad_wave, task in (("../outside", "one"), (wave, "../outside")):
            with self.subTest(wave=bad_wave, task=task), self.assertRaises(ValueError):
                elastic.native_bundle(self.root, bad_wave, task)
        bad = json.loads(report)
        bad["attempts"][0]["result"] = "../../inputs/private"
        (self.root / "report.json").write_bytes(elastic.canonical(bad))
        with self.assertRaises(ValueError):
            elastic.native_bundle(self.root, wave, "one")
        (self.root / "report.json").write_bytes(report)
        with mock.patch.object(elastic, "MAX_NATIVE_BUNDLE", 32), self.assertRaises(ValueError):
            elastic.native_bundle(self.root, wave, "one")
        with mock.patch.object(elastic, "MAX_RESULT", 128), self.assertRaises(ValueError):
            elastic.native_bundle(self.root, wave, "one")
        (self.root / "report.json").write_bytes(b" " * (elastic.MIB + 1))
        with self.assertRaises(ValueError):
            elastic.native_bundle(self.root, wave, "one")

    def test_native_bundle_rejects_symlink_to_private_file(self):
        wave, report, result_key, archive_key, archive, binary = self.native_export_fixture()
        target = self.root / "objects" / archive_key
        private = self.root / "private-archive"
        private.write_bytes(archive)
        target.unlink()
        try:
            target.symlink_to(private)
        except (OSError, NotImplementedError):
            self.skipTest("symlink creation unavailable")
        with self.assertRaises(ValueError):
            elastic.native_bundle(self.root, wave, "one")

    def test_native_stdout_frame_survives_native_scheduler_json_wrapping(self):
        wave, report, result_key, archive_key, archive, binary = self.native_export_fixture()
        source = b"separate frozen source"
        remote = self.root / "native-worker"
        elastic.put_object(remote / "inputs", source)
        args = elastic.argparse.Namespace(wave=wave, remote_root=str(remote), source_digest=elastic.digest(source),
                                         runner_digest=elastic.digest(Path(elastic.__file__).read_bytes()),
                                         task_payload=elastic.base64.b64encode(elastic.canonical(manifest()["tasks"][0])).decode())

        def controller(config, manifest_value, archive_value):
            self.assertEqual(archive_value, source)
            (config.state / "report.json").write_bytes(report)
            for key in (result_key, archive_key):
                elastic.put_object(config.state / "objects", (self.root / "objects" / key).read_bytes())
            return 0

        stdout = io.StringIO()
        with mock.patch.object(elastic, "resource_probe", return_value=sample(elastic.time.time, memory=4096)), \
             mock.patch.object(elastic, "run_controller", side_effect=controller), \
             elastic.contextlib.redirect_stdout(stdout):
            self.assertEqual(elastic.native_task(args), 0)
        wrapped = json.dumps({"output": stdout.getvalue()})
        output = json.loads(wrapped)["output"]
        receipt, frame = output.split("REALITY_BUNDLE_BEGIN\n")
        payload, trailing = frame.split("\nREALITY_BUNDLE_END\n")
        self.assertEqual(trailing, "")
        self.assertEqual(json.loads(receipt)["bundle_digest"], elastic.digest(payload.encode("ascii")))
        self.assertEqual(json.loads(receipt)["bundle_bytes"], len(payload))
        files = json.loads(payload)
        prefix = "artifacts/reality/native/" + wave + "/one/"
        self.assertEqual(elastic.base64.b64decode(files[prefix + "objects/" + archive_key]), archive)

    def test_report_keeps_all_probe_records_in_sqlite_without_expanding_every_sample(self):
        store = self.store()
        for at in range(100):
            store.db.execute("INSERT INTO samples VALUES(?,?,?)", (at, "node", json.dumps(sample(self.clock))))
        report = store.report()
        self.assertEqual(report["sample_count"], 100)
        self.assertEqual(len(report["samples"]), 1)
        self.assertEqual(report["samples"][0]["at"], 99)

    def test_nonfinite_resources_and_non_array_argv_are_rejected(self):
        for field, value in (("cpu", float("nan")), ("cpu", -1), ("memory_mb", 0), ("memory_mb", True)):
            bad = manifest()
            bad["tasks"][0]["resources"][field] = value
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                elastic.validate_manifest(bad)
        bad = manifest()
        bad["tasks"][0]["argv"] = "echo $(unwanted)"
        with self.assertRaises(ValueError):
            elastic.validate_manifest(bad)


if __name__ == "__main__":
    unittest.main()
