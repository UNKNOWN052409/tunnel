#!/usr/bin/env python3
"""Fresh full64 chunk-budget cohort; no resume, old receipt fallback, or runtime builds.

Run on authorized Linux HEAD from the frozen source snapshot:
  python3 tools/reality/cohort_current.py run --build-receipt FILE \
    --race-receipt FILE --binary FILE --pki FILE --snapshot DIRECTORY \
    --out FRESH_DIRECTORY --amendment FRESH_JSON

All relative paths are checkout-relative. Out must be below artifacts/reality;
amendment must be below reality. Neither destination may already exist.
Snapshot must contain every network.source_inventory file plus the paths in
compare.CURRENT_SNAPSHOT_EXTRA, with byte-identical checkout-relative paths.

Receipt convention (actual operator/native execution receipts, not templates):
* Build: schema_version=1, mode=build-lab, hostname, started_at, ended_at,
  source_receipt {relative POSIX path: SHA256}, results [{command: argv,
  code: 0, stdout: text, stderr: text}], binary.sha256, pki_helper.sha256.
  Successful Go build argv must end in ./cmd/fabric-lab and ./tools/reality/pki.go.
* Race: schema_version=1, mode=lab, hostname, started_at, ended_at,
  source_receipt, results. Exactly one lab race invocation, for example actual
  argv: go test -race -p 2 -count=1 -timeout=180s ./internal/realitylab ./cmd/fabric-lab. No selectors,
  duplicate count/race flags, cached output, compile-only checks, or failures.
* Both source maps must cover all measured Go files AND go.mod. The measured
  harness is separately bound to the snapshot. The PKI output hash is required;
  the historical native receipt lacking this hash is insufficient for wave11.

Preflight reads and verifies receipts, binaries, source and frozen snapshot,
including actual ClientConfig request15, setup0/inherits-request, body180 defaults.
Only after those checks does run exclusively register a fresh timing amendment
and receipt copies. Receipts are trusted provenance, not build authenticity.
Original task generation, validation, cleanup, dataset and winner rules are used
unchanged. A failed entry is retained and never automatically re-executed.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
import unittest

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[2]
BASE = ROOT / "reality/preregistered-architectures.json"
BASE_SHA256 = "85ff1ef8fde21538e6a9eebe0e1beabf7a610786d09b1a3b91aa9ad2047e9521"
PHASES = ["network", "baseline", "recovery"]


def need(condition, message):
    if not condition:
        raise ValueError(message)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


def path_arg(value, root=ROOT):
    path = Path(value)
    if not path.is_absolute():
        path = root / path
    need(".." not in path.parts, "parent traversal is not accepted: " + str(path))
    for part in (path, *path.parents):
        need(not part.is_symlink(), "linked input/output path: " + str(part))
    return path


def regular_bytes(path, limit=32 << 20):
    path = path_arg(path)
    info = path.lstat()
    need(stat.S_ISREG(info.st_mode) and 0 < info.st_size <= limit, "missing/nonregular/oversized input: " + str(path))
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    need(len(raw) == info.st_size, "input size changed while reading: " + str(path))
    return raw


def json_bytes(raw):
    def pairs(items):
        value = {}
        for key, item in items:
            need(key not in value, "duplicate JSON key: " + key)
            value[key] = item
        return value
    def bad_number(value):
        raise ValueError("nonfinite JSON number: " + value)
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=pairs, parse_constant=bad_number)
    need(isinstance(value, dict), "receipt must be a JSON object")
    return value


def fresh_destination(value, parent):
    path = path_arg(value)
    need(path != parent and path.is_relative_to(parent), "fresh destination must be below " + str(parent))
    need(not path.exists(), "fresh destination already exists: " + str(path))
    return path


def write_new(path, raw, mode=0o600):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), mode)
    with os.fdopen(fd, "wb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    os.chmod(path, mode)


def lab_race_command(receipt):
    matches = []
    packages = {"./internal/realitylab", "github.com/fabric/fabric-runtime/internal/realitylab"}
    for item in receipt.get("results", []):
        argv = item.get("command") if isinstance(item, dict) else None
        if (isinstance(argv, list) and len(argv) >= 5 and all(isinstance(a, str) and a for a in argv)
                and Path(argv[0]).name in ("go", "go.exe") and argv[1] == "test"
                and any(a in packages for a in argv[2:])):
            matches.append(item)
    need(len(matches) == 1, "one complete lab race invocation is required")
    item = matches[0]
    argv = item["command"]
    need(type(item.get("code")) is int and item["code"] == 0, "lab race invocation failed")
    race, count, package, timeout, jobs, cli_package = 0, 0, 0, 0, 0, 0
    index = 2
    while index < len(argv):
        arg = argv[index]
        if arg in packages:
            package += 1
        elif arg in ("./cmd/fabric-lab", "github.com/fabric/fabric-runtime/cmd/fabric-lab"):
            cli_package += 1
        elif arg == "-p" or re.fullmatch(r"-p(?:=)?[1-9][0-9]*", arg):
            value = argv[index + 1] if arg == "-p" and index + 1 < len(argv) else arg[2:].lstrip("=")
            need(value.isdigit() and 1 <= int(value) <= 50, "safe race build parallelism required")
            jobs += 1
            if arg == "-p":
                index += 1
        elif arg == "-race":
            race += 1
        elif arg == "-count=1":
            count += 1
        elif arg == "-count" and argv[index + 1:index + 2] == ["1"]:
            count += 1
            index += 1
        elif arg == "-v":
            pass
        elif arg == "-timeout" or arg.startswith("-timeout="):
            value = argv[index + 1] if arg == "-timeout" and index + 1 < len(argv) else arg.partition("=")[2]
            need(re.fullmatch(r"[1-9][0-9]*(?:s|m|h)", value) is not None, "bounded race timeout missing/invalid")
            timeout += 1
            if arg == "-timeout":
                index += 1
        else:
            raise ValueError("unfiltered uncached race receipt contains unsupported flag/package: " + arg)
        index += 1
    need((race, count, package) == (1, 1, 1) and timeout <= 1 and jobs <= 1 and cli_package <= 1, "race/cache/package flags are missing or duplicated")
    return argv


def native_receipts(comparator, build, race, inventory, binary_sha, pki_sha):
    for value, mode in ((build, "build-lab"), (race, "lab")):
        need(type(value.get("schema_version")) is int and value["schema_version"] == 1 and
             value.get("mode") == mode and isinstance(value.get("hostname"), str) and value["hostname"],
             "current driver requires native " + mode + " execution receipt")
        need(type(value.get("exit_code")) is int and value["exit_code"] == 0 and not value.get("exception") and
             isinstance(value.get("results"), list) and value["results"] and
             all(isinstance(r, dict) and type(r.get("code")) is int and r["code"] == 0 for r in value["results"]),
             "native receipt contains a failed/incomplete command")
        start = comparator._receipt_timestamp(value.get("started_at"))
        end = comparator._receipt_timestamp(value.get("ended_at"))
        need(start <= end <= dt.datetime.now(dt.timezone.utc), "receipt timestamps missing, reversed or in future")
        sources = value.get("source_receipt")
        need(isinstance(sources, dict), "receipt source map missing")
        for entry in inventory["files"]:
            if entry["path"] != "tools/reality/network.py":
                need(sources.get(entry["path"]) == entry["sha256"], "build/race frozen source mismatch: " + entry["path"])
    need(isinstance(build.get("pki_helper"), dict) and build["pki_helper"].get("sha256") == pki_sha,
         "native build must record the actual pki_helper.sha256")
    comparator.receipt_ok(build, {"executable_sha256": binary_sha, "pki_helper_sha256": pki_sha}, inventory)
    for target in ("./cmd/fabric-lab", "./tools/reality/pki.go"):
        builds = [r for r in build["results"] if isinstance(r, dict) and isinstance(r.get("command"), list)
                  and len(r["command"]) >= 3 and Path(r["command"][0]).name in ("go", "go.exe")
                  and r["command"][1] == "build" and r["command"][-1] == target and type(r.get("code")) is int and r["code"] == 0]
        need(len(builds) == 1, "one successful native Go build required for " + target)
        need(not any(a.split("=", 1)[0] in ("-overlay", "-modfile", "-toolexec") for a in builds[0]["command"]),
             "alternate build inputs are outside the frozen source contract")
    command = lab_race_command(race)
    comparator.security_ok(race, inventory)
    return command


def source_snapshot(network, comparator, snapshot):
    need(snapshot.is_dir(), "frozen snapshot directory missing")
    inventory = network.source_inventory(ROOT)
    by_path = {entry["path"]: entry for entry in inventory["files"]}
    names = sorted(set(by_path) | set(comparator.CURRENT_SNAPSHOT_EXTRA))
    files = []
    for name in names:
        raw = regular_bytes(ROOT / name, 8 << 20)
        entry = {"path": name, "bytes": len(raw), "sha256": digest(raw)}
        need(name not in by_path or entry == by_path[name], "source changed during inventory: " + name)
        need(regular_bytes(snapshot / name, 8 << 20) == raw, "frozen snapshot differs from current source: " + name)
        files.append(entry)
    defaults = comparator.compiled_client_timeout_defaults(inventory)
    need(defaults["SetupTimeout"]["configured_zero_seconds"] == 0 and
         defaults["SetupTimeout"]["effective_default_seconds"] == 15 and
         defaults["RequestTimeout"]["seconds"] == 15 and defaults["BodyTimeout"]["seconds"] == 180 and
          defaults["ChunkTimeout"]["seconds"] == 15 and defaults["ChunkTimeoutCLI"]["seconds"] == 15,
         "unsupported actual ClientConfig setup/data defaults")
    return inventory, {"path": str(snapshot), "files": files, "sha256": digest(canonical(files))}, defaults


def preflight(args, network, comparator):
    paths = {name: path_arg(getattr(args, name)) for name in ("build_receipt", "race_receipt", "binary", "pki", "snapshot")}
    out = fresh_destination(args.out, ROOT / "artifacts/reality")
    amendment = fresh_destination(args.amendment, ROOT / "reality")
    need(not out.is_relative_to(paths["snapshot"]) and not amendment.is_relative_to(paths["snapshot"]), "outputs may not modify the frozen snapshot")
    base_raw = regular_bytes(BASE)
    need(digest(base_raw) == BASE_SHA256, "base architecture preregistration changed")
    comparator.preregistration(json_bytes(base_raw))
    need(network.DATASET_BYTES == comparator.SIZE == 33_554_432 and network.DATASET_SEED == comparator.SEED == 20261207,
         "dataset or seed contract changed")
    need(network.client_timeout_spec("timeout", 15) == {"request_timeout": "1s", "setup_timeout": "15s", "chunk_timeout": "15s"} and
         all(network.client_timeout_spec(control, 15) == {"request_timeout": "15s", "chunk_timeout": "15s"} for control in (None, "drop", "checkpoint", "resume")),
         "harness lacks the explicit independent discovery/data timeout contract")
    inventory, snapshot, defaults = source_snapshot(network, comparator, paths["snapshot"])
    build_raw, race_raw = (regular_bytes(paths[name]) for name in ("build_receipt", "race_receipt"))
    binary_raw, pki_raw = (regular_bytes(paths[name], network.MAX_BINARY) for name in ("binary", "pki"))
    need(all(os.access(paths[name], os.X_OK) for name in ("binary", "pki")), "prebuilt lab/helper must be executable")
    build, race = json_bytes(build_raw), json_bytes(race_raw)
    command = native_receipts(comparator, build, race, inventory, digest(binary_raw), digest(pki_raw))
    return {"paths": paths, "out": out, "amendment_path": amendment, "base_raw": base_raw,
            "build_raw": build_raw, "race_raw": race_raw, "binary_raw": binary_raw, "pki_raw": pki_raw,
            "inventory": inventory, "snapshot": snapshot, "defaults": defaults, "race_command": command}


def construct_amendment(bundle, comparator):
    source = bundle["inventory"]
    files = {f["path"]: f for f in bundle["snapshot"]["files"]}
    compiled = sorted((f for f in source["files"] if f["path"] not in ("go.mod", "tools/reality/network.py")), key=lambda f: f["path"])
    race_sha = digest(bundle["race_raw"])
    return {"schema_version": 1, "kind": "fabric-architecture-timing-amendment",
        "amendment_id": comparator.CURRENT_AMENDMENT_ID,
        "registered_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z"),
        "base_preregistration_sha256": BASE_SHA256, "decision_rules": comparator.RULES,
        "cohort": {"phases": list(PHASES), "natural_and_baseline_tasks": 60, "recovery_tasks": 4,
                   "replicates_per_condition": 5, "dataset_bytes": comparator.SIZE, "seed": comparator.SEED},
        "timing": dict(comparator.CURRENT_TIMING), "compiled_client_defaults": bundle["defaults"],
        "snapshot": bundle["snapshot"],
        "security": {"race_receipt_sha256": race_sha, "command": bundle["race_command"],
                     "required_result": "uncached unfiltered Go race run; internal/realitylab including deadline properties passed"},
        "pins": {"base_preregistration_sha256": BASE_SHA256, "source_inventory_sha256": source["sha256"],
                 "binary_source_files": compiled, "binary_source_sha256": digest(canonical(compiled)),
                 "executable_sha256": digest(bundle["binary_raw"]), "pki_helper_sha256": digest(bundle["pki_raw"]),
                 "build_receipt_sha256": digest(bundle["build_raw"]), "security_receipt_sha256": race_sha,
                 "driver_sha256": files["tools/reality/network.py"]["sha256"],
                 "comparator_sha256": files["tools/reality/compare.py"]["sha256"],
                 "cohort_driver_sha256": files["tools/reality/cohort.py"]["sha256"],
                 "current_cohort_driver_sha256": files["tools/reality/cohort_current.py"]["sha256"],
                 "decision_rules_sha256": digest(canonical(comparator.RULES)), "snapshot_sha256": bundle["snapshot"]["sha256"]},
        "network_scope": dict(comparator.CURRENT_NETWORK_SCOPE),
        "previous_failed_cohort": {"mutable": False, "reused": False}}


def assert_frozen(bundle):
    for entry in bundle["snapshot"]["files"]:
        for root in (ROOT, bundle["paths"]["snapshot"]):
            raw = regular_bytes(root / entry["path"], 8 << 20)
            need(len(raw) == entry["bytes"] and digest(raw) == entry["sha256"], "frozen input changed: " + entry["path"])


def register(bundle, comparator):
    assert_frozen(bundle)
    out, path = bundle["out"], bundle["amendment_path"]
    fresh_destination(out, ROOT / "artifacts/reality")
    fresh_destination(path, ROOT / "reality")
    amendment = construct_amendment(bundle, comparator)
    comparator._current_amendment_ok(amendment, {"source": bundle["inventory"]}, BASE_SHA256)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.mkdir(mode=0o700)
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = canonical(amendment) + b"\n"
    # This is the first registration, after all real receipt/hash checks; never
    # read/reuse an older amendment or silently register an approval placeholder.
    write_new(path, raw)
    write_new(out / "timing-amendment.json", raw)
    for name, data in (("build-receipt.json", bundle["build_raw"]), ("race-receipt.json", bundle["race_raw"]),
                       ("base-preregistration.json", bundle["base_raw"]), ("source-inventory.json", canonical(bundle["inventory"]) + b"\n")):
        write_new(out / name, data)
    private = out / ".private" / "registered-inputs"
    private.mkdir(parents=True, mode=0o700)
    write_new(private / "fabric-lab", bundle["binary_raw"], 0o700)
    write_new(private / "pki", bundle["pki_raw"], 0o700)
    return amendment, digest(raw), private


def experiment_args(args, bundle, private, network, comparator):
    result = network.parser().parse_args([])
    result.source_root, result.out = str(ROOT), str(bundle["out"])
    result.binary, result.pki_helper = str(private / "fabric-lab"), str(private / "pki")
    result.resume = False
    result.studios, result.workers = str(path_arg(args.studios)), str(path_arg(args.workers))
    result.ssh, result.known_hosts = "ssh", str(path_arg(args.known_hosts)) if args.known_hosts else None
    result.origins, result.phases, result.data_transport = 2, list(PHASES), "ssh-forward"
    result.probe_concurrency, result.refresh_seconds, result.port_base = 4, 30, 24000
    result.request_timeout_seconds, result.run_timeout_seconds, result.chunk_timeout_seconds = 15, 180, 15
    result.deadline_seconds = comparator.CURRENT_TIMING["experiment_wall_deadline_seconds"]
    return result


def fresh_experiment(network, netargs, bundle, amendment, checksum):
    # No module globals, historical helpers, task order, or gate functions are
    # monkey-patched. Only the new process's explicit experiment inputs are bound.
    class BoundExperiment(network.Experiment):
        def initialize(self):
            assert_frozen(bundle)
            self.report["timing_amendment"] = amendment
            self.report["timing_amendment_sha256"] = checksum
            super().initialize()

        def register_plan(self):
            pins = amendment["pins"]
            inputs = self.report["inputs"]
            need(inputs["source_sha256"] == pins["source_inventory_sha256"] and
                 inputs["executable_sha256"] == pins["executable_sha256"] and
                 inputs["pki_helper_sha256"] == pins["pki_helper_sha256"], "experiment inputs differ from registration")
            inputs.update({"timing_policy": amendment["timing"], "timing_amendment_sha256": checksum,
                "build_receipt_sha256": pins["build_receipt_sha256"], "security_receipt_sha256": pins["security_receipt_sha256"],
                "snapshot_sha256": pins["snapshot_sha256"], "decision_rules_sha256": pins["decision_rules_sha256"]})
            self.state["input_fingerprint"] = network.sha(network.canonical(inputs))
            super().register_plan()

    return BoundExperiment(netargs)


def task_counts(report):
    entries = report.get("results", [])
    return {"attempts": len(entries), "passed_tasks": sum(e.get("passed") is True for e in entries),
            "failed_tasks": sum(e.get("passed") is False for e in entries),
            "unclassified_tasks": sum(type(e.get("passed")) is not bool for e in entries),
            "failed_attempts": len(report.get("failed_attempts", []))}


def run_cohort(args):
    import compare as comparator
    import network

    bundle = preflight(args, network, comparator)
    amendment, checksum, private = register(bundle, comparator)
    netargs = experiment_args(args, bundle, private, network, comparator)
    experiment = fresh_experiment(network, netargs, bundle, amendment, checksum)
    status = experiment.execute()
    out = bundle["out"]
    decision = comparator.compare(out / "report.json", out / "base-preregistration.json",
        security_report=out / "race-receipt.json", build_receipt=out / "build-receipt.json", timing_amendment=out / "timing-amendment.json")
    network.atomic_json(out / "decision.json", decision)
    print(json.dumps({"event": "wave11_cohort_finished", "report": str(out / "report.json"), "decision": str(out / "decision.json"),
        "timing_amendment_sha256": checksum, "status": experiment.report.get("status"), "decision_status": decision.get("status"),
        **task_counts(experiment.report), "missing_task_ids": experiment.report.get("missing_completed_task_ids", []),
        "gates": decision.get("gates"), "errors": decision.get("errors")}, sort_keys=True))
    return 0 if status == 0 and decision.get("status") in ("eligible", "no_winner") else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("self-test", help="focused offline driver/comparator tests only; no lab run")
    run = sub.add_parser("run", help="verify actual pins, register a fresh amendment, then execute the original full cohort")
    for option in ("build-receipt", "race-receipt", "binary", "pki", "snapshot", "out", "amendment"):
        run.add_argument("--" + option, required=True)
    run.add_argument("--studios", default="/root/mscompute/gradio-terminal/studios.json")
    run.add_argument("--workers", default=".reality-input/authorized-workers.json")
    run.add_argument("--known-hosts")
    args = parser.parse_args(argv)
    if args.action == "self-test":
        import test_cohort_current
        import test_compare
        suite = unittest.TestSuite(unittest.defaultTestLoader.loadTestsFromModule(module) for module in (test_cohort_current, test_compare))
        result = unittest.TextTestRunner(verbosity=2).run(suite)
        return 0 if result.wasSuccessful() else 1
    need(sys.platform.startswith("linux"), "run on authorized Linux HEAD through ms-offload")
    return run_cohort(args)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, RuntimeError, KeyError, TypeError) as exc:
        print(json.dumps({"event": "wave11_cohort_error", "error": str(exc)}, sort_keys=True), file=sys.stderr)
        sys.exit(1)
