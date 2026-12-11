"""Redacted authorized HEAD inventory and interrupted-validation process check."""
import concurrent.futures
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import time

import elastic

started = time.monotonic()
workers, diagnostics = elastic.discover(elastic.DEFAULT_STUDIOS, elastic.DEFAULT_WORKERS)
script = Path(elastic.__file__).read_text()
helper = '''
_original_probe = resource_probe

def resource_probe():
    value = _original_probe()
    matches = []
    for proc in Path("/proc").iterdir():
        if not proc.name.isdigit():
            continue
        try:
            argv = (proc / "cmdline").read_bytes().split(b"\\0")
            args = [item.decode(errors="replace") for item in argv if item]
            is_h2 = any(item.endswith("/continuation_mutations.py") for item in args) and "h2" in args
            is_go = bool(args) and args[0].endswith("/go") and "test" in args and "./internal/realitylab" in args
            if is_h2 or is_go:
                matches.append({"pid": int(proc.name), "kind": "H2_runner" if is_h2 else "realitylab_go_test"})
        except (OSError, ValueError):
            continue
    value["validation_processes"] = matches
    return value

'''
if script.count("def worker_main():") != 1:
    raise ValueError("worker entry point binding changed")
probe_script = script.replace("def worker_main():", helper + "def worker_main():").encode()
head = elastic.resource_probe()
jobs = max(1, min(len(workers), 128, max(1, head["memory_bytes"] // elastic.WORKER_OVERHEAD)))
with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
    results = list(pool.map(lambda worker: elastic.probe_worker(worker, probe_script, 15), workers.values()))
unique = {}
errors = {}
for sample in results:
    if sample.get("error"):
        error = sample["error"]
        errors[error] = errors.get(error, 0) + 1
    elif sample.get("identity"):
        unique[sample["identity"]] = sample
msc = shutil.which("msc")
status = subprocess.run([msc, "rs", "status", "--json"], capture_output=True, text=True, timeout=20) if msc else None
report = {"schema_version": 1, "kind": "redacted_authorized_head_inventory", "unix_time": time.time(),
          "registered": len(workers), "probe_jobs": jobs, "probed": len(results), "distinct_live_identities": len(unique),
          "effective_cpu_capacity_sum": sum(s["cpu"] for s in unique.values()),
          "available_memory_bytes_sum": sum(s["memory_bytes"] for s in unique.values()),
          "errors": errors, "registry_diagnostic_count": len(diagnostics),
          "interrupted_validation_processes": [p for s in unique.values() for p in s.get("validation_processes", [])],
          "msc_available": bool(msc), "msc_status_exit": status.returncode if status else None,
          "msc_status_stdout_bytes": len(status.stdout.encode()) if status else 0,
          "msc_status_node_labels": sorted(set(re.findall(r"node-\d+", status.stdout))) if status else [],
          "probe_runner_sha256": hashlib.sha256(probe_script).hexdigest(), "seconds": time.monotonic() - started,
          "limits": ["Capacity is not CPU utilization or agent concurrency.",
                     "Only registered authorized resources reachable from HEAD are sampled.",
                     "An absent H2 process does not establish its test outcome."]}
print(json.dumps(report, sort_keys=True), flush=True)
