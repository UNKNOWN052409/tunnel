"""Same-worker, identical-source benchmark of real baseline/current Diff APIs."""
import json
from pathlib import Path
import shutil

from common import ROOT, OUT, go_env, run, save
from run import emit_bundle
from restore_inputs import restore

restore()
go, env = go_env()
benchmark = ROOT / "pkg/runtime/config/diff_benchmark_test.go"
formatted = run([str(Path(go).with_name("gofmt")), "-w", str(benchmark)], env=env)
if formatted["code"]:
    raise RuntimeError(formatted)
shutil.copy2(benchmark, ROOT / ".audit-input/baseline/pkg/runtime/config/diff_benchmark_test.go")
results = {}
for label, checkout in [("baseline", ROOT / ".audit-input/baseline"), ("current", ROOT)]:
    results[label] = run([go, "test", "-run=^$", "-bench=^BenchmarkConfigUnchangedCollections$", "-benchmem", "-benchtime=200ms", "-count=5", "./pkg/runtime/config"], cwd=checkout, env=env)
    print(json.dumps({label: results[label]}), flush=True)
save("diff-benchmark.json", dict(toolchain=run([go, "version"], env=env)["stdout"], results=results))
emit_bundle([benchmark, OUT / "diff-benchmark.json"])
