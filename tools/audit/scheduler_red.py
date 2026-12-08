"""Deterministic reproduction against the frozen original scheduler."""
import json
import shutil
from common import ROOT, OUT, go_env, run, save
from run import emit_bundle
from restore_inputs import restore

restore()
shutil.copyfile(ROOT / "pkg/runtime/scheduler/scheduler_properties_test.go", ROOT / ".audit-input/baseline/pkg/runtime/scheduler/scheduler_properties_test.go")
go, env = go_env()
result = run([go, "test", "-count=1", "-run=^TestQueuedWorkCannotLoseWakeupBeforePark$", "./pkg/runtime/scheduler"], cwd=ROOT / ".audit-input/baseline", env=env)
save("scheduler-red.json", result)
print(json.dumps(result), flush=True)
emit_bundle([OUT / "scheduler-red.json"])
expected = "queued work left the only worker parked without a wake signal"
raise SystemExit(0 if result["code"] != 0 and expected in result.get("stdout", "") else 1)
