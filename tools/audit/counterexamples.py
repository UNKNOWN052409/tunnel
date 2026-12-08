"""Execute candidate invariants separately; retain counterexamples, not false proofs."""
import json
import shutil
import tempfile
from pathlib import Path

from common import ROOT, OUT, go_env, run, save
from run import emit_bundle

PROBES = {
    "config_schema_type": ("config", '''package config
import("reflect";"testing")
func TestCandidateInvariant(t *testing.T) {
 m:=NewManager("")
 m.sources=[]ConfigSource{DefaultSource{Defaults:map[string]interface{}{"service.workers":"not an integer"}}}
 if err:=m.RegisterSchema(ConfigSchema{Component:"service",Fields:map[string]FieldSchema{"workers":{Type:reflect.Int,Required:true}}});err!=nil {t.Fatal(err)}
 if err:=m.Init();err==nil {t.Fatal("counterexample: declared integer field accepted a string")}
}'''),
    "config_close_idempotent": ("config", '''package config
import "testing"
func TestCandidateInvariant(t *testing.T) {
 m:=NewManager("");m.Close();m.Close()
}'''),
    "metrics_cardinality_bound": ("observability", '''package observability
import "testing"
func TestCandidateInvariant(t *testing.T) {
 r:=NewMetricsRegistryWithPolicy(LabelCardinalityPolicy{DefaultLimit:1})
 d:=MetricDescriptor{Name:"bounded"}
 r.NewCounter(d,MetricLabel{Name:"id",Value:"one"})
 r.NewCounter(d,MetricLabel{Name:"id",Value:"two"})
 if len(r.counters)>1 {t.Fatal("counterexample: cardinality limit 1 admitted two series")}
}'''),
}

go, env = go_env()
results = {}
with tempfile.TemporaryDirectory(prefix="fabric-invariants-") as temporary:
    checkout = Path(temporary)
    shutil.copy2(ROOT / "go.mod", checkout / "go.mod")
    shutil.copytree(ROOT / "pkg", checkout / "pkg")
    for name, (package, source) in PROBES.items():
        probe = checkout / "pkg/runtime" / package / "candidate_invariant_test.go"
        probe.write_text(source)
        result = run([go, "test", "-count=1", "-run=^TestCandidateInvariant$", "./pkg/runtime/" + package], cwd=checkout, env=env)
        result["classification"] = "counterexample" if result["code"] != 0 and ("counterexample:" in result["stdout"] or "panic: close of closed channel" in result["stdout"]) else "not_established"
        result["reproducer"] = source
        results[name] = result
        probe.unlink()
save("counterexamples.json", results)
emit_bundle([OUT / "counterexamples.json"])
