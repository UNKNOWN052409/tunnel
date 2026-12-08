"""SMT proofs of explicit models, with source receipts and stated boundaries."""
import hashlib
import importlib
import json
from pathlib import Path
import subprocess
import sys

from common import ROOT, OUT, save
from run import emit_bundle

target = Path("/tmp/fabric-audit-z3")
sys.path.insert(0, str(target))
try:
    import z3
except ImportError:
    install = subprocess.run([sys.executable, "-m", "pip", "install", "--disable-pip-version-check", "--quiet", "--target", str(target), "z3-solver==4.13.4.0"], capture_output=True, text=True, timeout=120)
    if install.returncode:
        save("proofs.json", {"status": "blocked", "reason": install.stderr})
        emit_bundle([OUT / "proofs.json"])
        sys.exit(2)
    importlib.invalidate_caches()
    import z3

z3.set_param(proof=True)
OUT.mkdir(parents=True, exist_ok=True)
min_int, max_int = -(1 << 63), (1 << 63) - 1
pos, length, n = z3.Ints("pos length n")
remaining = length - pos
step = z3.If(n < remaining, n, remaining)
next_pos = z3.If(n > 0, pos + step, pos)
cursor = z3.Solver()
cursor.set(timeout=30000)
cursor.add(pos >= 0, length >= pos, length <= max_int, n >= min_int, n <= max_int)
cursor.add(z3.Not(z3.And(next_pos >= pos, next_pos <= length, next_pos <= max_int, length - next_pos >= 0)))

size = z3.Int("size")
bucket = z3.IntVal(65536)
for value in reversed([512, 1024, 2048, 4096, 8192, 16384, 32768]):
    bucket = z3.If(size <= value, value, bucket)
capacity = z3.If(size > 65536, size, bucket)
pool = z3.Solver()
pool.set(timeout=30000)
pool.add(size > 0, size <= max_int, capacity < size)
old_pool = z3.Solver()
old_pool.set(timeout=30000)
old_pool.add(size == 65537, bucket < size)

results = {}
for label, solver in [("cursor_bounds_and_no_signed_overflow", cursor), ("pool_capacity_lower_bound", pool), ("old_pool_counterexample", old_pool)]:
    result = solver.check()
    evidence = dict(result=str(result), model=solver.model().sexpr() if result == z3.sat else None, smt2=solver.sexpr())
    if result == z3.unsat:
        proof = solver.proof().sexpr()
        evidence.update(proof_sha256=hashlib.sha256(proof.encode()).hexdigest(), proof_bytes=len(proof))
        (OUT / (label + ".proof.txt")).write_text(proof)
    results[label] = evidence
report = dict(status="completed", solver=z3.get_version_string(), word_bits=64, encoding="integer arithmetic with signed 64-bit bounds and explicit overflow obligation", models=results, source_sha256={p: hashlib.sha256((ROOT / p).read_bytes()).hexdigest() for p in ["pkg/runtime/memory/buffer.go"]}, assumptions=["valid initial buffer state: 0 <= cursor <= length <= signed MaxInt64", "Slice and Advance use the modeled clamp expression", "allocation succeeds; exclusive buffer ownership; no concurrent buffer mutation", "capacity model describes a newly allocated buffer, not arbitrary unsafe mutation or pool corruption"], limits="Solver-checked models, not mechanically verified translations of all Go code. No universal correctness claim for the repository.")
save("proofs.json", report)
emit_bundle([OUT / "proofs.json"])
print(json.dumps({"status": report["status"], "models": {k: v["result"] for k, v in results.items()}}), flush=True)

expected = {"cursor_bounds_and_no_signed_overflow": "unsat", "pool_capacity_lower_bound": "unsat", "old_pool_counterexample": "sat"}
if any(results[name]["result"] != result for name, result in expected.items()):
    sys.exit(1)
