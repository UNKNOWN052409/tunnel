# Execution
Keep file reads/edits local. Run shell via ms-offload "<command>".
If no %TEMP%\ms-hot.flag and no concurrent projects/agents, single read-only checks under 15s may run locally. At >=80C/60% CPU (flag), or with concurrency, offload all nontrivial/batched work immediately.
Keep Windows-only Win32/GUI/.exe contracts local. Always offload builds, compiles, suites and heavy scripts. Use -NoSync only when source is unchanged.
Batch 2+ independent checks in one call: ms-offload "msc rs batch --tasks-file tasks.txt". Discover eligible nodes; do not assume a fixed 20-node pool. Retrieve artifacts with ms-pull.
Fail fast; never loop-retry a failed offload. High/Max/Ultra quality; 3-5 reads before edits; no audit loops.
