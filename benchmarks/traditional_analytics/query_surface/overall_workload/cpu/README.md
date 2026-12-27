# Workflow CPU diagnostic

This diagnostic runs only after separate authorization. It leaves the scored
[overall workload](../README.md) and its decision files unchanged. The
[December 26 report](../../../../docs/benchmarks/overall-workload-2026-12-22/worker-occupancy/README.md)
covers the two settings and all 111 cases. The
[three-setting report](../../../../docs/benchmarks/overall-workload-2026-12-22/worker-scaling/README.md)
adds the single-worker control on each of the four ShardLoom inputs.

## Worker scaling

Add `--scaling` only to an approved ShardLoom diagnostic. This runs the
same inputs in three fresh groups of six sessions, with one worker, four
workers, then automatic. The one-worker call sets only `max_parallelism=1`
in the public context. It retains the pinned environment of the four-worker
call so a pool ignoring the public cap remains visible. In automatic mode
both the explicit setting and environment overrides are absent. Check the
effective CPU and memory grants, their origins, reported source and operator
counts, memory peaks and results for every request. The counts describe
admission. Measure CPU with process time divided by elapsed time on the
same call boundary. Report the caller separately. A cap does not establish
that tasks ran concurrently or that every process thread was idle outside it.

For the offline scaling export, use `--scaling` with the four ShardLoom
receipts in Parquet, Vortex, ORC and IPC order. Do not insert previous
rival receipts in this run. The original comparison still accepts the
recorded pair of diagnostic hashes from the
[initial harness](https://github.com/depsilon/shardloom/tree/6c25444a70f3fab1dbea8e19673e8666c60bea46/benchmarks/traditional_analytics/query_surface/overall_workload/cpu).
All inputs in any one export must share the same diagnostic.

The scaling export also writes `families.csv`. It pairs verified requests
by input, profile, memory budget and case. Speedup is earlier elapsed time
divided by later elapsed time. CPU ratio is later process CPU divided by
earlier process CPU. Average cores equal total CPU divided by total elapsed
time. A ratio above one for both speedup and CPU means faster completion
at greater CPU cost. The last two columns count calls that took longer
and consumed more CPU, then sum their extra elapsed time. Each clock spans
SQL declaration through Arrow return. The separate session records retain
imports, context creation and registration.

## Measure

Use the clean measured revision and the frozen archive, installed wheel,
answer file and four input generations from the parent procedure. Verify the
original local rival package hashes. The supplemental manifests pin the
prepared input bytes. Use only unsynced storage with the normal resource guard.

Copy the two diagnostic programs into a new local directory outside the
checkout. The driver saves receipts beside its worker. From the root of the
measured checkout, use the parent runner's pinned thread environment. Set
`AVAILABLE` to the host's available CPU count. Check the automatic settings
in a fresh child before timing. On the recorded Mac they were ten lanes,
threads or target partitions. Keep the existing environment for four.
The automatic worker removes the explicit Polars and Rayon thread counts
before importing any measured package. It omits the native maximum, DuckDB
thread setting and DataFusion partition target, preserving the memory
budgets, other options and timeout checks. The receipt's parent protocol
describes the four-worker control. Its diagnostic policy and each child
record identify the actual setting.

```bash
cp benchmarks/traditional_analytics/query_surface/overall_workload/cpu/cpu_{study,worker}.py "$DIAGNOSTIC/"
"$PYTHON" -IB "$DIAGNOSTIC/cpu_study.py" "$ARCHIVE" "$ROOT" ShardLoom parquet104 "$SOURCE" "$AVAILABLE" \
  --library "$LIBRARY_SHA" --cli "$CLI_SHA"
```

Use a fresh alphanumeric label for each engine and input. Add `--check`
to validate admission without executing a query. Run sequentially. For
Polars, DuckDB and DataFusion substitute the pinned interpreter and engine,
and omit both ShardLoom binary flags. For the three supplemental ShardLoom
runs add `--format` with `vortex`, `orc` or `ipc` and `--manifest` with
the appropriate SHA-256 digest. The child measures the same declaration and
Arrow return calls as the original runner. CPU samples use process and
calling-thread clocks at each elapsed-time boundary. Each observation
includes the cost of reading clocks.

## Verify offline

Export into a fresh directory. This command runs no queries and accepts
only complete verified pairs in the order below. It checks raw receipt
hashes, worker identities, input generations, every answer, session and
component clocks and the configured native budgets.

```bash
"$PYTHON" -IB benchmarks/traditional_analytics/query_surface/overall_workload/cpu/export.py \
  "$ARCHIVE" "$ROOT/answers.json" "$OUTPUT" \
  "$DIAGNOSTIC"/{parquet,polars,duckdb,datafusion,vortex,orc,ipc}104
```

Keep the known cast difference and DataFusion Q01 precision difference
visible in the raw data. Exclude both and the 256 MiB cases from the
four-engine comparison. Use the same cases on both sides and divide summed
CPU by summed elapsed time. Never treat these instrumented calls as a scored
replacement or infer useful parallel work from a reported thread count.
