# SQL through Arrow on Parquet

This optional Python profile adds the 26 scale cases supplied on December 21 to
the [query-surface harness](../README.md). It leaves the 489-request history
and all earlier file-format comparisons unchanged. The same storage guard,
process supervisor, native clock checks and no-fallback checks apply. Competitors
run only in separate benchmark processes. None supplies a ShardLoom answer.

## What the table measures

A worker imports the installed distribution, creates one context, and registers
the two Parquet files. It then executes the 13 declarations in
[cases.json](cases.json) once each, in order. The second population reverses
engine order. There are no warmup or repeated samples. All four engines receive
four execution threads or target partitions. These settings do not pin CPUs.
ShardLoom uses a 2 GiB execution budget and DuckDB uses its `2GB` setting.
All workers share the harness's 2 GiB plus 512 MiB process observation limit.
The settings do not imply equivalent allocator limits across engines.

Each row starts immediately before declaring SQL and ends when a complete
Arrow table returns. The Polars window uses an ordinal rank of the unique,
non-null ID within each partition. This is the sole expression-form declaration.
ShardLoom calls `collect(reuse=False, check=True)` once and then `to_arrow()`.
Polars also collects once before export. DuckDB and DataFusion expose the
combined `to_arrow_table()` call in this comparison. Their separate collection
and export clocks remain unavailable. Only ShardLoom reports native engine time.

- SQL through Arrow includes declaration, execution and export.
- Execution through Arrow excludes declaration. For ShardLoom and Polars
  this equals public collection plus export.
- Public collection includes native execution. Its residual includes any
  validation, conversion or serialization within that call.
- Import, context creation, registration, table inspection, Python values
  for verification, hashing and supervisor time are outside these rows.

Totals sum the 13 operations at each size. The geometric ratio gives each
query equal weight and uses the fastest rival for that query. A single
observation is useful for triage. It does not measure dispersion or establish
a performance claim. Keep Linux medians, this local comparison and first-use
Python row delivery in separate tables.

## Replay and verification

Use a dedicated environment with the exact ShardLoom wheel and the optional
[benchmark requirements](requirements.txt). Use a nonsynced local directory.
Obtain the extension SHA-256 from the verified build receipt before comparing.
Only run a new measurement with authorization. For example, from the repository
root with the environment active and `PROFILE_ROOT` and `NATIVE_SHA` set, use

```sh
export POLARS_MAX_THREADS=4 RAYON_NUM_THREADS=4
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
runner=benchmarks/traditional_analytics/query_surface/arrow_comparison/run.py
python -IB "$runner" prepare "$PROFILE_ROOT"
python -IB "$runner" compare "$PROFILE_ROOT" --name baseline --library-sha256 "$NATIVE_SHA"
python -IB "$runner" replay "$PROFILE_ROOT" --name baseline
```

Preparation writes each source once and requires all four original file hashes
and sizes. A separate reference reads those files and computes complete ordered
answers without a query engine. Only exact integral numeric values below
2⁵³ in magnitude can cross numeric types. Names, order, text, row counts and
every value must match. Arrow schemas are recorded separately. A double and
an integer can represent the same result here without having the same type.

For a later verified candidate, keep the same files and install its wheel in
the benchmark environment. Give every attempt a new name. Reuse the previous
rivals only through offline replay.

```sh
python -IB "$runner" native "$PROFILE_ROOT" --name candidate --library-sha256 "$CANDIDATE_SHA"
python -IB "$runner" replay "$PROFILE_ROOT" --name candidate --rivals baseline
```

The runner records package, machine, input, job, process and output evidence.
Replay checks these receipts without executing a query. Reuse also checks
worker identity, interpreter version, machine settings, file generations,
reference answers and Arrow and NumPy distributions. Keep failed or incomplete
directories intact. Never fill missing cells from a different run.
