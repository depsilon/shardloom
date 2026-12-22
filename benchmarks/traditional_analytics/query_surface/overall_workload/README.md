# Overall workload on Parquet

The [December 22 baseline](../../../../docs/benchmarks/overall-workload-2026-12-22/README.md)
uses one local execution per case, no warmup, and a separate worker for each
engine, profile and memory policy. The archive is external input. Keep it and
the accompanying CSV intact. The harness reads data members only. It never
runs code from the ZIP. All 111 statements retain their original SQL.

## Preparation

Use CPython 3.13 and the pinned packages in
[the comparison requirements](../arrow_comparison/requirements.txt).
Use a separate local environment for each ShardLoom wheel. The comparison
environment also needs the ShardLoom package for receipt validation. Only the
chosen engine is imported by the process evaluating a statement.

Use a fresh local, nonsynced directory for `PROFILE`. Put the signed DuckDB
2.0.1 TPCH generator extension in the configured extension directory under
`$PROFILE/extensions`. Generation uses DBGEN once and never runs a query
against a competitor. The 17 Parquet hashes, dimensions and sizes must agree
with the packet. No input is reused on the basis of its filename alone.

```sh
tools=benchmarks/traditional_analytics/query_surface/overall_workload
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
export POLARS_MAX_THREADS=4 RAYON_NUM_THREADS=4
mkdir -p "$PROFILE/tmp"
export TMPDIR="$PROFILE/tmp"
"$REFERENCE_PYTHON" -IB "$tools/prepare.py" "$ARCHIVE" "$RESULTS" "$PROFILE"
"$REFERENCE_PYTHON" -IB "$tools/answers.py" "$ARCHIVE" "$PROFILE"
```

The NumPy and Arrow oracles check complete ordered columns and names on the
synthetic requests. Decimal hundredths and integer sums stay exact through
the TPC-H computations. The TPC-H check uses row multisets, ignores output
labels and compares fractional values at relative 1e-9 or absolute 1e-7.
Both known integer-cast variants have exact controls. A third result fails.

## One authorized execution

Set `SOURCE` to the exact 40-character source revision. Use the extension
and CLI SHA-256 values from the verified build receipt. Run from a clean
tree. The admission check compares source, package, both binaries, worker,
clocks, host, thread settings, input bytes and the frozen answers. It runs
again after measurement. Keep all other jobs idle during timing.

```sh
"$SHARDLOOM_PYTHON" -IB "$tools/run.py" "$ARCHIVE" "$PROFILE" shardloom-base \
  --revision "$SOURCE" --library-sha256 "$LIBRARY_SHA" --cli-sha256 "$CLI_SHA"
```

Use `--check` to check admission without executing a query. The initial
local rival receipts already exist. A separately authorized new comparison
would use the same command with the reference interpreter, the engine name
as `--engine` and one fresh output name per engine, such as `polars-base`.
The three recorded names are `polars-base`, `duckdb-base` and `datafusion-base`.
A later ShardLoom-only run uses a fresh name and retains every prior receipt.
A failed case never receives an estimated time. A failed supervisor or
incomplete run cannot produce a decision.

## Report and trial decision

```sh
"$REFERENCE_PYTHON" -IB "$tools/report.py" "$ARCHIVE" "$RESULTS" "$PROFILE" "$NEW_OUTPUT"
"$REFERENCE_PYTHON" -IB "$tools/report.py" "$ARCHIVE" "$RESULTS" "$PROFILE" "$TRIAL_OUTPUT" \
  --shardloom "$TRIAL" --parent "$RETAINED"
```

Reports revalidate the saved results without executing queries. The local
clock starts at SQL construction and ends at Arrow return. The previous
parent's full set of verified results is mandatory. A lower sum on those
cases passes. Newly correct cases appear separately and enter the next
retained cohort. The four-engine table uses only common correct answers.
A second table breaks those same ShardLoom calls down by query family.
Engine time is elapsed time inside the prepared query, including I/O,
generation, validation and certification. Other collection time is the
remainder of the public call after subtracting that clock. Use `cases.csv`
for individual statements and budgets. A family total covers complete
queries, so it cannot isolate the cost of an individual operator.
A case can therefore contribute to the ShardLoom decision before all four
engines support it. Reusing the old Linux timings for a local decision is
prohibited. Keep historical format trials under their original rules.
