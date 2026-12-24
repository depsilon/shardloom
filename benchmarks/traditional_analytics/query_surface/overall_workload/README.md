# Overall workload on Parquet and direct Vortex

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

## Direct Vortex control

Build an independent generation once from those same 17 frozen Parquet
files. Use the library installed in the accepted ShardLoom wheel. The
shared input writer persists a normal Vortex file for each table. A new
process reopens it through the native reader and checks every batch
against PyArrow's Parquet decoder, including schema, order and nulls.
Preparation uses the existing supervised writer policy of two workers
and 2 GiB. It happens outside all query clocks.

```sh
"$SHARDLOOM_PYTHON" -IB "$tools/vortex_inputs.py" "$ARCHIVE" "$PROFILE" \
  --library-sha256 "$LIBRARY_SHA"
```

Preserve the printed manifest digest as `VORTEX_SHA`. Supply it explicitly
to use these files. Each query run checks the original input hashes and
all Vortex hashes before and after execution. Use a new generation and
an explicit comparison if the writer changes.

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

When the second input is requested, run the same command separately with
a fresh name and `--vortex-manifest-sha256 "$VORTEX_SHA"`. Only the
ShardLoom source registration changes. The same six worker sessions,
statements, budgets, deadlines, public API calls and Arrow comparison
apply. Add `--vortex NAME` to the report command for the same ShardLoom
build. Keep the Parquet decision and rival columns independent. A Vortex
failure gets an explicit entry and prevents a complete Vortex total.
Record coverage decisions separately from the timing result. The
[December 23 combined build](../../../../docs/benchmarks/overall-workload-2026-12-22/shared-ranges/README.md)
was retained for restoring seven Vortex answers. Use that receipt as
the parent for the next trial. Keep the original report intact.

The [measurement check](boundary.py) admits the original Parquet runner
and the input-aware revision only at their exact reviewed program hashes.
The [timed function](../arrow_comparison/worker.py) and other hashes must
match. The reports retain the observed program identities. The separate
Q19 correction remains restricted to its original receipts.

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
clock starts at SQL construction and ends at Arrow return. After coverage
was restored, the maintainer selected the sum of all 111 ShardLoom calls.
Both runs must return all verified results, including the exact truncating
cast. A lower total passes. Ties and increases drop. The original 89 and
the 110 without the cast remain diagnostics. The four-engine table uses
only the 109 common correct answers. A case can contribute to the ShardLoom
decision before all four engines agree.

A second table breaks those same ShardLoom calls down by query family.
Engine time is elapsed time inside the prepared query, including I/O,
generation, validation and certification. Other collection time is the
remainder of the public call after subtracting that clock. Use `cases.csv`
for individual statements and budgets. A family total covers complete
queries, so it cannot isolate the cost of an individual operator.
Keep historical trials under their original rules and the supplied Linux
observations separate from same-host decisions.

For the independent 15-case operator study, see the
[trace analysis and replay](../../../../docs/benchmarks/overall-workload-2026-12-22/shared-execution/README.md).
The offline reader validates archived answers and reconciles concurrent
worker spans. It has no role in measuring or scoring a candidate.
