# Overall workload on Parquet, direct Vortex, ORC and Arrow IPC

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

## Supplemental ShardLoom inputs

Set `FORMAT` to `vortex`, `orc` or `ipc`. Generate one file per frozen
Parquet table, outside the query clocks. Use the verified installed
ShardLoom wheel. It writes direct Vortex files. The pinned PyArrow
writer produces ORC (Zstandard, 8 MiB stripe target) and Arrow IPC
(file format, no compression, up to 65,536 rows per batch). No query
results or operator-specific layouts enter preparation.

```sh
"$SHARDLOOM_PYTHON" -IB "$tools/inputs.py" "$ARCHIVE" "$PROFILE" \
  --format "$FORMAT" --library-sha256 "$LIBRARY_SHA"
```

A separate supervised reader streams each output through ShardLoom.
Every column, row, null and type must agree with PyArrow's independent
decode of the original. The input jobs use two workers and 2 GiB. Save
each printed digest separately. The manifest binds the source, output,
readback, supervised job receipts and writer identity. Input admission
checks every file before and after execution. A changed writer needs
its own generation and explicit comparison.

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

For each requested supplement use a new run name and append
`--format "$FORMAT" --manifest-sha256 "$MANIFEST_SHA"` for its generation.
Only the input registration changes. All four inputs use the same six
sessions, statements, budgets, deadlines, collect calls and Arrow checks.
Pass the completed run names as `--vortex NAME`, `--orc NAME` and `--ipc NAME`
to the report. A failed input retains its own failed observations and
gets no complete total. Other input totals and the 109-answer competitor
comparison keep their original populations. Only the 111-call Parquet
workflow determines retention.

The [measurement check](boundary.py) accepts the reviewed revisions as
whole sets of program digests and rejects mixed versions.
The [timed function](../arrow_comparison/worker.py) and other hashes must
match. The reports retain the observed program identities. The separate
Q19 correction remains restricted to its original receipts.

The Series 5C revision of [evidence.py](../evidence.py) adds the diagnostic
computation schemas and their validator. The isolated worker never imports
the module. The supervisor still uses the same input identities and
post-clock certificate checks. Only the exact columnar set with that
addition is admitted alongside the earlier sets. Four-input trial pairing
requires the same columnar programs on both sides except for these two
reviewed evidence digests. Keep raw digest sets intact. A future diagnostic
change requires its own review before comparison.

Use `--check` to check admission without executing a query. The initial
local rival receipts already exist. A separately authorized new comparison
would use the same command with the reference interpreter, the engine name
as `--engine` and one fresh output name per engine, such as `polars-base`.
The three recorded names are `polars-base`, `duckdb-base` and `datafusion-base`.
A later ShardLoom-only run uses a fresh name and retains every prior receipt.
A failed case never receives an estimated time. A failed supervisor or
incomplete run cannot produce a decision.

Before acting on a computed verdict, check for reported disturbances.
The supervisor can detect specific competing jobs, but a clean check
cannot prove the host was idle. If an interval may overlap other work,
keep the original reports and link a timing review to the affected
receipt digests. Set the timings aside, keep the last accepted parent,
and preserve independent answer and plan checks. A new measurement
needs its own authorization and output directory.

## Report and trial decision

```sh
"$REFERENCE_PYTHON" -IB "$tools/report.py" "$ARCHIVE" "$RESULTS" "$PROFILE" "$NEW_OUTPUT"
"$REFERENCE_PYTHON" -IB "$tools/report.py" "$ARCHIVE" "$RESULTS" "$PROFILE" "$TRIAL_OUTPUT" \
  --shardloom "$TRIAL" --parent "$RETAINED"
```

For an informational run, replace `--parent "$RETAINED"` with
`--observation` and supply the same saved worker receipts. These flags
are mutually exclusive. The observation report requires all verified
native answers including the truncating cast. It preserves raw measurements
and emits an `observation` record without a parent or a performance decision.
Use the offline pairing tool to compare with existing references.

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

### Prioritizing shared work

The report ranks investigations by the signed sum of local Parquet SQL
through Arrow differences. Each common answer contributes once. Take the
fastest eligible rival per statement using the same eligibility rule as
the case table. Only DuckDB and DataFusion have a comparable cap at
256 MiB. A ShardLoom win reduces the gap. Shares are omitted when the
net total is zero or negative.

The `focus` and `local_gap_ns` columns in `cases.csv` show the assignment
and calculation. The gap is blank for an unmatched answer. The
[reporting groups](impact.py) split TPC-H by the first shared mechanism
to investigate. This is a classification of statements. It cannot tell
how much time a single operator consumed or how much can be saved.
These labels are used only when reading receipts. They never enter
preparation, execution, verification or retention.

### Comparing a change to one reader

When a candidate only affects a supplemental reader, replay the two saved
receipts on the same input generation. This command reads the raw receipts,
checks the full 111 answers and reports the local change separately.
It leaves the Parquet decision and the saved competitor table unchanged.

```sh
"$REFERENCE_PYTHON" -IB "$tools/reader_report.py" "$ARCHIVE" "$RESULTS" "$PROFILE" \
  "$NEW_OUTPUT" orc "$PARENT_ORC_WORKER" "$CANDIDATE_ORC_WORKER"
```

Use `orc`, `vortex` or `ipc` and the matching worker directory names. The
program refuses mixed inputs, different conditions, or partial results.

For the independent 15-case operator study, see the
[trace analysis and replay](../../../../docs/benchmarks/overall-workload-2026-12-22/shared-execution/README.md).
The offline reader validates archived answers and reconciles concurrent
worker spans. It has no role in measuring or scoring a candidate.
