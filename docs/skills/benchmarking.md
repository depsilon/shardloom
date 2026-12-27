# Benchmarking Skill

## Purpose

Use this skill when creating benchmarks, comparing ShardLoom to other systems, or making any
performance, cost, memory, IO, decode, or scalability claim.

The goal is to make ShardLoom performance claims reproducible, credible, and engineering-grade.

## When to use

Use this skill for tasks involving:

- Benchmarks.
- Performance claims.
- Cost claims.
- Comparisons against Spark, DataFusion, DuckDB, Polars, Velox, or Vortex integrations.
- Profiling.
- Memory measurements.
- IO measurements.
- Decode measurements.
- Cloud-cost estimates.
- Benchmark documentation.

## Rules

- Do not make marketing claims without measurements.
- Every benchmark must identify the dataset, shape, scale, schema, and storage format.
- Every benchmark must identify hardware, operating system, runtime versions, and configuration.
- Distinguish cold-cache from warm-cache results.
- Measure more than wall-clock time.
- Track bytes read, bytes decoded, rows scanned, rows materialized, allocations, peak memory, CPU
  time, and wall time where possible.
- Benchmarks against other systems must name exact versions and configurations.
- Spark, DataFusion, DuckDB, Polars, and Velox may be benchmark baselines, not execution fallbacks.
- Prefer reproducible scripts over manually reported numbers.
- Avoid cherry-picked results.
- Include correctness validation for benchmark queries.

## Investigation scope

Standing maintainer decision, November 15, 2026: future investigations use tests
and performance cases relevant to the changed owners, with nearby controls for
semantics, negative admission, formats, compositions and resource behavior.
The 11,579-request propagation comparison is a completed historical population,
not a default suite to repeat after each investigation. Neither it nor the
original full10k or Full43 is automatically authorized by continued development.

Declare the affected population and selection rule before measuring a new
candidate. Use source contracts and recorded work/activation evidence to choose
cases; do not choose from favorable timing deltas. Include all cases in that
declared population when deciding the complete engine-time total. Reuse saved
observations only with exact request, runtime, input, reference, clock and
resource identity proof. Preserve every failure, unchanged/slower case and
disposition. Broaden only when the changed behavior or missing evidence warrants
it, with separate authorization for a new broad benchmark pass.

Required correctness and ownership checks still follow the change's blast
radius. A maintainer may explicitly retain useful behavior even when a frozen
performance gate does not admit it; record that later decision, its scope and
limitations separately. Do not rewrite the original protocol, work failure or
gain/loss result to turn it into a pass. Smaller work counts alone are not a
measured speedup.

## Competitor observation reuse

**November 16 explicit one-pass exception:** the maintainer requests one Polars
observation on the exact saved 11,579 propagation requests. The
[completed observation](../benchmarks/polars-propagation-once-2026-11-16.md)
retains 11,489 passing results and 90 constant-projection adapter mismatches.
Each request ran once, with no retries, new native pass or prepared-lifecycle
execution. There is no accepted complete-set competitive total. Keep the saved
observations for further analysis; this exception does not authorize another
competitor pass or make the full11k set a default per-change suite. Polars
collect and native engine clocks remain distinct, and the original historical
native performance/work decision is unchanged.

For the October 26 broad-query and source-demand program, the maintainer
requested one initial Polars observation per case and subsequently directed
that Polars need not be rerun. Reuse those observations while iterating on
ShardLoom. Preserve their original input identities, versions, resources,
results and clock boundaries. A different source format, workload or measurement
boundary must be labelled explicitly and must not be presented as an equivalent
comparison. Other-engine testing remains deferred under the active program;
another competitor pass requires renewed authorization for that work.

## Timing communication decision

Standing maintainer decision, October 15, 2026: routine timing updates, answers, and performance
summaries report **engine time only**. This rule governs presentation; complete diagnostic
measurements and correctness checks remain required.

- Use the engine-owned `engine_execution_seconds` field. A standard Full43 total is its sum over
  one execution of each of the 43 queries. Provide per-query engine times when requested. Identify
  explicitly requested repeated or comparative cohorts with their declared aggregation rule.
- Use the same engine clock, workload, and declared methodology for comparisons. Missing engine
  clocks stay unavailable; never substitute process or supervised duration. An incomplete or
  invalid pass has no accepted full-suite engine total.
- Engine time includes query I/O, decoding, native operators, source checks, and provider
  certification within the prepared execution boundary. It excludes result serialization and
  UAT preparation, pre/post-run hashing, external result validation, archiving, and cleanup.
- Keep other clocks, CPU/RSS observations, and supervision details in raw diagnostic evidence.
  Show them only when explicitly requested. A timing-only answer does not need a validation-pass
  narrative. Disclose failures or disturbances that invalidate the reported result.
- Keep progress stage descriptions accurate: preparation before queries, engine execution during
  queries, and verification after queries. Do not describe a longer supervised or diagnostic
  duration as an engine regression. This policy does not remove safety or correctness checks,
  alter the runner, or authorize a new benchmark run.

The normal summary form is: `Full43 engine time: <seconds> s (43 queries, one execution each).`

## Explicit ClickBench SQL dialect

The immutable ClickBench fixture uses ClickHouse `length`, which counts bytes
([upstream definition](https://github.com/ClickHouse/ClickHouse/blob/v25.3.4.190-lts/docs/en/sql-reference/functions/string-functions.md#length)).
ShardLoom's typed SQL `LENGTH` counts Unicode characters; `OCTET_LENGTH` counts
UTF-8 bytes. The independent reference already declares the byte interpretation.
Both standard runners use `clickbench_native_sql.py` to submit `OCTET_LENGTH`
for Q28 and Q29 only when the complete source-file hash and original statements
match the pinned fixture. Q29 also declares its existing result-field alias.
All other SQL and custom query files remain as supplied. Preserve the original
workload hash, exact submitted SQL, adapter hash and translation receipt, and
validate against the unchanged independent reference. This is an explicit
benchmark dialect correction, not an engine optimization or permission to
rewrite a failed query's expected values. Earlier failed observations remain
intact and cannot receive a complete Full43 total.

## Isolated Full43 procedure

**November 2 explicit resumption:** the maintainer requests one isolated Full43
pass on the newly integrated dynamic runtime, reading the original `hits.parquet`
directly without preparation. This authorizes that new observation before the
remaining item 18/23 acceptance work, superseding the hold for this run. It does
not authorize fixed-runtime comparisons, resource sweeps or repeated tuning runs.
The standard single-suite runner now defaults to Parquet and verifies completed
direct-source evidence with zero prepared-input bytes. Preserve the earlier
observations and the procedure below.

The maintainer subsequently requests fresh native ingestion followed by one
isolated Vortex Full43 pass, and authorizes the corrected retry after the first
ingestion fails. That specific observation includes native preparation and
prepared-state publication in its separate ingest engine total. Preserve the
failed attempt, exact runtime identities and complete query results. The
[accepted record](../benchmarks/evidence/native-adaptive-prepared-full43-2026-11-02.json)
uses a corrected runtime, so its comparison with the preceding direct-Parquet
observation is not an identical-build causal comparison. This exception does
not change the ordinary direct-Parquet default or authorize additional repeats.

The November 2 preparation/query investigation additionally authorizes one fresh
preparation/publication and one first Full43 on the A/B/C candidate. The later
sequencing correction brings A–E and the source/preparation-strategy investigation,
their dispositions and justified cleanup before the final build/protocol freeze.
Use the clean release profile and unchanged resource limits for this workflow;
compare its combined engine total with the retained release-profile observation,
while keeping creation, publication and query totals distinct. Preserve intervening
runtime changes and single-observation limitations; do not attribute the complete
difference solely to A/B/C. No baseline repeat, extra Full43 or package publication
is authorized by this scoped acceptance.

That [accepted observation](../benchmarks/native-preparation-contracts-2026-11-02.md)
is complete: creation 38.936, publication 0.085 and Full43 44.580467538 engine
seconds total 83.601467538, below the retained 84.232222712. The maintainer
explicitly accepts the Full43 increase within the lower combined workflow total.
Preserve both stage outcomes and the historical comparison's attribution limits;
this decision does not authorize another run or imply a query-only improvement.

**October 30 execution hold:** the maintainer defers all further Full43 runs
until item 18's universal I/O work and its
[cross-surface and format acceptance gate](../architecture/native-universal-io-performance-coverage-2026-10-24.md#cross-surface-and-format-acceptance-gate)
are complete. This supersedes earlier prospective Full43 checkpoints during
item 20. Continue required semantic, native/public/package and declared 347-case
candidate checks. Preserve completed Full43 observations and replay their saved
evidence without executing queries. The procedure below governs a later
resumption; it does not itself authorize a run during this hold.

Standing maintainer decision, October 21, 2026: use the isolated single-pass
procedure for every routine Full43 observation. Inspect and finish or stop
unrelated task-owned work before starting; keep builds, tests, profilers,
subagents, evidence packaging, cleanup and other task work idle during queries.
Do not terminate unrelated user applications or operating-system services.

Use the standard query runner with one execution of each of the 43 queries.
Keep its storage watchdog, output ceilings, exclusive lock, deadlines, complete
result validation and process cleanup. Preserve the lightweight workload guard
and host observations. Do not add recursive build-cache/evidence-folder scans,
whole-input hashing, broad source inventories or other heavy outer-wrapper work
while queries execute. Perform those preparation and verification steps before
or after the pass. Active run outputs remain subject to the standard storage
checks; this does not raise a limit or remove a safety check.

The October 28 maintainer update selects the resident original Parquet file
through the shared native source-demand path for routine Full43 UAT, matching
the 347-query program. Pass `--input-format parquet` to the single-query-suite
runner and execute the queries sequentially. Do not run an ingest or preparation
command. Freeze the original source identity and retain source-demand, ownership,
complete-result and no-fallback diagnostics. Historical Vortex-input observations
remain valid for their declared boundary; do not calculate matched speedup or
regression ratios between those observations and direct-Parquet Full43.
The pinned Parquet dialect declares the independent reference's output aliases,
integer epoch dates/times and ascending group-key ties explicitly. Keep original
and submitted SQL plus both identities in the report. These are benchmark dialect
declarations, not result repair or engine dispatch; arbitrary SQL stays unchanged.
The existing Vortex dialect keeps its prior byte-length spelling. Preserve failed
attempts and independently check revised declarations before continuing.

Freeze the executable, source, input, reference values and resource settings;
record cache context and any disturbances. Report the engine sum only. Keep
diagnostic profiling and repeated comparisons as separately declared work,
preserve all earlier results, and do not rerun a suite merely to improve its
presentation. An isolated observation returning near an earlier value does not
by itself establish the cause of prior variation.

Standing maintainer decision, October 22, 2026: investigate a material unexplained
deviation before advancing the implementation queue. Attribute the engine-time
difference to individual queries and check the recorded source, executable,
input, reference, resources and supervision. Determine whether the cause is an
isolated query path or shared engine behavior, then correct the demonstrated
regression and validate it. Preserve the original observation and distinguish
required correctness changes from avoidable execution overhead. Keep the isolated
procedure and existing rules for additional diagnostic comparisons; do not
silently repeat runs or substitute another clock.

Standing maintainer decision, October 28, 2026, clarified for the remaining
analytical performance work: use a binary complete-cohort gain/loss decision.
After correctness, resource, ownership and no-fallback checks pass, lower total
engine time ships; higher or unchanged total engine time drops. There is no
minimum percentage improvement and no requirement that a declared family clear
a percentage threshold. Small gains compound: advance the comparison baseline
after each retained improvement. This supersedes the earlier minimum-benefit
cutoffs and "substantial" gain requirement for this work.

Preserve per-query and family regressions, their absolute contributions and
uncertainty; a timing threshold flag is not an automatic blocker. Keep earlier
protocols, observations and original gate results immutable. Record a dated
maintainer disposition when this new rule changes a historical decision; do
not rewrite a failed old threshold as a passed threshold or rerun solely to
obtain a different result. Audit earlier positive-gain drops and integrate
still-applicable changes against current source with correctness and combined
performance checks. Do not add historical savings together as though they were
measured on the same implementation.

### Python setup on the frozen request series

On December 18, 2026 the maintainer retained the [first declaration change](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#shared-frame-declarations)
as a one-time exception. The [following change](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#optional-client-and-frame-methods)
met the subsequent rule for Python setup. It reduced setup, engine
and complete workflow time in each of the 318 matched and 159 prepared
cohorts. The twelve interface controls were separate.

Starting with [typed set declarations](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#typed-set-declarations-and-optional-reports),
the maintainer selected total workflow time for this frozen series.
Compare every request against its counterpart on the immediate
retained parent. Sum setup and declaration, public collection and
result delivery once each across **all 489**. Include the twelve
interface controls once. Engine time is already inside collection.
Retain a lower total and drop a tie or increase. Keep earlier decisions
under their original rules. This change applies only to this series.

Keep the same frozen inputs and all correctness, resource, ownership
and no-fallback checks. Require identical executable and extension
hashes for Python-only changes and check source import state. Record
the paired setup distribution, all six clocks and each engine cohort.
Advance the retained source parent on a workflow gain and preserve
the independent native references. A lower workflow total alone does
not establish an engine improvement.

On December 22 the maintainer retained the dictionary consumption
change and asked that both large profiles count in this series.
Preserve the original 489 result and all earlier decisions. For
subsequent trials use the [three-workload comparison](../benchmarks/parquet-arrow-2026-12-21/workloads.md).
Report the 489 workflows and the two sizes separately. Compare each
clock only with that same clock on the immediate retained parent.
Keep the engine breakdown separate and count each workload once.
The new comparison does not authorize repeats or additional baselines.

### Overall Parquet workload from December 22

The maintainer selected the [111-case replay](../benchmarks/overall-workload-2026-12-22/README.md)
for prospective trials. Preserve earlier decisions and record the
[exact intervals exception](../benchmarks/parquet-arrow-2026-12-21/exact-source-intervals/README.md)
on its original revision. The December 23 addition admits direct Vortex
as a same-build coverage check on the same 111 statements and the 17
verified native files. Keep the five-second limit and all memory budgets.
Report incomplete coverage explicitly without a full Vortex time.
The December 23 extension includes ORC and Arrow IPC as same-build
coverage checks. Use the [same runner](../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md),
independent readback and source proof for each input. Keep any incomplete
input out of full timing columns. Preserve the existing Parquet decision
and saved competitors. CSV, TSV and Avro remain paused.

The December 22 clarification retains the [ordered build](../benchmarks/overall-workload-2026-12-22/ordered-ranges/README.md)
on the sum of all 111 correct ShardLoom calls. This supersedes the
original 89-case performance gate going forward. Preserve the original
89, restored 110 and four-engine 109 as diagnostic cohorts. Keep earlier
observations and decisions under their original rules.

Run each request once, without a warmup, retry or duplicate. Reuse the
three saved local comparison engines. Compare ShardLoom against its
immediate retained parent on Parquet. Sum the complete public workflow
from SQL declaration through Arrow return for all 111. Verify the exact
truncating result for `monthly_like` on both ShardLoom builds and include
its clock only in the local comparison. Engine time is inside collection. Import, context
creation and registration are separately measured once per session.
Report the total including those costs as a diagnostic. Keep the
supplied multi-sample results separate from the local single calls.

Lower workflow time on the identical cohort passes. A tie or increase
drops a performance change. A missing or failed required result, wrong
answer, changed input, invalid clock, fallback, or failed resource or
ownership check invalidates the decision. Preserve every observation.
Keep the known cast difference out of cross-engine ratios and verify
each defined result. Limit constrained-memory ratios to engines with a configured
budget. Preserve existing authorization requirements.

The December 26 maintainer clarification keeps verified correctness
fixes independently of the performance cutoff. Reproduce the defect,
check the correction and record the original timing result separately.
Advance the comparison parent to the repaired build. Optional performance
changes still need the complete workflow comparison. See the
[worker grant correction](../benchmarks/overall-workload-2026-12-22/shared-worker-grants/README.md).

On December 27 the maintainer chose to retain the verified
[shared worker handoff](../benchmarks/overall-workload-2026-12-22/shared-recording-workers/README.md)
as part of the CPU work. Keep the original timing decision, the reason
for retaining the change and the new comparison parent together. The
[worker measurements](../benchmarks/overall-workload-2026-12-22/worker-scaling-recording/README.md)
stay separate from the scored observation.

Keep the generated timing verdict separate from a decision to restore
coverage. On December 23 the maintainer retained the [combined build](../benchmarks/overall-workload-2026-12-22/shared-ranges/README.md)
as the next parent for its seven additional direct Vortex answers. Its
original Parquet timing decision remains recorded as a loss. The standard
111-call workflow comparison still applies to performance trials.

## Local end-to-end observations

### November 16 prospective material-potential screen

For the active optimization program, the maintainer requests material gains
and clarifies that the filter applies to **new work selection**. Establish
actual exposure, measured cost, the shared owner and credible removable work
before starting a new candidate. Prioritize join input/intermediate volume,
repeated scans/builds, expensive sorting and spill; discard implausible
proposals rather than implementing every research-list entry. Do not add
another experiment whose plausible upside is only a sliver gain.

This is not a requirement to remove useful existing behavior or automatically
drop a candidate whose realized positive gain is smaller than expected. Keep
its prospectively frozen correctness/resource/no-fallback and gain/loss rules.
No fixed numerical definition of material was provided. The completed
[403-request copy comparison](../benchmarks/native-resident-join-attribution-2026-11-16.md)
retains its original decision, and historical failures remain unchanged.

- Freeze the source revision, build command/features, executable hash, workload,
  input generation and complete reference results before timing. A reused binary
  needs source-file equality with the requested revision, including Cargo files.
- When comparison worktrees share a Cargo target directory and package/version
  identities, a successful cached build is insufficient source proof. Use separate
  output directories or invalidate the affected package artifacts and verify their
  fresh compilation. Check role-distinguishing behavior or test inventories before
  timing; reject an unexpected identical executable. The October 15 compression
  screen caught a baseline binary reused for its candidate and rejected that
  setup before any measurements.
- Keep native builds, tests, profilers and timed workloads sequential under the
  shared workload guard and UAT lock. Record host load and process CPU/RSS samples
  around and during the run; ordinary desktop activity is observation context,
  not proof of an idle host or the cause of a timing change.
- Record native ingest, the sum of complete native query processes, and actual
  supervised workflow wall time separately in diagnostic evidence. State whether hashing, validation,
  archiving and cleanup fall inside each clock. A sum of process times must not
  be labeled elapsed end-to-end time.
- For all new query UAT and optimization runs, use the engine-owned prepared
  execution clock as the primary optimization measure. Record result serialization,
  remaining process work, complete process wall time, supervisor overhead and
  complete-value validation separately. Remaining process work includes startup,
  parsing/preparation, control/report work and exit; do not mislabel that residual
  as measured startup or preparation alone. Engine elapsed includes query-time
  I/O, decoding, native operators, source checks and provider certification;
  it is not pure CPU time. Keep process user/system CPU and peak RSS alongside it
  in diagnostic evidence; apply the timing communication decision to user-facing summaries.
- Both Full43 runners produce `query-timings.csv` and raw timing totals, retaining
  every query and repeat. A standard single pass has 43 rows. Require engine clocks
  by default; `--allow-missing-engine-timing` is only for explicitly identified
  historical binaries. Missing clocks remain unavailable. Keep ingest, build,
  input/output hashing, validation, archival, cleanup and actual workflow elapsed
  as distinct stage measurements in diagnostic evidence. Include complete per-query
  engine times with the UAT report and retain the full timing CSV before returning
  to optimization work. Never rewrite old clock meanings.
- Version 2 single-run and paired summaries score engine execution primarily and
  retain complete process scores under `secondary_process_wall`. The paired
  medians and candidate-minus-control deltas use the same declared clock as their
  role totals. `complete` describes passed result coverage; `timing_available`
  separately requires every expected clock sample. Missing historical clocks
  leave engine scores unavailable even when process scores and result checks pass.
  Version 1 archived summaries keep their original process-time meanings.
- Label a single sequential Full43 pass as one observation. Preserve every
  sample in comparative cohorts and apply their frozen symmetric scoring rule;
  never replace a paired cohort with a faster later single pass.
- Default future Full43 UAT to one execution of each of the 43 queries. Both
  query runners accept explicit `--repeats` when repeated trials are requested;
  a one-pass summary has no hot-run score. Preserve historical three-run results
  with their original counts and methodology. Do not add artificial pacing or
  battery/thermal admission between queries, trials or UAT stages.
- Record physical RAM separately from memory admission policy, measured peak RSS,
  and any enforced limit. State prehash/cache effects and uncontrolled cache state.
- Preserve complete raw outputs, native timing/PID records, host observations,
  exact result checks and original/portable hashes before compacting logs or
  retiring verified duplicate payloads. Retained result equality is regression
  evidence; identify a fresh independent correctness oracle separately.

The [local procedure](../architecture/local-development-storage.md#current-runtime-observation-procedure)
and [September 30 observation](../benchmarks/current-runtime-e2e-2026-09-30.md)
provide the applied protocol and immutable evidence. These observations do not
change official benchmark, release-distribution or competitive-gate claims.

## Required checks

A benchmark PR should include:

- Dataset description.
- Query or workload description.
- Format and compression description.
- Engine versions.
- Hardware/runtime context.
- Cold/warm cache notes.
- Metrics collected.
- How to reproduce.
- Expected correctness result or reference validation.
- Limitations of the benchmark.

## Red flags

- "ShardLoom is faster" without a benchmark.
- Comparing against an unconfigured or intentionally disadvantaged baseline.
- Reporting only wall-clock time.
- Ignoring cold-cache behavior for object-store workloads.
- Ignoring memory and decode volume.
- Publishing results without reproducibility instructions.
- Treating benchmark competitors as fallback engines.

## Example Codex prompt fragment

When creating benchmarks, include this instruction:

"Use the Benchmarking skill. Include dataset shape, engine versions, hardware/runtime context,
cold/warm cache notes, and metrics beyond wall time. Do not make performance claims without
reproducible measurements."
