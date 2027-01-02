# Shared execution, planning and production readiness

**Decision of January 1, 2027.** Finish the shared computational work, then
improve decisions across whole queries. Start correcting resource evidence
immediately. Exercise independent correctness controls with every change.
The [phase plan](phased-execution-plan.md#current-execution) is the sole
working checklist. This document defines the delivery contracts for the
review of `0577041` and its successors. The assessment of 8.2 out of 10 and
the proposed milestones express engineering priorities. They confer no
certification, competitive status or release approval.

## How to use this roadmap

Series names identify work within [existing contracts](phased-execution-plan.md#required-contracts-and-scheduled-investigation-owners).
They leave the canonical phase IDs, [RFC ownership](rfc-phase-traceability.md),
[CG-1 through CG-23](phased-execution-plan.md#competitive-engine-track),
external 100M screens and earlier retention decisions intact. Update the
phase checklist as controls pass. Move completed evidence to the
[ledger](phased-execution-completed-ledger.md#recent-completed-session-ledger).
A new implementation must identify the decision it extends or replaces, its
owner, invariants, diagnostics and a removal criterion for any temporary path.

### Review coverage and verification

Each numbered section has a starting point and a control to carry into its
owning series. Use the [active checklist](phased-execution-plan.md#current-execution)
for completion status. A link to source establishes where to start looking.
Only execution evidence establishes which consumers benefit.

- Item 20 carries the [Series 4 contracts](universal-physical-execution-parity-2027-01-01.md)
  through [5C–5H](universal-execution-efficiency-2027-01-01.md#7-development-sequence)
  under PERF-01 through PERF-05 and PERF-10. Series 6 follows 5H under PERF-02
  and PERF-10. Series 7A covers CPU kernels and locality across these operators.
- Run resource accounting (8A) and differential correctness (9A) throughout.
  Reliability uses PERF-03, PERF-06, PERF-07 and PERF-09. The later
  [8E addition](#8e-make-the-shared-engine-faster-before-the-next-version-bump)
  precedes the next version bump. It has its own evidence requirements and
  leaves the original 43 section numbers intact.
- Keep PERF-01, PERF-11 and PERF-12 visible in independent acceptance.
  Follow the [platform queue](phased-execution-plan.md#portable-execution-and-platform-integration)
  and existing table contracts separately from local certification.

| Review sections | Series and starting point | Control to carry forward |
| --- | --- | --- |
| 1 | **Item 20 · Review baseline.** [Public boundaries](../release/public-status-matrix.md) | Tie each rating to a dated workload and evidence. Keep subjective scores separate from shipped capabilities. |
| 2 | **5A–5B · Retained work.** [Typed controls](../benchmarks/evidence/shared-computation-2027-01-01/typed.md) | Carry ordered grouping, weighted dictionaries, decimal blocks and source ownership into changed paths with an ineligible control. |
| 3 | **9B · Loss distribution.** [Saved comparisons](../../python/tests/test_engine_roadmap.py) | Recompute losses and recoveries separately on the 109 comparable answers. Preserve ordinary and TPC-H tails, excluded cases and the 111-query decision. |
| 4 | **Series 4 · Unified execution.** [Provider binding](../../python/tests/test_native_shared_provider_binding.py) | Trace equivalent requests through [shared decisions and format responsibilities](#shared-decisions-and-format-responsibilities). Verify native output, ownership and explicit refusal. |
| 5 | **5C–5H · Historical inheritance.** [Mechanism inventory](../benchmarks/evidence/shared-computation-2027-01-01/inheritance.md) | Record original decision, shared owner, physical eligibility, activation, decline, correctness, pressure and displaced work per mechanism. |
| 6 | **5C → 5H · Arithmetic.** [Expression reuse](../../shardloom-vortex/src/local_primitives/native_relational_expression_reuse.rs) | Check conditional demand, ordered errors, decimal width and last use across projections and aggregates on Q01, Q06, Q12, Q14 and independent expressions. |
| 7 | **5D → 5H · Grouping.** [Typed updates](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_typed_updates.rs) | Vary order, cardinality, overlap, grants and dictionary generations. Compare exact unions, remaps and independent measure state against one worker. |
| 8 | **5E → 6C · Join execution.** [Join contributions](../../shardloom-vortex/src/local_primitive_relational_join_aggregate_probe.rs) | Check Q09 and ordinary joins for complete position use. Trace Q05, Q18, Q19 and Q21 restrictions through duplicates, residuals and late errors. |
| 9 | **5F → 7A · Useful CPU work.** [Range dispatch](../../shardloom-vortex/src/local_primitive_relational_ranges.rs) | Separate acquisition, useful contributions and merge work at fixed grants. Keep small work serial. The 90% CPU objective needs an authorized observation. |
| 10 | **5G · Reuse.** [Retained relations](../../shardloom-vortex/src/local_primitive_relational_retained_bind.rs) | Reconcile Q12 and Q17 short deliveries. Test repeated subplans, changing owners, last use, denied credit and temporary bytes through publication. |
| 11 | **5H · Integration.** [Operator evidence](../benchmarks/evidence/shared-computation-2027-01-01/README.md) | Reconcile all eligible surfaces, different representations, first errors, pressure and cancellation. Decide architecture, computation and performance independently. |
| 12 | **6A–6D · Cost-aware planning.** [Production order](../../shardloom-vortex/src/local_primitive_relational_join_order.rs) | After 5H compare estimates to actuals under skew and asymmetric selectivity. Bound legal alternatives and adapt only at safe boundaries. |
| 13 | **7B · Ordering.** [Candidate cutoff](../../shardloom-vortex/src/local_primitives/native_relational_sort_cutoff.rs) | Compare stable global ties, NULLs and offsets against full sorting. Include omitted payload errors, spill and later group contributions. |
| 14 | **7B · Text.** [Dictionary expressions](../../shardloom-vortex/src/local_primitives/native_relational_dictionary_expression.rs) | Count touched labels and owned bytes with sliced and rotated codes, repeated logical labels, invalid UTF-8 and Unicode operations. |
| 15 | **7B · Windows.** [Sharing predicate](../../shardloom-vortex/src/local_primitives/native_relational_window_shared_identity.rs) | Pair compatible and incompatible frames. Cover ranks, running and moving values, offsets, RANGE, ROWS, large partitions, skew and pressure. |
| 16 | **7B · Analytical semantics.** [Quantiles](../../shardloom-vortex/src/local_primitives/native_relational_quantiles.rs) | Compare temporal, nested, statistical, conditional, as-of, recursive and set tasks within declared support. Record deterministic unsupported cases. |
| 17 | **8A · Measurement.** [Reservation checks](../../benchmarks/traditional_analytics/query_surface/reservation_evidence.py) | Verify large then small, reverse and isolated controls. Separate session and allocation peaks, exclusive execution, retained output and unavailable observations. |
| 18 | **8A → 8B · Ownership.** [Retained pressure](../../python/tests/test_native_retained_pressure_binding.py) | Follow credits through producers, queues, scratch, spill, writers and final downstream aliases. Test a small slice of a large backing owner. |
| 19 | **8B · Composed spill.** [Operator recovery](../../shardloom-vortex/src/local_primitive_operator_recovery_tests.rs) | Under one grant and quota combine filter, join, grouping, window, ordering and output. Inject skew, quota exhaustion, merge cancellation and late failure, then retry. |
| 20 | **8C · Concurrency.** [Resident sessions](../../shardloom-vortex/src/resident_concurrent_serving_tests.rs) | Test retained results, queue cancellation, deadlines, shutdown and isolation. Reserve equal-resource 1×4, 2×2 and 4×1 comparisons for authorized measurement. |
| 21 | **8D · Durable output.** [Local publication](../../shardloom-vortex/src/local_primitive_output_publication.rs) | Inject failures around each destination. Verify uncertain outcomes, owned cleanup, source generation, independent readback and restart. |
| 22 | **9A continuous · Differential testing.** [Case generation](../../benchmarks/traditional_analytics/query_surface/corpus.py) | Record seeds, expected complete values or first errors, proof of the path and a minimized failure. Vary surface, representation, partitioning, grants and spill. |
| 23 | **7C and every change · Simplification.** [Provider binding](../../shardloom-vortex/src/local_primitive_relational_provider_plan.rs) | Apply the [5H and 7C review](#review-in-5h-and-7c). Require replacement coverage and preserve specialized advantages. |
| 24 | **7C and every change · Maintainability.** [CI coverage](../release/ci-gate-matrix.md) | Keep contract tests for operator invariants, schema versions, supported builds and deprecation. Check targeted CI against full integration coverage. |
| 25 | **9B · Retention procedure.** [Protocol](../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md) | Keep G223 as reference, G246 as architectural comparison, original grants and order, SQL through Arrow and all 444 answers. An observation alone changes no verdict. |
| 26 | **9B · Supplementary goals.** [Scorecard checks](../../python/tests/test_engine_roadmap.py) | Recompute ratios and tails against each comparable cohort. Report unexplained regressions and verify zero external execution independently. |
| 27 | **9B · Benchmark breadth.** [Measurement policy](../skills/benchmarking.md) | After authorization freeze separate tracks by workload, hardware, scale and distribution. Keep repeated studies separate from engineering retention. |
| 28 | **9B and 12 · Differentiation.** [Adoption review](adoption-commercial-readiness-friction-reduction.md) | Demonstrate at least three user-relevant advantages across preparation, repeated use and delivery. Publish conditions and break-even points. |
| 29 | **10A · Inspection.** [Plan inspection](../../python/src/shardloom/_frame_inspection.py) | Test logical, optimized and physical plans where available. Keep estimates explicit about uncertainty and prove inspection preserves the declared inspection boundary without executing the query or external effects. |
| 30 | **10A · SQL and DataFrames.** [Public context tests](../../python/tests/test_public_context.py) | Exercise typed parameters, lazy plans, prepared and streaming requests, materialization and closure through installed examples. |
| 31 | **10A · Diagnostics.** [Human errors](../../python/tests/test_human_errors.py) | Check code stability alongside operation, input, observed constraint, alternatives, retained validity, cleanup and retry advice. |
| 32 | **10B · Documentation.** [Quickstart tests](../../python/tests/test_public_quickstart.py) | Run release-specific examples for onboarding, migration, Arrow, pressure, troubleshooting, deployment and extension workflows. |
| 33 | **9C · Local certification.** [Workload matrix](../release/production-certification-workloads.json) | Pin one candidate and refresh all ten categories. Close fault tolerance, memory and benchmark gaps, verify rollback and obtain explicit approval without widening claims. |
| 34 | **10B · Packaging.** [Version sources](../../scripts/check_workspace_version_sources.py) | Compare installed native, CLI and package identity with revision, features, compatibility and capabilities. Exercise the supported Windows subprocess distribution. |
| 35 | **10B · Upgrade and rollback.** [Schema stability](../../scripts/check_v1_api_schema_stability.py) | Use prior plans, datasets, receipts, checkpoints, fitted state, indexes and manifests. Verify migration, explicit rejection or rebuild in each direction. |
| 36 | **10C · Standard integrations.** [Client contracts](../reference/connected-programming.md) | Use independent clients to verify types, NULLs, streaming, cancellation and close. Certify only tested combinations. |
| 37 | **11A · Portable workers.** [Publication](../../shardloom-cli/src/portable_worker_publication.rs) | On an approved host interrupt work, race retries, verify selective reads and durable output, and reconcile independent readback and host accounting. |
| 38 | **11A · Foundry.** [Proof of use](../../scripts/foundry_proof_of_use.py) | In an approved enrollment test incremental replacement, interrupted transactions, checkpoint recovery, quota and managed Iceberg readback against full recomputation. |
| 39 | **11B · Lakehouse.** [Snapshot tests](../../shardloom-vortex/src/universal_format_io/demanded/table_iceberg_manifest_tests.rs) | Check snapshot identity, generation changes, pruning, schema evolution, throttling and publication under each deployment contract. |
| 40 | **11C · AI workflows.** [Consumer tests](../../python/tests/test_ai_data_workflows.py) | Verify point-in-time features, splits, search quality, early termination and cleanup. Measure consumer delivery and scale only when authorized. |
| 41 | **12 continuous · Independent validation.** [Evidence criteria](#12-adoption-and-sustainability) | Obtain external reproduction, correctness and deployment experience with the environment, exclusions, limitations and migration records. |
| 42 | **12 continuous · Contributors.** [Maintainer guidance](../legal/contributor-policy.md) | Record ownership, backup review, onboarding, triage, compatibility and regression response under maintainer-directed governance. |
| 43 | **12 continuous · Economic value.** [Adoption and costs](#12-adoption-and-sustainability) | Account for preparation, repeated compute, memory, storage, delivery, recovery and operator effort on a declared workload. Identify assumptions behind cost comparisons. |

Treat the local candidate's existing required guarantees as `required_for_v1`
within its declared envelope. Use `v1_candidate_pending_feasibility` for new
comparative tasks until they have a supported equivalent. Additional platforms
and speculative functionality remain `deferred_out_of_v1` for that candidate.
The scorecard is `documentation_only`. Unsupported semantics and unfunded
states remain an explicit `unsupported_boundary`. These classifications do
not change the scope of any published package.

## 5 Shared computation

SQL, DataFrames, CLI, typed and embedded Rust callers and workflows lower
equivalent operations to one logical plan and the shared native binder.
Adapters and resident or prepared inputs provide physical values and
capabilities. The plan selects specialized expression, predicate, join,
membership, grouping, reduction, ordering and window kernels. PulseWeave
schedules the pipeline. Capillary work units, adaptive admission and the
[live memory authority](../rfcs/0044-resident-runtime-resource-ownership.md)
govern in-flight and retained ownership. Results can pass to another native
consumer, Arrow, a DataFrame or a writer. Vortex remains the native execution
and highest-fidelity persistence target.

Preserve metadata answers, pruning, supported encoded access and late
materialization. Keep file adapters, readers, codecs, storage encodings,
writers and dependencies unchanged in Series 5. Do not add another engine,
scheduler, forced full expansion, global result cache, unconditional
fusion or an additional general input pass. Grant increases, extra workers
and benchmark-specific dispatch cannot substitute for a computational fix.

Use the [historical review](architectural-performance-review-2026-12-30.md)
and [inventory](../benchmarks/evidence/shared-computation-2027-01-01/inheritance.md)
for numeric, encoded, predicate, expression, group, join, DISTINCT, ordering,
string, scheduling, memory and delivery mechanisms. Trace the original
implementation, decision, current caller and every compatible consumer.
Record fully inherited, partially inherited, missing, superseded, previously
rejected or storage-specific status. For each gap name its shared owner.
Retain rejections until the mechanism or the underlying evidence changes.

Follow the [Series 5 controls](universal-execution-efficiency-2027-01-01.md#6-acceptance-and-verification).
For each transfer require positive production activation, a deliberate decline,
independent complete results and errors, pressure and cancellation recovery,
work counts before and after including displaced work, and applicable public
entry points. Keep architectural inheritance, computational savings and the
authorized complete workflow decision separate. No source name, elapsed time
or query identifier participates in eligibility.

### Shared decisions and format responsibilities

**Share every decision that has the same semantic and physical requirements.**
Keep the implementation that best fits the available representation.
A format supplies facts, supported operations and their physical costs. The
shared planner decides what work is necessary, then admits an implementation
under the caller's validation, ordering, ownership and resource constraints.

| Boundary | What the engine can share | What the format must establish or perform | Current evidence and next check |
| --- | --- | --- | --- |
| Metadata | Represent cardinality, typed extrema and NULL counts with scope, provenance and confidence. Evaluate predicates against those facts. | Parse headers and footers, map physical fields to logical types and verify statistics, units and coverage for this generation. | [Region proofs](../../shardloom-vortex/src/universal_format_io/demanded/statistics.rs) can exclude a region for `amount > 1000` given a trusted upper bound of 800. Test missing, inexact and incompatible statistics. An estimate alone cannot exclude rows. |
| Pruning and retrieval | Select regions and positions, compare complete and deferred retrieval, price key rereads and directories, reserve memory and choose when to gather payloads. | Locate Vortex segments, Parquet pages and chunks, ORC stripes and streams, or Arrow IPC messages. Report legal access granularity, validation obligations and bytes actually read. | [Ranked admission](../../shardloom-vortex/src/universal_format_io/demanded/ranked_admission.rs) checks the cost before consuming a producer. Compare clustered, scattered and dense winners, uncertain extents and insufficient credit. |
| Compression and physical values | Reuse the same codec, allocator, cancellation checks and funded scratch where the contracts match. Check bit unpacking, dictionary lookup, run handling, validity bitmaps, numeric conversions, buffer reuse and SIMD kernels. | Verify frame boundaries, bit order, offsets, packing, nested layout, parent validity, dictionary generation, limits and corrupt input. Retain specialized access when it can preserve an encoding or avoid work. | [IPC memory](../../shardloom-vortex/src/universal_format_io/demanded/ipc_memory.rs) and [ORC admission](../../shardloom-vortex/src/universal_format_io/demanded/orc.rs) both use Vortex Zstandard with reserved allocation and cancellation checks. Each owns its workspace. Check malformed frames, allocation refusal and cancellation before sharing further work. |
| Writing and publication | Share sampling, encoding objectives, dictionary suitability, batching, memory admission and fanout planning for compatible destinations. | Each writer chooses a supported physical representation, serializes its layout, headers and footer, and preserves or reports any metadata loss. Keep publication guarantees per destination. | [Writer decisions](../../shardloom-vortex/src/writer_physical.rs) and [prefix observations](../../shardloom-vortex/src/writer_physical/prefix.rs) already share bounded numeric evidence. Vary chunk boundaries and projection. A prefix cannot stand in for a complete sample. Check independent readback of real files. |

For example, the [ranked retrieval controls](../benchmarks/evidence/physical-parity-2027-01-01/README.md#ranked-retrieval)
sort 65,536 rows with 64 payload fields. A limit of four after an offset of
three needs seven winning positions. The [saved observations](../benchmarks/evidence/physical-parity-2027-01-01/ranked.csv)
count payload rows delivered **before** the offset. All four return the same
four ordered rows.

| Input | Clustered payload rows | Scattered payload rows | Physical obligation in this control |
| --- | ---: | ---: | --- |
| Vortex | 7 | 7 | Gather selected values through the native sort payload path. |
| Parquet | 7 | 7 | Read the necessary chunks for selected positions. |
| ORC | 7 | 7 | Pay for the complete projected streams in each winning stripe. |
| Arrow IPC | 8,192 | 57,344 | Retrieve one or seven whole messages using the current indexed reader. |

Compare winning positions, payload rows, physical bytes, temporary work
and live owners separately. Equal row counts can hide different read costs.
A dense request can favor full projection on all four inputs. Verify
[unfunded stripes and changed generations](../../shardloom-vortex/src/local_primitive_relational_source_demand_orc_ranked_tests.rs)
and [indexed message boundaries](../../shardloom-vortex/src/local_primitive_relational_source_demand_indexed_tests.rs)
independently of ranking.

#### Review in 5H and 7C

**5H inventories every remaining format-specific implementation** across
the supported inputs and destinations. Split mixed responsibilities first.
For each one, record the caller, decision owner, representation, proof and
resource requirements, applicable consumers, actual work, positive case,
deliberate refusal and one of the following actions. Record unresolved
evidence explicitly in the [inheritance inventory](../benchmarks/evidence/shared-computation-2027-01-01/inheritance.md).
Keep all adapter, codec, file layout and writer changes outside Series 5.

| Classification | 7C action and completion evidence |
| --- | --- |
| Physically necessary | Retain the specialized implementation. Name the framing, layout, validation or ownership constraint and show the counterexample that requires it. |
| Reusable computational kernel | Expose one implementation to all compatible consumers. Prove activation on equivalent representations, including another input where supported. Keep a deliberate incompatible case. |
| Duplicated optimization decision | Move policy into the shared owner. Compare plans under identical capabilities, then vary one physical fact and explain the changed selection. |
| Historical execution path | Retire only after its successor covers equivalent results, errors, public entry points, pressure, cancellation and specialized advantages. Record which code and tests replace it. |

Schedule changes inside adapters or writers separately after this review.
The shared engine continues to own planning, execution, scheduling, memory
and result delivery. Vortex remains the native persistence target.

**New format check.** Start with the [independent message provider](../../shardloom-vortex/src/universal_format_io/demanded/contract_tests/message_projection.rs)
as a narrow example of capability admission and recovery. For an additional
format, list the format-specific code required and demonstrate that its
proven facts and operations reach the existing planner, predicates,
arithmetic, joins, aggregation, ordering, parallel execution, memory grants
and result delivery. Withhold one capability and verify the narrower legal
route or explicit refusal. Check cancellation, final release and independent
values. A second join strategy, aggregate engine, scheduler or optimization
policy required solely by the format is an open architectural gap. A test
provider alone cannot establish production support.

## 6 Cost-aware and adaptive planning

[Existing optimizer reports](evidence-aware-logical-optimizer.md) are useful
for checking reasoning. A planning change must reach the production plan and
affect a completed operation. Follow [RFC 0016](../rfcs/0016-optimizer-adaptive-execution-runtime-filters-skew.md)
and use the [connected join binder](../../shardloom-vortex/src/local_primitive_relational_join_order.rs)
and [cost owner](../../shardloom-vortex/src/local_primitives/native_relational_join_cost.rs)
as the first comparison. Preserve small-plan and unknown-input behavior.

| Delivery | Implementation contract | Proof and refusal |
| --- | --- | --- |
| 6A | Carry exact facts, estimates and unknowns separately. Bind source generation, field or complete key, covered coordinates, confidence and provenance. Include input and post-filter populations, NULL fractions, extrema, uniqueness, distinct counts, density, repeated frequencies, skew, correlation and logical and physical widths. | Reconcile predictions with observed populations on uniform, skewed, correlated and changing inputs. Show how stale, sampled, absent and conflicting facts are treated. No speculative full read. |
| 6B | Compare legal candidates using transparent estimates for CPU, expression work, intermediate multiplicity, hash construction, physical access, allocation, peak overlapping state, parallel opportunity, spill, finalization and delivery. Account for encoded and position consumers. | Preserve the current legal candidate. Explain estimates, uncertainty, deterministic tie resolution, actual populations and resource refusals. Change selectivity while holding physical size constant, then reverse it. |
| 6C | Bound connected alternatives using the 5E legality and validation checks. Test pushdown, projection pruning, constant folding, simplification, repeated expressions and subplans, redundant casts and sorts, combined filters, proven join elimination, semi and anti joins, scalar decorrelation, aggregate pushdown and partial aggregation, Top-K and safe LIMIT propagation. | Compare complete values, duplicates, order, NULLs, effects, hidden validation and first errors with the original legal plan. A cost estimate cannot prove eligibility, eliminate a row or relax validation. |
| 6D | At existing safe boundaries use actual populations to adjust remaining partitions, grouping representation, workers, lookup, independent joins, materialization, spill or scratch. Bound transitions and plan enumeration. | Force underestimates, overestimates and oscillating inputs. Demonstrate a stable choice, no restart of a consumed producer, credit transfer, deterministic cancellation, cheap serial execution and recovery. |

Keep evidence for best and worst plans across changing selectivity and skew.
Bound candidate count, planning work and retained bytes. Include equivalent
physical inputs from different providers. Preserve a reproducible ordinary
plan when the evidence is insufficient. Defer elapsed-time conclusions to 9B.

## 7 Analytical kernels and simplification

**7A.** Extend the shortest shared typed loop that performs the work. Show
what changed in dispatch, sequential access, pointer indirection, validity
words, constant handling, independent arithmetic, vectorizable bounds,
state locality, partition ownership and short-input setup. Inspect arithmetic,
probes, grouping and dictionary access first. Keep portable ThinLTO and the
[compiler decisions](optimized-build-profiles-pgo-benchmark-lane.md). Require
a materially different mechanism before reconsidering native targeting or
PGO. Review generic specialization, inlining, hot and cold code, binary size,
instruction footprint, runtime CPU dispatch, build duration and portability
under the applicable measurement policy.

**7B.** Begin with an admitted public task. Run a second shape and a refusal
for each optimization. Record the evidence where the shared kernel executes.

| Family | Candidate mechanism and independent control |
| --- | --- |
| Ordering and Top-K | Typed multi-key comparison, stable global ties, NULL ordering, offset-aware candidate bounds, deferred gathers, shared order, legal worker merging and external sorting under pressure. Do not discard unfinished local groups whose final rank can change. |
| Text | Reuse validated UTF-8, hashes and prepared patterns. Check dictionary-domain equality, per-label transformations, prefix, suffix and substring operators, encoded comparisons and deferred ownership against Unicode values, reordered codes, NULLs and invalid referenced data. |
| Windows | Check row numbering, ranking, running sums, moving averages, lag, lead, compatible windows, RANGE and ROWS frames with peers, partitions, ordered input, skew, large partitions and constrained grants. Prove reuse of partition boundaries or order and exact incremental frame updates. |
| Analytical semantics | Cover admitted temporal and interval operations, decimal precision, nested and structured values, application-defined values, statistics, quantiles, conditional aggregates, as-of joins, recursion, grouping sets and set operations. Require a real independent task for added scope. |

**7C.** Apply the [5H classification](#shared-decisions-and-format-responsibilities)
to each remaining format-specific responsibility. At every series boundary
list duplicate physical decisions, capability tests, policy switches,
overlapping kernels, metrics, allocations, legacy experiments and broad
modules. Consolidate orchestration and eligibility.
Preserve proven specializations and remove the old path only after equivalent
positive, negative and pressure coverage. Document invariants, a small testable
interface, versioned diagnostics and the deprecation procedure. Run targeted
CI and integration suites, documentation checks, clean contributor builds and
dependency compatibility checks. Record changes in build cost only under the
applicable measurement policy.

## 8A Reservation evidence

The [5B correction](../benchmarks/evidence/shared-computation-2027-01-01/memory.md)
applies immediately. The same session pool can outlive many requests. Its
repeated 1,130,040,348-byte high-water mark cannot be assigned to each
individual request. Do not rewrite archived observations or treat cumulative
value construction as peak retention.

Follow [pool admission](../../shardloom-exec/src/live_memory.rs) through the
[resident snapshot](../../shardloom-vortex/src/resident_session.rs),
[frozen result](../../shardloom-cli/src/execution_resources.rs) and
[collection check](../../benchmarks/traditional_analytics/query_surface/reservation_evidence.py).
Record session lifetime peak and allocation peak separately. Attribute a
peak to one operation only when a verified exclusive interval spans exactly
one admission and completion. Capture the retained balance when the pool
resets the peak. Keep the earlier caller snapshot separate. Show incremental
growth above the admitted balance, total retained at completion, isolated
output where measurable, post-release ownership, process RSS with its sample
boundary and known exclusions. A replacement allocation can reuse released
credit. Net growth alone cannot reveal all allocations.

Run large then small, small then large and fresh sessions for each size.
Check results independently. Verify retained aliases, a failed admission,
cancellation, release, retry and any intervening readmission. Across the
full pipeline trace backing allocations through source, dictionary, mask,
selection, scratch, index, group, range queue, reorder buffer, spill, writer,
retained output and downstream consumer. A small slice holds the full
backing lease until the final physical reference drops. Charge aliases once.

Validate every required field against the declared schema version, including
worker aggregation. Reject missing, duplicate, extra, malformed and mixed
records. Preserve the difference between a measured zero and unavailable
evidence. Replay the archived schema with its original field set. A
diagnostic record cannot authorize a physical decision or a larger grant.

## 8B to 8D Reliability

**8B.** Compose selective filter → join → grouped reduction → window →
global order → bounded output using one memory grant and storage quota.
Start at the [native join](native-join-pressure-2026-10-08.md) and
[aggregate pressure contracts](native-aggregate-pressure-2026-10-07.md).
Record live overlap, storage usage, spill runs and residual files. Exercise a
single dominant key, millions of groups, many tiny runs, long variable-width
values and overlapping reader and merge ownership. Exhaust the quota, cancel
during merge, fail a late read and interrupt output. Require the original
diagnostic, owned cleanup, balances and a subsequent complete result in the
same session. Keep quantile or window rank indexes and complete list or
string results bounded where supported. Where resident state is mandatory,
reject insufficient admission deterministically before exhaustion. Synthetic
payload fixtures cannot establish actual query spill.

**8C.** Ordinary sessions remain serialized. Exercise the explicitly bounded
concurrent [resident session](../../shardloom-vortex/src/resident_session.rs)
with short queries, simultaneous joins, ingestion plus analytics, concurrent
preparation, retained results, slow consumers, expiring deadlines, queued
cancellation, shutdown and worker failure. Check isolation, ordered delivery,
drain and recovery. When measurement is authorized compare one four-worker,
two two-worker and four one-worker requests with equal total resources.
Separate queue, execution and delivery distributions, P50/P95/P99,
throughput, peak ownership, admission refusals and fairness by workload.

**8D.** Follow [RFC 0017](../rfcs/0017-fault-tolerance-cancellation-recovery.md)
at each local destination. Inject failure before and after staging, rename,
durability acknowledgement and receipt publication. Report machine-readable
per-destination committed, failed or uncertain outcomes with generation,
retained result validity, cleanup and supported retry action. Reopen each
output independently. Clean only owned temporary artifacts. Show restart
without silently replaying consumed producers or damaging another output.
Per-file publication allows partial multi-destination visibility. Atomic
multi-destination commit would require a separate transaction design and
acceptance decision. Real Vortex payload readback and placeholder artifact
evidence have different scopes under CG-3.

## 8E Make the shared engine faster before the next version bump

**P0, January 2 addition.** Beat the strongest comparable earlier ShardLoom
execution with the integrated shared engine. Inheritance establishes what
the engine can do. The goal here is to discover and eliminate work that even
the fastest historical implementation still did. Collect candidates from
5E onward. After the planner, kernel and reliability changes, optimize their
combined behavior before advancing the version. Run 9A throughout.

8E owns the [31 earlier Vortex gains with Parquet losses](../benchmarks/evidence/shared-computation-2027-01-01/retrials.md)
and their [screening record](../benchmarks/evidence/shared-computation-2027-01-01/retrials.csv).
Review each against the integrated engine. Some mechanisms already have a
successor. Separate shared computation from reader changes and test each
remaining hypothesis independently. Earlier phases can supply evidence
without reopening the original decision. Continue to look beyond these
trials for larger gains across all four inputs.

Use the [Vortex capability review](vortex-compute-review-2027-01-02.md)
to separate trials feasible on the pinned provider from those that need
a coordinated upgrade. A version change alone cannot establish a new
optimization. Compare the shared operation with and without the proposed
mechanism on one provider revision, then check every applicable input.

| Investigation | Evidence and action |
| --- | --- |
| Establish the comparison | Pin the candidate revision, ordinary installed builds, corpus, input generations, query order, clock, correctness scope, worker and memory grants. Identify the strongest eligible historical *complete* run for each input under those conditions. Keep G223 as the official accepted performance reference and G246 as the architectural comparison. Preserve informational runs separately. Never construct a synthetic baseline from unrelated query minima. |
| Find fresh opportunities | Rank whole-query losses, including queries outside TPC-H, before offsetting them with gains. Look for work common to all four inputs even when their timings agree. Trace cardinality errors, probes and fanout, repeated subplans, arithmetic passes, short deliveries, temporary bytes, state merges, ordering and final delivery to the responsible shared owner. Test several data shapes and deliberate declines. |
| Improve the shared implementation | Try new strategies across operator boundaries. For example, avoid producing an intermediate by transferring its proven domain to the next consumer, or reduce useful work per result by combining compatible operations. Compare against the best eligible specialized kernel as well as ordinary execution. Keep whichever physical implementation serves the proven domain best. Share the decision across all eligible public surfaces. |
| Reconsider past losses | Use the [historical inventory](../benchmarks/evidence/shared-computation-2027-01-01/inheritance.md) and [original decisions](../benchmarks/overall-workload-2026-12-22/README.md). Preserve the original verdict, costs and revision. Identify the specific new proof, binding, ownership, representation or cost change that removes the old limitation. Test that hypothesis independently and record a fresh result. A framework rename or the passage of time cannot reopen a trial. |
| Check resource efficiency | Record useful work, cumulative construction, peak simultaneous leases, retained output, queue and spill pressure, and displaced work. Check cancellations, failed admission and recovery. With separate authorization measure CPU use, worker balance and elapsed time together. Increasing the grant or adding workers cannot establish an improvement under fixed resources. |

**Exit evidence.** Record the previous comparable result, candidate result,
delta, strongest prior input and remaining weaknesses by input and workload
family. Require a strict complete-workflow improvement over the accepted
reference and show that the shared engine surpasses the previous best
comparable execution. Keep the fastest input visible and investigate every
material regression. A tie, fewer counters alone, or convergence achieved by
slowing the leader leaves the objective open. Missing comparable evidence
also stays open. Do not widen eligibility using estimates as semantic proof.

Use the [existing acceptance procedure](universal-execution-efficiency-2027-01-01.md#performance-decision-when-authorized)
when separately authorized. Reuse qualifying evidence for the identical
candidate and scope. The 5E informational pass cannot close this item.
Record departures from the established conditions and leave incomparable
results separate. The official retention rule, independent 9B and 9C
decisions, package versions and release authority remain unchanged.

## 9A Correctness

Apply [RFC 0015](../rfcs/0015-correctness-semantics-differential-testing-fuzzing.md)
to every package. Save seeds, generated inputs, declarations, expected values
or errors, actual complete results, execution certificates, grants and the
first differing operation. Reduce discovered failures into checked-in
regressions. Independent scalar code or external test oracles supply
expectations only. Require `fallback_attempted=false` and
`external_engine_invoked=false` throughout ShardLoom execution.

1. Generate valid typed combinations of joins, filters, expressions,
   aggregation, windows, nested subqueries, sets, ordering, LIMIT, OFFSET,
   NULLs and decimal arithmetic. Compare schema, multiplicity and every
   value. Enforce declared ordering and the applicable floating-point policy.
2. Repeat equivalent operations through SQL, DataFrames, CLI, Rust and typed
   callers, with resident, direct and prepared data. Vary aliases, legal
   input permutations, batch boundaries, partitioning, representation,
   dictionary order, skew, worker count, budget and supported spill.
3. Include empty and all-NULL inputs, empty groups, duplicate keys, signed
   extrema, decimal overflow, non-finite floats, time zones and temporal
   boundaries, wide rows, skew, late failure, cancellation and retry.
   A successful result alone cannot prove the intended kernel executed.

## 9B and 9C Independent acceptance

[5C verification](../benchmarks/evidence/shared-computation-2027-01-01/arithmetic.md)
and the separately authorized [single timing observation](../benchmarks/overall-workload-2026-12-22/shared-arithmetic-consumers/README.md)
are recorded. No 9B performance decision was authorized. The 9C validator
now distinguishes qualification of one workload from product readiness.
The actual release candidate and its operational evidence remain open.

The January 2 authorization covers one isolated informational pass after
installed 5E verification and before 5F. Keep all 444 checks, with no
repeats, profiling or performance decision. G247 remains informational.

**9B. Performance acceptance is paused.** Retain the [official workflow](universal-execution-efficiency-2027-01-01.md#performance-decision-when-authorized)
and the [measurement policy](../skills/benchmarking.md). G223 is the accepted
performance reference. G246 is the architectural comparison with a dropped
performance result. Preserve hashes, grants, statement order, first calls,
independent answers, the unchanged SQL-through-Arrow boundary and the
single-pass decision across all 111 queries on four inputs. Keep every
regression visible, including changes to the fastest input. The 90% CPU
objective remains open. Require separate authorization for timing, CPU and
worker profiling, repeats and additional measurement tracks.

### Distribution and supplementary goals

These are calculations from saved [G223](../benchmarks/overall-workload-2026-12-22/shared-sealed-dimension-matches/cases.csv)
and [G246](../benchmarks/overall-workload-2026-12-22/shared-representation-parity/cases.csv)
rows. Select `common=True`, compare `ShardLoom_sql_to_arrow_ns` with the
corresponding reference column, and divide sums over the same cases. The
common set contains 21 TPC-H and 88 other cases. The four-reader answer gate
still requires all 444 checks.

| Whole-workflow measure | G223 | G246 | Supplementary objective |
| --- | ---: | ---: | --- |
| Ratio to DuckDB | 1.265× | 1.298× | ≤1.00× |
| Ratio to DataFusion | 1.386× | 1.423× | ≤1.00× |
| Ratio to Polars | 1.607× | 1.650× | Consistently competitive on comparable tasks |
| TPC-H ratio to DuckDB | 1.954× | 2.033× | ≤1.00× |
| Above twice DuckDB, all common | 37/109 | 38/109 | ≤5% |
| Above twice DuckDB, other cases | 24/88 | 24/88 | ≤5% |
| Faster than DuckDB | 39/109 | 33/109 | Preserve individual advantages |
| TPC-H net difference from DuckDB | +665 ms | +720 ms | Report the subset separately |
| Other cases, net difference from DuckDB | +191 ms | +243 ms | Track both losses and gains |
| All common cases, net difference from DuckDB | +856 ms | +964 ms | Reconcile with the subset sums before rounding |

For G223, TPC-H accounts for 77.7% of the net difference and 50.7% of the
sum of positive differences. Outside TPC-H the slower cases lose about
659 ms and the faster ones recover about 468 ms. The resulting net
difference of 191 ms conceals both populations.

| Saved G223 family | Net difference from DuckDB, ms | Primary check |
| --- | ---: | --- |
| Selective joins and late payloads | +423 | 5E, 6C |
| Repeated inputs and subqueries | +211 | 5G, 6C |
| Direct joins, outer joins and fanout | +165 | 5E, 5F |
| Decimal and conditional reductions | +87 | 5C |
| Lookups and filters | +53 | 5E, 7A |
| Grouping and DISTINCT | +45 | 5D |
| Windows | +7 | 7B |
| Sets | −11 | 5G |
| Wide scans | −35 | 5G |
| Top-K | −89 | 7B |

Grouping whole queries by `focus` sets investigation priorities. It cannot
attribute elapsed time to a kernel. At fixed reference values,
`1 − reference sum / ShardLoom sum` gives required reductions of about
20.9%, 27.8% and 37.8% to match DuckDB, DataFusion and Polars overall,
and 48.8% and 59.5% to match DuckDB and Polars on TPC-H. These are
arithmetic targets. Require 444/444 answers, zero external execution and
zero unexplained material regressions. No scorecard changes the retention
rule or permits a superiority claim before CG-5 and CG-6.

After separate authorization declare additional protocols for TPC-H,
TPC-DS, ClickBench, Join Order Benchmark, Star Schema Benchmark, ETL,
interactive reuse, constrained and out-of-core workloads, concurrency,
small inputs, large ingestion, prepared versus direct execution and complete
transformation through output. Declare scale, skew, hardware, equivalent
conditions, repetitions and uncertainty separately from the frozen pass.
For leadership require reproducible lifecycle advantages in at least three
of constrained analytics, repeated native computation, ingestion through
reuse, mixed inputs, predictable resource use and integrated AI preparation.
Include preparation and the reuse count required to recover it.

### Local production decision

**9C.** At intake the [workload declarations](../release/production-certification-workloads.json)
give `local_file_etl_v1_candidate` seven scoped passes. Fault tolerance,
memory and backpressure, and benchmark evidence remain blocked. Operational
and release approval are outstanding. Apply the [preview exit criteria](../release/production-certification-gate.md#local-engine-preview-exit-criteria)
on one identified candidate. Freeze workload, formats, platforms, resource
envelope and limits. Refresh all ten categories on that candidate.

| Declaration key | Intake | Evidence required for the same release candidate |
| --- | --- | --- |
| `runtime_execution` | Scoped pass | Complete declared workflow on each supported installation |
| `correctness` | Scoped pass | Independently verify full results and errors |
| `native_io_certificate` | Scoped pass | Verify inputs and read back real native output payloads |
| `execution_certificate` | Scoped pass | Reconcile the native execution path and absence of delegation |
| `fault_tolerance` | Blocked | Inject failures and verify cleanup, restart and recovery |
| `memory_backpressure` | Blocked | Exercise pressure and slow consumers under the declared grants |
| `benchmark` | Blocked | Collect authorized operational evidence within the workload envelope |
| `security_governance` | Scoped pass | Match release, governance and security evidence to this scope |
| `release_api_stability` | Scoped pass | Test installation, upgrade, rollback and supported interfaces |
| `unsupported_diagnostics` | Scoped pass | Verify explicit diagnostic codes for out-of-scope operations |

Document support obligations and require operational and release approval.
Do not inherit an older artifact's status without matching its scope and identity.

The [certification validator](../../scripts/check_production_certification_gate.py)
separates declaration validity, individual readiness, existence of a
ready workload, whole-product readiness, scoped performance evidence and
global claims. Test one qualified local workload with all other profiles
explicitly blocked, all blocked, malformed declarations and a missing
required category. A mock success can verify the decision logic only.
A local pass grants no global claim or permission to publish.

## 10 Developer experience

**10A.** Build on [diagnostics and inspection](../rfcs/0012-diagnostics-explain-estimate-capabilities.md).
Provide distinct logical, optimized and available physical plans, estimates
with confidence and provenance, and explicitly executed result, memory and
operator reports. Proposed `explain`, `estimate`, `execution_report`,
`memory_report` and `operator_report` spellings require API review.
Inspection must remain side-effect-free. Report unknown, pending or
unsupported facts honestly. Show join strategy, estimated versus observed
populations, representation and encoded work, materialization, credit,
worker participation, spill, applied optimizations and precise declines.

Use one shared decision behind SQL and DataFrame equivalents, typed and
parameterized plans, reusable contexts, prepared queries, streaming and
notebooks. Verify inference, naming, signatures, type annotations, IDE
discovery, lazy representations, materialization points and result lifetimes.
A stable error code should identify the operation and input, the observed
value and violated limit, supported alternatives, result validity, cleanup
and retry status. Test the human explanation and machine fields together.

**10B.** Execute the first-five-minutes, SQL, DataFrame, DuckDB and Polars
migration, Arrow, large-data, bounded memory, out-of-core, investigation,
preparation, incremental, deployment, troubleshooting and architecture
examples against matching release artifacts in CI. Follow the
[release contract](../rfcs/0024-release-engineering-api-compatibility-packaging.md)
and [compatibility matrix](../release/v1-api-schema-stability.md).
Compare package, native extension and CLI versions with Git revision,
features, runtime capabilities, compatibility levels and saved-state
requirements. A development build can share the 1.4.0 package number with
a different artifact. Exercise the installed Windows subprocess distribution
as well as supported macOS and Linux packages.

For public APIs, saved plans, prepared datasets, receipts, checkpoints,
fitted state, search indexes and portable manifests, test actual previous
artifacts in both upgrade and rollback directions. Document migration,
deterministic rejection or an explicit rebuild for incompatible state.

**10C.** Verify Arrow and PyArrow, NumPy, pandas and Polars interchange,
ADBC, DB-API, Jupyter and embedded clients. Add SQLAlchemy, dbt and BI
coverage where the use case justifies it. For each declared independent
client verify types, NULLs, streaming, early termination, cancellation,
closure and ownership. A client is an integration boundary. Execution stays
native.

## 11 Platforms

**11A.** Preserve the [existing host sequence](native-serverless-execution-2026-11-08.md)
and [optional Foundry contract](native-foundry-integration-2026-10-25.md)
under [RFC 0036](../rfcs/0036-foundry-integration-pack-availability-surface.md).
Local worker fixtures cannot establish live host verification or billed usage.
On an explicitly approved host check selective remote ranges, interrupted
workers, competing attempts, durable output, independent readback, generation
and actual host accounting. Document installation, restart and recovery.

In the intended Foundry enrollment verify the installed package and actual
transform, multi-file input, snapshots, increments, retractions, replacements,
transaction interruption, checkpoint recovery, cancellation, memory and
storage quota failures. Reopen managed Iceberg output independently and
compare the complete result with full recomputation. Preserve the CG-18,
CG-21 and CG-23 boundaries and the separate local release gate.

**11B.** Require a declared workload per table and object-store family.
Test consistent snapshots, remote range access, generation changes, manifest
and partition pruning, schema evolution, explicit credential-provider
integration, throttling, retries, transaction-aware publication, independent
readback and cost visibility. Real credentials, remote writes and host
provisioning require explicit authorization.

**11C.** Preserve [AI workflow correctness](native-ai-data-workflows-2026-10-24.md)
for model-ready typed batches, deterministic training and validation splits,
point-in-time joins, fitted transformations, vector columns, filtered vector,
lexical and hybrid retrieval, PyTorch and Hugging Face handoff. Verify
early termination and cleanup. Once separately authorized measure consumer
throughput, memory ownership, first batch, retrieval latency, recall, ranking
quality and preparation cost at declared scale. Keep the platform and
[workflow prerequisites](phased-execution-plan.md#ai-workflow-acceptance)
visible.

## 12 Adoption and sustainability

Track independent benchmark reproduction, complete external correctness
checks, real applications and deployments, reproducible examples, reported
limitations, user investigations and migration case studies. Preserve failed
and divergent reproductions. Record the environment, version, evidence
author and scope. Internal runs cannot be counted as independent adoption.

Respect [maintainer-directed contribution intake](../legal/contributor-policy.md).
Document module ownership, onboarding, backup coverage, independent review,
issue triage, migration policy, release schedules and regression response.
For each supported business workflow record infrastructure and recovery
cost, peak memory and storage, preparation amortization, CPU consumption,
first useful result, repeated cost, deployment complexity and developer
effort. Use actual independent evidence and disclose missing costs.

The review recommends spending 25% of engineering effort on shared execution,
20% on planning, 15% each on CPU and reliability, 10% each on correctness
and developer experience, and 5% on ecosystem work. Reassess the balance
after shared execution and local certification. The proposed progression
requires complete computational inheritance, then stronger planning and CPU
use, competitive results on complex queries, certified recovery, developer
usability, independent deployment and finally sustained leadership across
the declared scope. No numeric rating follows automatically from a merge.

## Verification entry points

Run `python -B -m unittest discover -s python/tests -p test_engine_roadmap.py`
to verify the review coverage, competitive gates, certification categories
and historical scorecard against the saved records. Use the checks below
for each implementation.
Require actual test discovery, retain failures and record the exact artifact,
configuration and feature set. Run the workspace checks from [AGENTS.md](../../AGENTS.md)
and the [native procedure](../benchmarks/evidence/physical-parity-2027-01-01/README.md#integrated-verification)
for affected code. Keep diagnosis and release evidence separate.

| Target | Local entry points and expected boundary |
| --- | --- |
| 5–8 | `cargo test -p shardloom-plan adaptive_optimizer_memory_foundation_is_report_only`, `cargo test -p shardloom-cli --test adaptive_optimizer_memory_snapshots --test cg14_memory_runtime_hardening_gate` and feature-enabled native operator tests. Report-only checks verify existing limits. Production selection needs additional completed evidence. |
| 8A and 9A | `PYTHONPATH=python/src:python/tests:scripts python -B -m unittest test_query_surface_evidence test_native_retained_pressure_binding` with the intended native library required. Run the installed reservation, operator and independent analytical controls described in the [evidence directory](../benchmarks/evidence/shared-computation-2027-01-01/README.md). |
| 8E | Review the [active pre-version checklist](phased-execution-plan.md#shared-engine-optimization-before-the-next-version-bump). Require comparable integrated evidence of a new best result before closing it. |
| 9C | `python -B scripts/check_production_certification_gate.py`, `python -B scripts/check_release_architecture_tracker.py --allow-blocked` and `python -B -m unittest discover -s python/tests -p test_release_scripts.py -k production_certification`. The additional `--require-production-ready-workload` gate must fail on the all-blocked declarations. |
| 10 | `python -B scripts/check_user_surface_graduation_matrix.py`, `python -B scripts/check_python_user_surface_completion.py` and `python -B scripts/check_v1_api_schema_stability.py`. Require installed-package and independent-client proof before changing public support. |
| 11–12 | `cargo test -p shardloom-cli portable_worker` and the [platform checks](phased-execution-plan.md#portable-execution-and-platform-integration). Retain local-only labels until approved host, enrollment, consumer and external reproduction evidence exists. |

This roadmap does not authorize timing, profiling, deployment, publication,
new dependencies or changing the project's governance.
