# Series 5 — Universal execution efficiency

**Active under item 20, January 1, 2027.** The [phase plan](phased-execution-plan.md#series-5--universal-execution-efficiency)
owns the checklist. This plan supersedes the prior Series 5 proposal in full.
[Series 4](universal-physical-execution-parity-2027-01-01.md) reached shared
operators and direct aggregation across the declared controls. Series 5 asks
how much work those operators do to consume equivalent inputs.

## 5.0 Mission and scope

Make the shared analytical engine efficient across delivery boundaries,
representations and resource grants. When two computations have equivalent
physical access, validation, coordinates, ownership, order and resources,
they should have the same execution opportunities. A stronger physical proof
can legitimately avoid work. Preserve exact metadata, pruning, encoded
reduction, borrowing, selected access and direct joined aggregation.

Use existing input adapters unchanged. Individual readers, decoder and
third-party dependency changes, storage encodings, writer implementations
and writer follow-ups are outside this series. Python and Arrow publication
are outside the optimization target. Keep the existing public workflows,
reading, validation, delivery and publication contracts. Use the installed
bindings to verify execution when needed.

SQL, DataFrame, typed, workflow and CLI requests converge on one native
plan. Keep Vortex as the execution representation and highest-fidelity
persistence target. Extend the existing prepared owners and typed kernels
after checking pinned Vortex operations. Keep FileKernel, Chrysalis,
PulseWeave, the existing compute pool, capillary work units, adaptive sizing
and [live ownership under RFC 0044](../rfcs/0044-resident-runtime-resource-ownership.md).
Do not add an engine, scheduler, global cache, common decoded intermediate,
extra input pass or workload-specific dispatch.

Preserve source generation, effects, single consumption, required validation,
error order, multiplicity, NULLs, checked arithmetic, decimal and floating-point
policy, cancellation and deadlines. Decline unfunded optional work before
consumption. Propagate errors after commitment without rereading input.
Preserve `fallback_attempted=false`, `external_engine_invoked=false` and
`claim_gate_status=not_claim_grade`. Observations never authorize execution.

### Evidence that motivates the work

The [independent controls](../benchmarks/evidence/physical-parity-2027-01-01/integrated.csv)
and [G246 measurements](../benchmarks/overall-workload-2026-12-22/shared-representation-parity/pairs.csv)
come from separate executions. Use the first to locate physical differences
and the second to prioritize questions. Neither assigns elapsed time to an
individual operation. No new timing, CPU profiling or worker profiling is
authorized.

In the 22 analytical controls, Parquet and direct Vortex agree on eight
populations for Q01, Q03, Q06, Q09, Q12, Q13, Q14, Q15, Q17 and Q22. Compare
sealed builds, retained build rows, equality probe inputs, direct aggregate
rows, ordinary joined rows, aggregate value rows, finalized groups and
delivered scan rows. Then compare partial groups, partial merges, completed
worker contributions and ordinary joined batches. Eight of the ten differ
between Parquet and Vortex. Across all four inputs nine differ. Q06 changes
on ORC and Q01 agrees throughout.

| Completed work | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q01 aggregate value rows | 4,812,139 | 4,812,139 | 4,812,139 | 4,812,139 |
| Q01 partial groups / merges | 12 / 3 | 12 / 3 | 12 / 3 | 12 / 3 |
| Q03 direct contributions | 25,298 | 25,298 | 25,298 | 25,298 |
| Q03 partial groups / merges | 8,871 / 15 | 7,060 / 3 | 8,871 / 15 | 4,548 / 1 |
| Q03 completed worker contributions | 24 | 12 | 24 | 10 |
| Q12 ordinary joined rows | 25,199 | 25,199 | 25,199 | 25,199 |
| Q12 ordinary joined batches | 117 | 596 | 597 | 596 |
| Q17 completed worker contributions | 16 | 20 | 16 | 19 |

Q01 also agrees on four operator workers, four worker contributions and
four final groups. Q03 agrees on 144,965 intermediate matches, 485,491
validated cells, 16 direct source batches and ten final groups. The
[aggregate owner](../../shardloom-vortex/src/local_primitives/native_relational_aggregate.rs)
counts rows after successful consumption and counts incoming partial groups
at merge. Neither counter measures the work of preparing values. Worker
contributions count merged reports, independent of simultaneous CPU use.
The [join handoff](../../shardloom-vortex/src/local_primitive_relational_join_aggregate_probe.rs)
counts Q12 batches just before ordinary aggregate consumption. IPC had the
lowest recorded Q12 engine time despite 596 deliveries. Batch count alone
does not explain speed.

Engine execution accounts for 96.4% of the recorded G246 direct Vortex
versus Parquet workflow difference overall and 97.4% on TPC-H. Sum each
input's `after_engine_ns` and `after_sql_to_arrow_ns` from the paired records,
then divide the engine difference by the workflow difference. The engine
clock includes acquisition, validation and certification. This comparison
is separate from the G223 retention decision.

The same records show why the review must cover several families. These are
sums of G246 engine milliseconds, rounded only after summing all calls per
family and input. The seven examples cover 103 of the 111 calls per input.
Keep Windows, Sets and Distinct in the complete comparison as well.

| Family | Calls per input | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1,560.62 | 2,789.29 | 1,994.38 | 1,321.15 |
| Joins | 24 | 801.96 | 1,549.67 | 898.96 | 743.50 |
| Grouping | 25 | 741.58 | 1,172.49 | 982.83 | 699.97 |
| Top-K | 9 | 333.37 | 604.96 | 760.97 | 308.56 |
| Filters | 10 | 131.14 | 289.15 | 143.06 | 82.07 |
| Lookups | 9 | 89.59 | 545.47 | 303.93 | 294.21 |
| Wide scans | 4 | 229.28 | 0.71 | 0.45 | 288.18 |

## 5.1 Independent computation boundaries · P0

Start 5A by tracing a value from acquisition to publication. For each link
classify the reason as semantics, ownership, resources, ordering, physical
capability or implementation convenience. Record the actual constraint and
the owner that proves it. Change incidental coupling first.

| Boundary | Existing owner and question | Evidence required to change it |
| --- | --- | --- |
| Input region | [Scan](../../shardloom-vortex/src/local_primitive_relational_scan.rs) owns source coordinates and acquisition. | An independently readable region or held values with correct generation and coordinates. |
| Reader delivery | [Batch admission](../../shardloom-vortex/src/local_primitive_relational_batch_parallel.rs) binds a cursor, replay and possible lending. | Which buffers can be borrowed, split or transferred, for how long, at what concurrent cost? |
| Computation tile | [Native work sizing](../../shardloom-vortex/src/native_work_sizing.rs) chooses bounded work for a consumer. | Selected rows, width, working set and access pattern justify processing part of a delivery or continuing into the next. |
| Execution partition | [Range budget](../../shardloom-vortex/src/local_primitive_relational_range_budget.rs) admits workers and units. | Legal independence, useful work, order and a live grant for each lane and task. |
| Aggregate partition | [Parallel reduction](../../shardloom-vortex/src/local_primitive_relational_scan_parallel.rs) creates and combines partials. | Compatible bound state, merge semantics, state growth and the cost of combining groups. |
| Publication batch | [Range execution](../../shardloom-vortex/src/local_primitive_relational_ranges.rs) orders handoff and release. | Delivery credit, output ownership and completion remain valid for the consumer. |

Preserve prefix, offset, ordering and indivisible acquisition limits. Test
whether small deliveries can advance one open state, whether large deliveries
can be tiled, and whether ordered segments can remain borrowed until their
last use. Finalize completed computation independently when semantics permit.
Do not concatenate by default or set one global size. Keep validated sample
boundaries such as the initial integer count-group density check in
`consume_range_batch` stable when changing tiles.

Use [adaptive work](../../shardloom-exec/src/adaptive_work.rs) with evidence
already held for selected rows and density, projected width, working set,
expression count and complexity, group cardinality, state count and width,
join multiplicity, fragmentation, contiguous runs, expected intermediate
output, reservations and lanes. Keep unknowns explicit. Estimates guide
work shape. Existing leases still pay for allocations, including the full
backing of a slice.

**Exit evidence.** Use identical generated values as single-row, uneven,
ordinary and oversized deliveries, including empty and short tails. Check
answers, ordered errors, cancellation, owner release and actual tile,
partition, partial and publication counts. Explain each remaining difference.

## 5.2 Shared computation isolation · P0

Extend the [physical parity harness](../../benchmarks/traditional_analytics/query_surface/physical_parity.py)
and Rust operator controls. Bind one eligible consumer and capture its
logical domain **after** required upstream selections, transformations,
predicates and validation. Keep a reference to the original prepared
program, expression policy, row order, types, validity and coordinates.
Charge any held ownership, test conversion, selection and scratch under the
same memory authority. Use independent development fixtures.

| Control | Input at that consumer | Delivery boundaries | Lanes |
| --- | --- | --- | --- |
| A | Original physical execution | Original | Original |
| B | Held original values | Original | One |
| C | Flat typed equivalents | Original | One |
| D | Flat typed equivalents | Standardized | One |
| E | Flat typed equivalents | Standardized | Multiple |
| F | Original representation | Standardized where legal | Multiple |

Keep the same prepared consumer for every applicable comparison. A public
in-memory rebind can change eligibility. Record the actual path and exclude
a changed consumer from equivalence claims. Document a refusal when an owner
cannot survive capture or a representation cannot be repartitioned safely.
Never silently flatten F. A held control may use a fresh equivalent execution
state without reopening a one-shot source.

- Compare A with B for acquisition and preparation. If the lane count also
  changes, hold it constant in a matched control or report both effects.
- Compare B with C for representation access and C with D for fragmentation.
- Compare D with E for state construction and merging across lanes.
- Compare E with F for representation at the same multi-lane boundaries.
  Compare matched controls across sources to test downstream convergence.

Extend [existing operator observations](../../shardloom-vortex/src/local_primitives/native_relational_observation.rs)
through [completed physical work](../../shardloom-vortex/src/native_physical_observation.rs)
and [worker deltas](../../shardloom-vortex/src/resident_execution_context.rs).
Keep detailed counters under `native-plan-observation`. Accumulate bounded
local counts and merge once per completed contribution. Avoid shared
increments, locking, logging and allocation per value. Label missing or
truncated evidence. Neither a selected plan nor caller-thread silence
establishes what workers executed. Failure or cancellation cannot certify
successful completion.

| What to distinguish | Completed observations |
| --- | --- |
| Setup and grouping | Consumer invocations, column preparation, typed bindings, group-key preparation, ordinal assignments and reused assignments. |
| Access and arithmetic | Physical value accesses, segment searches, expression evaluations, arithmetic passes, decimal block and sequential updates, numeric state reuse. |
| Intermediate ownership | Temporary arrays, copied bytes, retained backing capacity, peak overlap and release points. |
| Execution and merging | Deliveries, tiles, lane contributions, partial states created, groups merged, repeated keys, merge bytes and finalization. |

**5A decision.** For Q01, Q03, Q12 and Q17 publish the earliest differing
shared operation, the compared domains, invocation and work counts, resource
costs and remaining confounders. Reconcile each answer with an independent
oracle. Use the [completed observations](../benchmarks/evidence/shared-computation-2027-01-01/README.md)
to order the remaining work. Keep unresolved causes open. Preserve each
shared capability across eligible providers regardless of past timings.

## 5.3 Representation consumption · P0

For each field, bind how the consumer will visit it. Use the existing
[key owners](../../shardloom-vortex/src/local_primitives/native_relational_keys.rs),
[segmented views](../../shardloom-vortex/src/local_primitives/native_relational_key_view.rs)
and [retained match sources](../../shardloom-vortex/src/local_primitives/native_relational_match_source.rs).
Record sequential, selected, gathered or random order, expected passes,
contiguous runs, density, fragmentation, visible and underlying extents,
operation, lifetime and reuse scope. One column can be borrowed for a sum
while a different key in the same tile needs repeated access.

| Evidence | Choice to evaluate | Required comparison |
| --- | --- | --- |
| Compatible existing prepared owner | Reuse it within the original scope. | No repeated preparation or longer retention without credit. |
| Cheap primitive, segmented or encoded access | Borrow directly. Preserve compatible constant, repeated and dictionary-domain operations. | Count visits, physical navigation and referenced values. Verify dictionary identity. |
| Dense sequential consumption | Restore bounded blocks when direct access repeats work. | Restored values, validity passes, temporary bytes and ordinary consumption. |
| Sparse single use | Restore or gather selected positions only. | Avoid expanding the wider domain. Preserve position order and duplicates. |
| Repeated expensive indirection, dense selection or dependent expressions | Consider a compact typed owner or temporary contiguous values. | Count preparation, copies, backing retained, repeat visits avoided and peak overlap through final use. |

Use deterministic dominance first. Keep experiments requiring an unproved
cost threshold out of default execution. A selected proof never covers a
larger domain. Test equivalent generated arrays from different sources,
including nullable and sliced variants, a changed dictionary, a single-use
borrow and denied preparation. Show actual execution under the same consumer
requirements.

**5B result.** [Typed reductions and count weights](../benchmarks/evidence/shared-computation-2027-01-01/typed.md)
cover short deliveries, changing dictionaries and nullable integer keys.
One ordered COUNT now reaches the shared weighted consumer through all
four installed controls. Each delivery must prove its own validity. The
next unresolved Q01 boundary is expression output construction.

## 5.4 Expression execution and fusion · P0

Start with Q01 and `volume_by_day`. The latter's recorded G246 engine times
were 21.37 ms for Parquet, 101.47 ms for direct Vortex, 21.17 ms for ORC
and 20.72 ms for IPC. Neither control needs a join to expose differences.

Trace [expression evaluation and reuse](../../shardloom-vortex/src/local_primitives/native_relational_expression.rs),
[decimal arithmetic](../../shardloom-vortex/src/local_primitives/native_relational_expression_decimal.rs)
and the aggregate consumer. Count resolution of each field, physical
preparations, repeated reads and validity passes, evaluations of identical
subexpressions, temporary results, actual arithmetic passes and state updates.
Separate setup for a new owner from work repeated within one owner.

Run these Q01 variants against the same prepared fields, input filter,
selection, validation obligations and order. Check each variant against its
own expected result and report incremental counts.

1. Extract group keys alone.
2. Add count to group assignment.
3. Add one numeric sum.
4. Sum multiple existing columns.
5. Add derived arithmetic measures.
6. Add decimal measures with original precision, scale and overflow checks.
7. Execute the complete aggregation.

Reuse compatible preparation only for identical owner and generation, field,
logical type, selection, validity, evaluation policy, precision, NULL behavior
and execution scope. Preserve existing canonical aggregate-state reuse. A
shared result must not move a fallible expression ahead of an earlier error
or evaluate an otherwise unused value.

Consider filter plus reduction, arithmetic plus aggregate, group assignment
plus update, matched positions plus measures, compatible arithmetic measures,
and selection plus bounded restoration. Use existing typed kernels. Record the
first step with excess work, then test the proposed mechanism against Q06,
Q14, `volume_by_day` and a case where it must decline. No automatic fusion
of every eligible expression.

## 5.5 Aggregate partitioning and locality · P0

Compare Q01, Q03, Q13, `high_group` and `volume_by_day`. Trace
`Aggregate::consume_range_batch`, `merge_from` and `Admitted::reduce`
through creation, population, transfer, merge and finalization. Separate
the first retained partial from subsequent merge inputs. Include overlap
between keys in different partials, distinct keys, repeated contributions,
merge allocations, bytes and finalization work. Final group count alone
does not establish how many groups each partition held.

Compare one state per lane, one per range, several compatible ranges per
state, direct updates to an existing state, bounded local states and ordered
completion. Match the exact bound program and merge guarantees. Examine
cardinality, duplicates, state width, key locality and ordering, anticipated
partition overlap, memory and merge pressure. Preserve required encounter
order for arithmetic, errors and output.

Keep advantageous dense, compact and general aggregation paths. Investigate
reusable allocations and ordinals, contiguous frequently updated state,
separate infrequent state, layouts specific to the admitted measures and
bounded vector updates. Test both many measures on a small domain and few
measures on a large domain. Explain which state boundaries have a physical
or semantic reason and which arise solely from delivery. Fewer merges alone
cannot justify more state or slower total execution.

## 5.6 Shared joins and the aggregate handoff · P0

Keep Series 4 direct contribution, exact matching and payload ownership.
The [join stage](../../shardloom-vortex/src/local_primitive_relational_join_stage.rs)
currently records mapping before
[proof checks](../../shardloom-vortex/src/local_primitive_relational_join_probe.rs)
can discard the mapped probes. In the optional observation build distinguish
available, mapped, eligible, installed and actually evaluated restrictions
for each relevant operation. Count rejections before and after matching
and actual [directory and index accesses](../../shardloom-vortex/src/local_primitives/native_relational_join_probe.rs).
Distinguish an incoming probe range from lookups performed. Record a missing
proof or obligation where evaluation cannot move earlier.

- On Q12 track ordinary batches through the aggregate handoff. Compare
  repeated setup, expression binding, allocation, validity handling and
  temporary state construction. Test holding compatible computation state
  open across deliveries without assembling a new large batch.
- Compare ordered, consecutive, repeated, sparse, dictionary-backed and
  duplicate match positions. Preserve coordinates through compatible
  measures. Evaluate bounded preparation for multiple indirect visits.
- On Q02, Q05, Q18, Q19 and Q21 find the earliest legal restriction. Separate
  reducing a build before sealing from restricting probes after sealing.
  Preserve prior validation, residual expressions, original error behavior,
  exact equality, ordering, NULL extension and multiplicity.

Validate with uniform, skewed and high-multiplicity joins, including
`fanout5`. Include sparse hits, unmatched keys, incompatible proofs, restricted
coverage and constrained grants. Show which stage eliminated work and which
still must evaluate its inputs.

## 5.7 Repeated computation and ownership · P1

On Q17 and Q18 map each declared consumer to its fields, row domain,
expressions, physical visits, preparation, replayed population, held owners,
remaining consumers and release point. Separate common expressions from
independent work. Compare observed consumption with the declared plan.

Choose the least expensive sufficient level of reuse. Existing immutable
input, a prepared typed value, selected coordinates, completed compatible
arithmetic, a sealed index, group ordinals and completed aggregate state
have different lifetimes. Bind reuse to generation, projection, coordinates,
validation and semantics. Review [declared replay](../../shardloom-vortex/src/local_primitive_relational_batch_replay.rs)
before adding storage. Preserve one-shot effects and the last physical
reference's reservation. Do not create a general execution cache.

[G225](../benchmarks/overall-workload-2026-12-22/shared-completed-sum-reuse/README.md)
and [G238](../benchmarks/overall-workload-2026-12-22/shared-restricted-replay-domain/README.md)
remain dropped. Reopening either requires a materially different mechanism
and evidence. A gain on a single consumer cannot overturn the cohort result.

## 5.8 Computational scheduling · P0

Audit `admit_with_limits` for file, owned and batch inputs,
`admit_ranges` for delivery and recording, `Budget::admit` for effective
workers, and `reduction_plan` for exact reduction assistance. Today the
latter checks a batch target and `lends_batches()`. Establish whether the
real requirement is safe lending, transferable partial state, exact
independent reduction, funded overlap, ordered delivery or a physical
limit. Preserve each applicable proof.

Compare a single acquisition unit with substantial independent computation
against many acquisition units with sparse survivors. Vary lane grants and
merge pressure separately. Account for expressions, surviving rows, physical
access cost, multiplicity, measures, state growth, independent work and
reserved capacity. Use only available evidence. Reader concurrency cannot
stand in for useful compute parallelism.

Feed decisions into the existing range scheduler and
[assistance protocol](../../shardloom-vortex/src/local_primitive_relational_range_assist.rs).
Retain task, queue, sender, consumer, borrowed owner, scratch and merge
credit for their actual overlapping lifetimes. Preserve admission under the
shared pool, ordered publication, cancellation, drain and release. Verify
Q03, Q09 and `fanout5` at one and multiple legal lanes. Do not increase
global sizes or concurrency to mask a gap.

## 5.9 Memory locality and intermediate layout · P1

At each proposed change inventory indirect visits, allocations and growth,
retained backing, repeated conversion, pointer traversal, scattered updates,
group initialization, intermediate publication and simultaneous temporary
and retained ownership. Compare contiguous, segmented, dictionary,
position-based and compact typed access for the same computation.

Track peak concurrent bytes independently from total copied bytes or
cumulative rows. Count a shared allocation once and charge slices for what
they retain. Record the lifetime of each owner through release, including
cancellation and late failure. Prefer a change useful to several consumers.
Reject an allocation saving that requires disproportionate copying or
repeated arithmetic. Reconcile Q17 and Q19 intermediate ownership with Q18
reuse and the grouping controls.

## 6 Acceptance and verification

Correctness is mandatory throughout. Verify schema, values, ordering,
duplicates, NULL handling, arithmetic, validation, deterministic errors,
generation, single consumption, ownership, cancellation, recovery and
no-fallback certification. Preserve existing refusals for insufficient
proof. An error after commitment cannot be converted to a decline.

| Gate | Evidence needed to close it |
| --- | --- |
| A · Architectural eligibility | Equivalent capabilities and consumer obligations get equivalent opportunities. Record the concrete proof behind each justified difference. |
| B · Computational equivalence | Match prepared inputs, layout, selection, grants and boundaries. Explain the first divergent shared operation or leave the finding open. |
| C · Physical efficiency | Compare actual preparations, expression passes, allocations, state creation, invocations, arithmetic, conversions, navigation and merges. Account for displaced work. These counts establish the mechanism only. |
| D · Cross-workload applicability | Exercise the motivating case, a different workload sharing the operator, a justified refusal, constrained resources, multiple representations and a generated or ordinary in-memory control where supported. |
| E · Performance | **Paused pending separate authorization.** Apply the existing complete workflow rule. Retain all individual observations and regressions. |

For each package record input and owner identity, bound consumer, grant,
eligible and refused paths, before and after work, independent result,
reservations and release, displaced work, decision and next dependency.
Identify test-only, production and unavailable capabilities separately.
Reconcile the [current verification procedure](../benchmarks/evidence/physical-parity-2027-01-01/README.md#integrated-verification)
with the affected owner. Run exact Rust selectors with nonzero discovery,
feature-enabled and ordinary controls, and applicable installed binding,
CLI and workspace checks. Keep diagnostics out of scored builds. Record
verified outcomes in the [completion ledger](phased-execution-completed-ledger.md).

### Performance decision when authorized

Preserve [G223](../benchmarks/overall-workload-2026-12-22/shared-sealed-dimension-matches/README.md)
as the accepted performance parent and
[G246](../benchmarks/overall-workload-2026-12-22/shared-representation-parity/README.md)
as the Series 4 architectural comparison. G246's performance disposition
remains `drop`. Keep the [benchmark policy](../skills/benchmarking.md)
and [frozen procedure](../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md).
Preserve all input hashes, SQL, first calls, grants, five-second limit,
single-pass order, competitor observations, independent answer checks and
the accepted `monthly_like` truncating cast. Execute each of the 111 calls
once on each of the four inputs for 444 checks. No warmups or retries.

After all correctness and resource checks pass, a lower summed Parquet
SQL-through-Arrow workflow against G223 qualifies. Drop a tie or regression.
Engine time is included in collection. Do not add it twice.

Report absolute changes by input and family, cross-input differences,
per-query spread and the fastest existing input. Keep original physical
execution separate from any separately authorized held-computation comparison.
A narrower spread achieved by slowing the fastest input is a regression.
Supplemental comparisons cannot change the official decision.

## 7 Development sequence

Cover every package in focused PRs. **5A determines the order of work.**
The goal is one shared computation wherever semantics, coordinates, ownership
and resources allow it. Establish those requirements at the common owner and
exercise both qualifying and missing proofs. Avoid parallel implementations
for individual sources. A past timing, a relative slowdown or the absence of
a measured gain cannot remove an architectural requirement or decide which
providers inherit it. Apply the separate performance gate only when authorized.

| PR | Primary controls | Required decision or deliverable |
| --- | --- | --- |
| 5A | Q01, Q03, Q12, Q17 | Classify boundary coupling and run A–F where legal. Reconcile worker observations and choose the first evidenced change. |
| 5B | Q01, `volume_by_day` | Demonstrate legal tiling across deliveries and operation-specific representation use. |
| 5C | Q01, Q06, Q14 | Isolate expression and arithmetic passes. Prove or reject reuse or fusion. |
| 5D | Q03, Q13, `high_group` | Explain partial-state creation and merge cost. Test state locality against cardinality. |
| 5E | Q05, Q12, Q19, Q21 | Separate restriction stages and actual probes. Test the aggregate handoff and position reuse. |
| 5F | Q03, Q09, `fanout5` | Separate useful computational parallelism from physical acquisition under the existing scheduler. |
| 5G | Q17, Q18 | Map repeated consumption and choose the least costly compatible owner through last release. |
| 5H | Complete workload | Integrate architecture, correctness, ownership and remaining differences. Record performance separately when authorized. |

## 8 Investigation priorities

1. **Q01 and `volume_by_day`.** Start with field preparation, grouping,
   arithmetic, vector or block access, fusion and locality without joins.
2. **Q03 and Q12.** Separate delivery frequency from partitioning, partial
   state lifetime, aggregate invocations and the cost of consuming each batch.
3. **Q17 and Q19.** Trace repeated inputs, early restrictions and the
   usefulness of intermediate ownership across consumers.

Use [the prior experiments](architectural-performance-review-2026-12-30.md)
to distinguish new mechanisms from renamed trials. Preserve exceptional
physical shortcuts, including wide scans that can complete with little
computation. A uniform execution shape is useful only when it improves
the work of the shared operator while preserving those advantages.
