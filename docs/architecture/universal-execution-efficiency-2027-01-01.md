# Series 5 — Universal engine optimization and historical optimization inheritance

**Active under item 20, January 1, 2027.** The [phase plan](phased-execution-plan.md#series-5--universal-execution-efficiency)
owns the checklist. Retain [Series 4](universal-physical-execution-parity-2027-01-01.md),
the 5A controls and the first verified 5B transfers. Identical observed work
can still mean that every input repeats the same unnecessary computation.

## 5.0 Mission and scope

Make the shared engine the primary owner of every applicable computational
optimization developed in ShardLoom. Start with the historical Vortex
implementations. Apply the same rule to techniques from every other input,
API and retired execution path. Inspect the original implementation, identify
the work it accelerated, locate its current owner, and show which consumers
execute it. Transfer missing behavior during this review. Retain useful
specialized kernels under the common decision. When two computations have equivalent
physical access, validation, coordinates, ownership, order and resources,
they should have the same execution opportunities. A stronger physical proof
can legitimately avoid work. Preserve exact metadata, pruning, encoded
reduction, borrowing, selected access and direct joined aggregation.

Use existing input adapters unchanged. Individual readers, decoder and
third-party dependency changes, storage encodings, writer implementations
and writer follow-ups are outside this series. Include shared planning, result construction, ownership and delivery.
Leave adapter-specific publication code unchanged. Keep the existing public workflows,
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

### Inheritance procedure

For each operation compare the [historical review](architectural-performance-review-2026-12-30.md),
[completed ledger](phased-execution-completed-ledger.md), current control
flow and the pinned upstream provider. Inspect superseded and deleted work
at its original revision. Update the [inheritance inventory](../benchmarks/evidence/shared-computation-2027-01-01/inheritance.md)
alongside production code. Give the prior decision, current owner, consumers,
eligibility, missing cases, verified execution, pressure and error controls,
work displaced and disposition. Never change a historical retention result.

| Disposition | Required evidence or action |
| --- | --- |
| Fully inherited | Demonstrate the shared implementation and positive production execution for the stated domain. |
| Partially inherited | Identify missing consumers or inputs and extend the existing owner. |
| Missing | Port the mechanism and prove the consumer executes it. |
| Superseded | Show how a current mechanism covers the earlier domain, including negative cases. |
| Previously rejected | Identify a changed mechanism or physical fact before reconsidering. Keep the old result intact. |
| Storage-specific | Preserve the physical boundary. Review any separable computation independently. |

The long-term development rule is in [AGENTS.md](../../AGENTS.md#architecture-principles).
Source names, benchmark shapes and relative timings confer no eligibility.
A specialized kernel may require a physical representation, validation
proof, semantic contract, owner, or funded lifetime. Every surface that can
establish the requirements should reach the same decision.

### Evidence that motivates the work

The [independent controls](../benchmarks/evidence/physical-parity-2027-01-01/integrated.csv)
and [G246 measurements](../benchmarks/overall-workload-2026-12-22/shared-representation-parity/pairs.csv)
come from separate executions. Use the first to locate physical differences
and the second to prioritize questions. Neither assigns elapsed time to an
individual operation. The [5E observation](#performance-decision-when-authorized)
used the last authorization. Additional timing and profiling remain paused.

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

**First 5B result.** [Typed reductions and count weights](../benchmarks/evidence/shared-computation-2027-01-01/typed.md)
cover short deliveries, changing dictionaries and nullable integer keys.
One ordered COUNT now reaches the shared weighted consumer through all
four installed controls. Each delivery must prove its own validity. The
extended package below also covers preparation, encoded inputs and small deliveries.

### 5B.1 Prepare once through last use

Freeze next-use links for repeated physical inputs during aggregate binding.
Ignore canonical followers and honor completed specialized blocks. Resolve
each field lazily at its original measure. A new delivery, filter selection,
owner, coordinate domain, type, decimal precision or scale, validity rule,
hash requirement or numeric policy needs its own proof. Treat projection
aliases as candidates until the live views agree. Keep each accumulator
independent. Release every retained preparation at its last use and reserve
descriptor and owner overlap through the live grant. A one-use input must
keep the inexpensive path.

Compare adjacent and separated consumers on Q01 and `volume_by_day`.
Exercise changed owners under the same name, aliases, NULLs, slices,
different filters and widths, credit denial, cancellation and failed late
preparation. Separate preparation from the previously rejected sharing of
decimal totals or unconditional width binding. Inspect actual reuse counters
on both held and installed controls.

### 5B.2 Consume existing representations

Extend the [shared signed block reducer](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_integer_blocks.rs)
and existing group, key, mask and string owners. Cover constants with
multiplicity, run lengths, referenced dictionary labels and codes, packed
integers and frames, typed primitive blocks, sparse defaults and exceptions,
word masks, bounded segments and encoded text. Keep original selection,
validity, physical widths and dictionary domains. Test unsupported late
leaves and corruption before reporting a completed reduction. Preserve
direct contiguous, exact metadata and already-admitted specialized kernels.

### 5B.3 Amortize small deliveries

5A counted 4,823 grouped rows across 2,059 calls in three Q17 controls and
2,067 in ORC. Distinguish those calls from joined scalar work. Measure
binding, key preparation, group identification, temporary structures and
dispatch. Keep persistent compatible state and support multiple spans per
computational unit. Use original owners, bound retention, flush under
pressure, handle a short tail and consume large inputs directly. Preserve
input order, errors, cancellation and completion even when no rows survive.
Avoid mandatory concatenation, copying or implicit replay.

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

### 5C.1–5C.3 Typed programs, intermediates and consumers

[Installed arithmetic evidence](../benchmarks/evidence/shared-computation-2027-01-01/arithmetic.md)
covers same-domain structural reuse, checked decimal tiles, scalar SUM
and AVG, retained output and the refusal controls. Q01 constructed
153,988,520 numeric value bytes per input, down from 307,976,968. Q06
contributed all 92,903 selected products directly. These counts describe
the executed work. Keep the existing numerical and error contracts for
conditional, grouped and multi-consumer cases.

Resolve operation, width, validity and constants during binding. Compare
numeric chunk programs with checked decimal operations and existing Vortex
kernels. Account for each Q01 discount factor, discounted price and tax
adjustment, including physical arrays and intermediate reads. Keep reusable
results within their evaluation domain. Admit block scratch, typed scalars,
masks or direct aggregate updates according to the consumer. Preserve each
precision, scale, rounding and overflow boundary and the first diagnostic.
Extend the controls upstream of the captured aggregation input, including
conditional branches and arithmetic outside the analytical shapes.

During binding classify each value as a final output, consumer-owned array,
reusable block, register, constant, selection mask or direct contribution.
Recognize structural equality only after binding, including selection and
conditional demand. A completed discounted price can serve its own output
and the charge expression. Verify the reuse before optimizing the remaining
discount and tax factors. A repeated expression in an unselected branch
must never trigger evaluation. Release scratch and retained values after
their last compatible consumer. Preserve exact whole-projection reuse.

The [chunk evaluator](../../shardloom-vortex/src/local_primitives/native_relational_expression_chunk.rs)
binds up to eight columns, eight registers and 32 operations in chunks of
256 rows. Retain the checked decimal kernel. Test bounded decimal arithmetic,
comparisons, booleans, conditionals, multiple results and aggregate updates
against the original expression-major diagnostics, including errors across
a chunk boundary. Require evidence of register pressure, instruction
footprint or construction cost before changing program limits. Use typed
loops for dense arithmetic, selections for sparse inputs, per-label work
for dictionaries, proven multiplicities for constants, cache-local state
for small groups and independent lookups for random probes.

Use the [5B lifetime proof](../benchmarks/evidence/shared-computation-2027-01-01/inputs.md)
for nonadjacent compatible SUM and AVG inputs. Preserve independent
accumulators and the unfunded single-use path. For the 5B Parquet Q01
baseline, 4,812,139 inputs in 2,384 deliveries led to 9,536 decimal passes,
19,248,556 decimal expression rows, 33,684,973 decimal block rows, 62,557,807
expression result rows and 9,542 numeric arrays. The 307,976,968 constructed
value bytes are cumulative. Reconcile all changes, including extra scratch,
with four output groups. Check Q06, Q12, Q14 and a non-TPC-H workload
alongside the Q01 experiment.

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

### 5D.1–5D.3 Group identification, combined updates and merge

Audit bound numeric blocks, dense pages, dictionary and numeric count
partials, complete-key partitions, typed state, exact DISTINCT and encoded
reductions. Use proved small integer domains, dictionary ordinals, repeated
runs, compact composite keys, exact existing positions, or partitioned and
hash state as supported. Check dictionary identity across owners. Test one
ordinal traversal with several typed updates against measure-major execution.
Keep NULL counts independent and preserve overflow and floating-point
encounter order. Compare direct state transfer, worker-local partials,
incremental growth, reusable merge mappings and ordinal reconciliation.
Overlapping DISTINCT domains require exact membership. Include Q16 and Q18
alongside the grouped controls.

The initial Q03 observations reported 16, 4 and 2 states for Parquet,
Vortex and IPC, with 15, 3 and 1 merges and 8,871, 7,060 and 4,548
incoming remaps respectively. Ten final outputs do not describe the
partial work. Link every new state to a concurrent lane, a semantic
barrier or a funded partition. Compare sequential delivery reuse with
complete-key partitions and deterministic hierarchical merge. Preserve
direct ordinal access, established ordered groups and compact strategies.
Test arrays of structures against separate typed columns under the actual
update pattern. Require low- and high-cardinality evidence across worker
counts, including rotated dictionaries, duplicate labels, NULLs, skew
and overlapping distinct populations.

The [5D comparison](../benchmarks/evidence/shared-computation-2027-01-01/grouping.md) preserves
the first partial and the existing exact merge. Funded portions of consecutive
batches reduce Q03 to four states, three merges and 7,060 remaps on both
Parquet and ORC. The Vortex and IPC cases keep their prior work. Retain
the separate collection peaks and increased row-location work alongside
the reductions. Recheck domain and state-width admission in 5H.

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

### 5E.1–5E.3 Common restrictions and exact matching

Trace prepared predicates across filters, join restrictions, conditional
expressions and aggregate filters. Audit dictionary comparisons, numeric
ranges, masks, membership, selected positions, short-circuit rules, native
strings, constants and NULL semantics. Compare dense directories, ordered
witnesses, unique and duplicate chains, dictionary reconciliation, retained
builds, prepared lookup, exact positions and residuals in ordinary, position
and aggregate consumers. Include Q03, Q07 and Q09.

On Q19 the 5A controls record 168,428 additional Vortex probe inputs and
4,379,128 additional expression-result rows, exactly 26 per extra input.
All readers contribute 101 rows to aggregation. Locate the first difference
in planning, restrictions available before build, evaluation and proof
scope. Test complete build reduction separately from earlier probe rejection.
Retain duplicate, residual and validation obligations, including invalid
values on discarded rows. Counts alone cannot establish the cause.

### 5E Position consumers and legal plan alternatives

[Installed results](../benchmarks/evidence/shared-computation-2027-01-01/joins.md) identify the first Q09 refusal as
a computed year key. The completed matched page can now lend the key and
earlier decimal results in projection order. The same direct consumer
also serves Q05. Keep the [remaining costs](../benchmarks/evidence/shared-computation-2027-01-01/joins.md#where-work-moved)
visible in 5F–5H and use [the measured estimates](../benchmarks/evidence/shared-computation-2027-01-01/joins.md#legal-alternatives-in-the-production-binder)
to test 6A–6C. The scope below defines the original investigation.

Trace [projected groups and measures](../../shardloom-vortex/src/local_primitive_relational_join_measure_page.rs)
to the first declined operation. Q09 is the primary control. Check the
year derived from the order date and the multi-input decimal expression
for discounted price less supply cost times quantity separately. Locate
the first unsupported operation before widening the binder. The initial
record shows 1,306,965 equality probe inputs, 261,393 assembled rows,
261,393 aggregate rows and 175 groups. Compare ordinary and position
consumption with checked decimal programs, derived temporal keys,
compatible casts, conditionals, repeated intermediates and multiple joined
operands. Retain validation of hidden fields, NULL-extended outer matches,
residuals, duplicate multiplicity and declared expression order.

Preserve Q03, Q10 and Q18 direct contributions. Recheck the Q02, Q11,
Q17 and Q21 measure declines, Q07 and Q08 source eligibility, Q11 projection
and Q05 unrestricted positions. For Q05 reconcile 7,801 versus 740,515
intermediate matches. For Q19 trace 5,880 versus 166,000 retained rows
and 6,150 versus 174,578 probe inputs. Trace three versus five moved
restrictions on Q21 and 1,220,000 initially retained positions on Q18.
Preserve corrupted-unused-value and changed-generation controls.

Use [group-domain proof](../../shardloom-vortex/src/local_primitive_relational_group_domain.rs)
for mixed sources only with independent, immutable ownership and generations,
complete necessary validation, compatible equality, replay and effect safety.
Investigate bounded Robust Predicate Transfer on acyclic equality graphs
with existing sealed domains and filtered dimensions. Do not add an input
pass or skip exact matching. Decline before changing observable work if
validation or ownership is insufficient.

Retain the connected greedy order as a candidate. Enumerate legal connected
orders for small graphs and bound larger searches. Preserve barriers for
effects, errors and order. Compare expected post-filter rows, complete-key
distinct counts, duplicates, multiplicity, projected widths, peak build
bytes, probes and downstream positions, grouping and ordering. Keep the
existing plan on insufficient evidence. Record estimates, deterministic
tie resolution and actual populations. Feed the proven decisions into
[Series 6](engine-to-production-roadmap-2027-01-01.md#6-cost-aware-and-adaptive-planning).

## 5.7 Repeated computation and ownership · P0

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

### 5G.1–5G.4 Remaining computational owners

Inventory first and last use, identity and credit for masks, dictionaries,
hashes, validated positions, ordinals, expressions, sealed builds, scratch,
ordering keys and immutable arrays. For sorting and Top-K check typed
comparison, stable ties, offset-aware bounds, safe worker-local candidates,
deferred payload, direct gathering and completed-group ordering. Preserve
omitted-value validation and global order. Verify label-level transformations
and predicates, weighted values, rotated dictionaries, slices, NULLs and
replaced generations.

Apply the same transfer review to DISTINCT, sets, windows, conditional
aggregates, quantiles, statistics, semi and anti joins, scalar subqueries,
repeated subplans and result construction through delivery. Include checks
outside TPC-H. Exercise aliases and release through the last owner.

Compare query-local subplan reuse, legal decorrelation and reuse of
membership and grouping results with recomputation. Q17 has 4,823 group
inputs over roughly 2,059 invocations plus 412 scalar rows across roughly
306 joined aggregate invocations. Q12 has 25,199 joined rows in 117–597
deliveries. Distinguish setup avoided from delivery count. Test persistent
bindings, scratch and state across compatible spans. Never concatenate all
source arrays to manufacture a larger computation. At each dictionary,
position, key, decimal, sparse, segmented, text and Arrow transition record
the existing representation, consumer need, conversion obligation, bounded
alternative and cost of keeping any additional owner.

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

### 5F.1–5F.3 Eligibility, CPU work and distribution

Test immutable transferable owners, useful independent work, exact merge,
ordered completion, private state and cancellation under existing grants.
Keep cheap serial execution. Inspect the shared typed loops for vectorizable
access, independent arithmetic, branches, indirection, worker state sharing,
dynamic dispatch and partition locality. Compare useful work by expression
complexity, representation, fanout and group cardinality. Include short and
long inputs, Q13, Q18, Q21 and high-cardinality grouping. No additional
worker pool, timing or profiling campaign is authorized.

At the next authorized CPU campaign distinguish starvation, serial work,
unequal partitions, queue contention, bandwidth limits, synchronization,
parallel setup, merge and ordered delivery stalls. Measure useful work,
total CPU and elapsed time together. The 90% objective is open. Preserve
cheap metadata completion on one core. Keep the existing portable compiler
defaults and retain the [prior decisions](engine-to-production-roadmap-2027-01-01.md#7-analytical-kernels-and-simplification).

## 5.9 Memory locality and intermediate layout · P0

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

[The single 5C observation](../benchmarks/overall-workload-2026-12-22/shared-arithmetic-consumers/README.md)
was authorized after installed verification. It recorded 444 answers and
timings for information only. It carries no performance decision. Applying
the rule below requires separate performance acceptance authorization.

The January 2 authorization was used for [one isolated observation](../benchmarks/overall-workload-2026-12-22/shared-validated-probe-positions/README.md)
on the verified ordinary 5E build before 5F. All 111 cases ran once per
input with 444 independent checks. No repeats or performance decision.
Keep timing and profiling paused. The
[8E pre-version objective](engine-to-production-roadmap-2027-01-01.md#8e-make-the-shared-engine-faster-before-the-next-version-bump)
needs separate evidence. Record overlap with the [31 historical trials](../benchmarks/evidence/shared-computation-2027-01-01/retrials.md)
as each shared owner changes. Review those trials in 8E before the next
version bump. No earlier informational observation reopens a decision.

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

Keep the historical review and executable controls active throughout.
Retain the verified 5B–5E transfers. Continue with computational
scheduling in 5F, followed by 5G and integrated 5H. Use the 8A
reservation evidence and apply 9A throughout.
The [roadmap](engine-to-production-roadmap-2027-01-01.md)
keeps subsequent planning and production decisions separate.

| Package | Primary controls | Required decision or deliverable |
| --- | --- | --- |
| 5A | Q01, Q03, Q12, Q17 | Preserve boundary controls A–F and worker-local observations. |
| 5B | Q01, Q17, `volume_by_day` | Prepare through last use, reduce supported representations and amortize small deliveries. |
| 5C | Q01, Q06, Q12, Q14, Q17, derived arithmetic | Share typed programs, completed intermediates and arithmetic with aggregate consumers. |
| 5D | Q01, Q03, Q13, Q16, Q18, `high_group`, `volume_by_day` | Transfer typed group updates and exact partial-state ownership. |
| 5E | Q03, Q05, Q07, Q09, Q12, Q19, Q21 | Trace restrictions, indexes, expressions and downstream matched positions. |
| 5F | Q03, Q09, Q13, Q18, Q21, `fanout5`, large groups | Generalize proven computational worker eligibility and shared CPU kernels. |
| 5G | Q17, Q18, ordering, text, sets, windows and remaining operators | Verify last use, release and inheritance through final delivery. |
| 5H | All applicable surfaces and distinct non-analytical controls | Close architecture and computational evidence independently. Keep the existing performance procedure paused. |

Each implementation PR identifies the original technique and decision,
current owner, missing case and change. Show positive execution, deliberate
refusal, independent answers, pressure, cancellation, release, before and
after work and any displaced work. Report three decisions independently.
State who inherits the mechanism, what computational work changed, and
whether end-to-end performance has actually been measured.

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
