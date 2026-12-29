# Shared execution ideas from other fields

[Item 20](phased-execution-plan.md#remaining-work-within-item-20) ·
[ClickBench evidence](clickbench-shared-execution-review-2026-12-22.md) ·
[Source-aware contracts](source-aware-execution-review-2026-12-13.md#what-an-ordinary-request-can-use)

**First test whether an exact key needs to be resolved once per row.**
An independent input has 4,881,060 rows and 1,220,000 runs of one
signed key. All equal values of this key are adjacent. Two other keys
in the same file have only 33 and 565 adjacent repeats. That is a
natural positive and negative control for the same operator.

This is a research and experiment plan for RFC 0044. The mechanisms in
the first column below come from the linked sources. The proposed uses
in ShardLoom are hypotheses. Use the existing operators, Vortex arrays
and caller grants. These ideas require neither a new engine mode nor
another public API.

## Where the work is

In the four-input control at `d1371148e`, the 22 TPC-H requests account
for 6.289 of 10.737 Parquet engine seconds and 11.115 of 19.335 direct
Vortex engine seconds. The two star joins add 0.399 and 1.480 seconds.
These are whole requests. The same time can appear under multiple
hypotheses. No sum of the rows below predicts a speedup.

| Question, in investigation order | Parquet engine, s | Direct Vortex engine, s | Evidence that work could be removed |
| --- | ---: | ---: | --- |
| Can repeated key positions serve grouping and joins? Q18, Q02, Q21 | 1.282 | 3.553 | The independent Q18 build proved ordered ranges over 4,881,060 rows. Q02 has 664,000 rows in 166,000 four-row part runs. Q21 already shares an existence index. |
| Can positions survive through the next arithmetic or aggregate? Q05, Q07, Q09 and both star joins | 1.371 | 4.235 | On the separate fixture the first three used zero direct aggregate rows. Q13 is a positive control with 1,248,349 on every input. Check the exact barrier in each plan. |
| Can a block of exact arithmetic feed several measures without publishing its temporaries? Q01, Q03, Q05, Q06, Q07, Q09, Q14, Q19 | 2.538 | 4.745 | Q01 alone uses the discounted price twice and reduces quantity and price both as sums and means. Reusing only the totals already lost overall. |
| Can an existence test eliminate an input traversal? Q04, Q17, Q20, Q21, Q22 | 1.421 | 1.608 | Q21 still receives two traversals of the same fact input. Q17 has a correlated mean. Each needs a different completeness proof. |
| Can ranked groups avoid producing every result value? All text and integer pair groups plus high DISTINCT | 0.563 | 0.867 | The completed selector currently admits integer group keys with infallible counts. The text path and DISTINCT need separate eligibility proofs. |

The [input key counts](../benchmarks/overall-workload-2026-12-22/shared-execution/key-distribution.json)
describe the separate referentially closed fixture. Keep the first 1,220,000
orders and the first 4,980,000 line items whose order is present, then
restrict part and partsupp to the represented parts. For each named
column count a new run at row zero and whenever a key differs from its
predecessor. An inversion is a decrease. A split is an equal adjacent
pair divided by a fixed block boundary. Counts use input order across
all physical row groups. No timed SQL or competitors were run to obtain
them. File digests identify the exact fixture.

## What has reached the engine

| Change | What was verified | Decision |
| --- | --- | --- |
| Direct reduction over validated join positions | On independent data Q02 reduced 131,120 positions without a declined batch. The candidate passed all four inputs. | Dropped at `273cacce8`. The complete Parquet workflow increased by 131 ms. This is separate from the factored arithmetic proposal below. |
| Compact exact totals | Q18's observed native allocation peak on the independent Parquet control fell from 687,435,109 to 451,636,581 bytes. | Retained at `a8c23b55d`. Grouped decimal sums and means share the compact representation. |
| Ordered group boundaries | The two-worker test went from 8,200 directory probes to zero. An inversion still rebuilds membership from every published representative. | Retained at `a1661a1b2`. The direct Vortex cohort slowed in this observation. |
| Exact arithmetic in independent lanes | On 4,096 input rows the reducer combined 3,084 non-null contributions in 16 merges. A failed bound keeps the existing ordered arithmetic. | Retained at `cf8e3499a`. The direct Vortex time also moved across unrelated queries. The run cannot assign that change to arithmetic alone. |

Each decision compares all 111 Parquet statements from SQL declaration
through Arrow return with the retained parent. Direct Vortex, ORC and
Arrow IPC add 333 correctness checks. Fixtures and operation counts test
the mechanism separately. They do not determine the performance decision.

## Six mechanisms to try, in order

The test for transfer is whether the original relation survives the move.
For example, two workers can exchange a summary only if it contains every
contribution needed at their common edge. The names and abstractions of
the other field need not appear in ShardLoom. The proposals below change
how the engine represents, combines or schedules work. The table above
records which experiments reached the shared engine.
The clocks describe whole requests on the compact decimal parent
`a8c23b55d`. They overlap and are **not predicted savings**.

### 1. Reconcile the only group shared across two ordered ranges

[Berger and Colella, §3](https://blogs.cuit.columbia.edu/cr2940/files/2018/12/A113.pdf)
let adjacent regions advance at different resolutions, then correct the
contribution at the common face using the fine grid's accumulated flux.
The transferable rule is single accounting at an interface. SQL requires
exactly the right input multiplicity even when the simulation permits
numerical error.

Consider two independently reduced runs of keys.

```text
left                [2, 2, 5, 5]   -> representatives [2, 5]
right               [5, 5, 7, 9]   -> representatives [5, 7, 9]
right local group    0  0  1  2
right global group   1  1  2  3
```

Both sides contribute to group 1. If the prefix has `g` groups and the
first key continues the last group, the right local ordinal `i` maps to
`g - 1 + i`. Otherwise it maps to `g + i`. A worker consisting entirely
of the shared key creates no new group. The same rule composes across
arbitrarily many workers in source order.

Use the [signed sequence check](../../shardloom-vortex/src/local_primitives/native_relational_index_runs.rs)
that already certifies ordered joins. At [group interning](../../shardloom-vortex/src/local_primitives/native_relational_set.rs),
require one logical key per input position, a single signed 64-bit key,
and all values valid. Use repeat density only as an admission estimate.
Check every transition, including the incoming edge, before exposing any
new ordinal. Keep each original first key, the last value and direction,
and the number of groups. On a reversal such as `[2, 5] [7, 2, 9]`,
endpoints alone would be wrong. Rebuild ordinary exact membership from
the published representatives and process **all** pending rows exactly
once. Do the same when validity or representation changes. Never retire
an earlier group on the basis of a prefix.

[Vortex 0.93 run ends](../../vendor/vortex-array/src/arrays/runend/array.rs)
can locate equal values within an array. The shared consumer still owns
global first occurrence, worker order and the lifetime of a partially
reduced group. A run-end array can also contain a nonadjacent recurrence.
The proof here uses values already bound by the existing owner and adds
no on-disk encoding. On the independent input, 446 equal-key runs cross
8,192-row boundaries. At 1,024 rows the count grows to 3,593. Q18 spans
0.418 Parquet and 2.271 direct Vortex engine seconds. Measure directory
probes, reserved bytes and full answers, including out-of-order workers.
Keep count directory, high-entropy and repeated sparse keys as controls.

### 2. Interleave exact arithmetic within a proven precision budget

[Time-interleaved converters](https://www2.eecs.berkeley.edu/Pubs/TechRpts/2012/EECS-2012-225.html)
take staggered samples in separate channels. [Neal, §3](https://arxiv.org/pdf/1505.05571)
uses overlapping chunks to defer carry propagation. Both exploit a known
period during which channels may progress independently. The proposed
decimal reducer would retain the existing exact wide totals and add a
bounded set of local integer subtotals. This can improve throughput when
every row is required.

Choose a block of at most `n` values of precision `p` only if
`n × (10^p - 1) ≤ i128::MAX`. A finite count and the absolute bound
prove the worst intermediate sum even if every value has the same sign.
Keep validity and input precision checks in source order. For eligible
scalar or few-group inputs, interleave independent subtotals and merge
them into the [current total](../../shardloom-vortex/src/local_primitives/native_decimal_reduce.rs)
once per block, retaining valid counts and final rounding. Failures must
preserve error ordering. Avoid reassociating floats or exposing an early
precision error from an unselected value. Verify cancellation, sticky
overflow, partial merge, a wider restored total and a failing late group.

The [earlier reduction trial](../benchmarks/overall-workload-2026-12-22/decimal-reduction-only/README.md)
bound physical width once but still updated the ordered total per value.
This experiment must actually reduce that dependency chain. Eight
arithmetic-heavy statements cover 2.485 Parquet and 4.589 direct Vortex
engine seconds. First establish which input widths, group counts and
expressions reach this reducer. A cap on active groups is essential.

### 3. Reduce exact contributions on each side of a repeated key

[Radio interferometry, §2.5](https://www.cambridge.org/core/journals/publications-of-the-astronomical-society-of-australia/article/murchison-widefield-array-the-square-kilometre-array-precursor-at-low-radio-frequencies/ED20FE56B17C253DAB94836785D887F0)
transforms each antenna signal before pairing it with the other antennas.
This trades more representation space for cheaper pair work.
[Tensor-product finite elements, §2.2](https://arxiv.org/pdf/1711.00984)
contract one axis of a separable sum at a time. Both transfers depend on
an algebraic equivalence. ShardLoom must retain exact precision throughout.

For a complete inner equijoin bucket with three qualifying left rows and
four qualifying right rows, `COUNT(*)` adds 12. A left-only exact sum adds
four times the left sum. For compatible exact products, the sum of all
pairs is the product of the two sums. Carry the two non-null counts too.
If either count is zero, the product contributes no non-null measure.
Any rounding, cast, division, overflow or residual pair predicate that
must run per pair can invalidate this identity. A group depending on both
sides needs the factors split by its output keys. The first candidate
should admit counts and left-only bounded integers. Require a width proof
for the full multiplicity and all intermediate totals.

Attach these contributions to [validated match ranges](../../shardloom-vortex/src/local_primitives/native_relational_matches.rs).
Use the same aggregate and output owners. Account for retained factors,
validation of unmatched input, duplicate output order and the switch
cost. Compare observed pairs to unique ranges first. A unique dimension
gives little leverage. Do not attribute the entire Q05/Q07/Q09 cost
(0.974 Parquet and 2.663 Vortex seconds) to multiplicity. Test one-to-one,
one-to-many, both duplicate, missing, null, filtered and outer controls.

The [workload generator](../../benchmarks/traditional_analytics/query_surface/overall_workload/prepare.py)
uses unique integer dimension keys. Only the synthetic fan table supplies
five matching build rows per hit. The two corresponding requests take
0.165 Parquet engine seconds together on the compact decimal build.
The additional algebra needed to handle their products makes this a
lower immediate priority than the shared exact reducer. A measured
workload with large repeated keys on both sides could change that order.

### 4. Encode a group mapping by transitions and exceptions

[Integer lifting, §3.3](https://cm-bell-labs.github.io/who/wim/papers/integer.pdf)
records reversible prediction differences. Use the previous resolved
ordinal as a predictor. An equal key contributes zero and a new adjacent
ordinal contributes one. A return to an earlier group needs an explicit
absolute value. Never infer equality from proximity.

For the predictable case, store a starting ordinal, a word of transition
bits per 64 rows and a prefix count at each word. The ordinal at row
`r` is the word base plus the count of set bits through `r`. A block
with backward jumps can use the existing explicit mapping. Preserve
random access for filters and repeated join positions. Test reconstruction
at word boundaries, every selection and every duplicate. Account for the
entire support structure through the last dependent measure. Compare
mapping bytes and total update cost with the present contiguous vector.
Keep this separate from the first trial so that the effect of changing
the ordinal representation is measurable.

### 5. Change the direction of an existence search at a sealed boundary

For [direction-optimizing graph traversal](https://people.eecs.berkeley.edu/~krste/papers/beamer-sc2012.pdf),
the active frontier and remaining edges determine when a change of
direction can pay. Couple that decision to an [indexed stream](https://fredrikbk.com/publications/indexed-streams.pdf)
of exact positions. Compare forward probes with scanning one admitted
key range and intersecting the live positions. Require a completed
index for the correct source, generation, selection and null semantics.
A second alias can have a different residual predicate on the same key.

For Q21, preserve the witness with a *different* supplier and the
independent anti-witness check. Count forward probes, visited positions,
conversion and retained bytes. Stop after one exact positive witness
only where semantics permit. Exhaust all eligible witnesses for absence.
Test when almost every row survives and when a reversal would cost more
than the original traversal.

### 6. Move only an unstarted boundary when a worker finishes

[Assembly-line handoffs](https://www2.isye.gatech.edu/~jjb/bucket-brigades/papers/2001_Bartholdi_Eisenstein_Foley.pdf)
adjust the division of work when the downstream worker takes over.
A database has batching, finite buffers, cancellation and ordered
delivery. The source paper's balance result cannot be assumed here.

Within an existing caller grant, let a returning worker claim an unstarted
contiguous suffix only when the predecessor owns enough verified work
and the suffix fits its own byte credit. Keep a single source sequence
for publication. Finish in any order, release the permit after the
ordered consumer finishes, and never wait on an unscheduled predecessor.
Use the [existing job window](../../shardloom-vortex/src/local_primitives/aggregate_chunk_jobs.rs)
and [owner map](native-shared-capability-owner-map-2026-11-17.md).
The finite PulseWeave planner has an ingest caller. Its presence alone
cannot establish that a SQL scan adapts at execution.

Borrow one diagnostic idea from [adaptive optics](https://arxiv.org/abs/1401.7566).
A known asymmetry can make competing explanations distinguishable.
On a separate fixture keep values and answers fixed and move the expensive
block from the first to the last worker. Compare completion order,
retained bytes behind the first result and time with runnable work but
no grant. If delay tracks source position, changing assignment alone
cannot cure an ordered consumer. If it tracks an oversized suffix, test
the transfer with equal and skewed workers, stalled consumers, budget
denials and cancellation. Never perturb scored requests.

## Shared operator controls

Use the [item 20 queue](phased-execution-plan.md#cpu-shared-execution-and-vortex-work-queue)
for order and the original workload rules for decisions. The December 29
Linux comparison used the test merge of PR 2016, warmups and repeated
observations. Its largest disjoint four-core synthetic gaps were joins
and wide scans. The reported 1.424 s and 0.770 s are whole-query gaps.
No operator has a measured claim to either amount. Compare the new
local observations only to a local build with the same inputs and clock.

| Mechanism and original source | Proof to use in the existing operator | Control that should defeat the shortcut |
| --- | --- | --- |
| [Representations in vectors](https://duckdb.org/docs/current/internals/vector) | Keep an exact scalar or an already verified Vortex dictionary in its native representation through the typed block. Distinguish loading a value once from forming one expression for many consumers. | A changed dictionary, a nullable operand or a decimal outside the admitted width must still obey the current type and null rules. |
| [Tidy Tuples and Flying Start](https://link.springer.com/article/10.1007/s00778-020-00643-4) | Check whether binding the representation once removes per-row work without adding compilation or transient columns. Compare one, four, sixteen and thirty-two independent measures with shared operands and masks. | Different selection owners or a failing expression in an unselected branch forbid eager evaluation. Preserve rounding and checked cancellation. |
| [Adaptive factorization](https://vldb.org/cidrdb/papers/2025/p21-gro.pdf) | Measure actual fanout on a sealed build. Use bucket counts only if the entire equality domain is present, the expression distributes exactly and every required error is preserved. | A residual predicate, a NULL witness, overflow in a pair, an outer tail or a one-to-one build can defeat the transformation or its benefit. |
| [Parallel grouping](https://duckdb.org/2022/03/07/aggregate-hashtable) and [bounded aggregation](https://duckdb.org/2024/03/29/external-aggregation) | Compare worker-local key ordinals and independent merge partitions with the current exact table. Charge state, remapping and retained input to one owner. | Sparse nearly unique values, one dominant key and a short memory grant can make partitioning more expensive. No new spill route. |
| [Runtime bounds](https://datafusion.apache.org/blog/2025/09/10/dynamic-filters/) and [partial order](https://datafusion.apache.org/blog/2026/07/20/sort-pushdown/) | A full prefix can tighten a source bound only with compatible ordering, exact null placement and retained tie evidence. Use estimates to choose work order. | Overlapping ranges, an equal cutoff or hidden validation can require a later page even when its first row loses. |
| [Filter and payload overlap](https://datafusion.apache.org/blog/2025/03/21/parquet-pushdown/) | Count repeated fields across the rank and payload demands. Reuse only identical source, generation, row mapping, validity and lifetime. | Wide selections may retain more than a second read. Mismatched chunks or a changed generation cannot share a view. |
| [Morsel-driven parallelism](https://db.in.tum.de/~leis/papers/morsels.pdf) | Compare independently readable extents with unstarted capillary claims inside the current PulseWeave grant. Reserve the downstream credit through publication. | A blocked first owner, shared decoder, exhausted grant or cancelled sink cannot authorize stealing started work. |

Use renamed controls with changed order and selectivity. Preserve the
first selected error and compare exact results with the current path.
Use the successful path and a refusal to prove the change reaches the
intended owner. Work counters belong outside the decision run. Keep
request analysis at the common bind boundary and verify schema, types,
parameters and source identity again on any new generation.

## Other source mechanisms and controls

| Source and function | Relation that matters | ShardLoom change to test | What would disprove it |
| --- | --- | --- | --- |
| [Sparse matrix assembly, §§2.3–3](https://arxiv.org/pdf/1406.1066) assigns positions to duplicate coordinates before numeric assembly. Row stamps avoid repeatedly clearing scratch space. | Repeated contributions need an exact destination. Computing its position and contributing a value can be separate operations. | Let the [shared group owner](../../shardloom-vortex/src/local_primitives/native_relational_set.rs) intern one representative per adjacent, equal key and lend its ordinal to later rows. Use the same ordinal for every measure. | Unclustered keys add an extra test per row. A one-column prefix cannot stand for a composite key. A new codebook may reuse a code for different bytes. |
| [Indexed streams, §§2–3](https://fredrikbk.com/publications/indexed-streams.pdf) compose sparse expressions over matching indices. | Intersect valid coordinates before asking for a value. The coordinate must belong to the correct source and preserve multiplicity. | Extend [match consumption](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_matches.rs) through compatible, checked arithmetic. Keep the original pair predicates and all duplicates. | A partially checked field, outer null, residual error or many-to-many expansion can change which contributions are owed. Count copied cells as well as probes. |
| [FlashAttention, §3](https://arxiv.org/pdf/2205.14135) tiles exact attention to avoid writing an intermediate matrix. | A consumer with bounded sufficient state can finish a block before another operator needs the whole intermediate. | Give the [existing exact reducer](../../shardloom-vortex/src/local_primitives/native_decimal_reduce.rs) selected arithmetic in credited blocks. Reuse an identical bound expression only within the same validity, scale, selection and generation. | Decimal rounding, error order and floating-point order differ from attention arithmetic. A saved allocation can be outweighed by a second decode. Test independent expressions, malformed unselected values and a later failing group. |
| [Direction-optimizing BFS](https://people.eecs.berkeley.edu/~krste/papers/beamer-sc2012.pdf) switches between expanding a frontier and checking candidates for a parent. | A single witness suffices for existence. The cheaper direction depends on live positions after filtering and the cost of changing representations. | Compare walking the selected positions against probing a [sealed index](../../shardloom-vortex/src/local_primitives/native_relational_join_witnesses.rs). Reuse an exact range only for matching key ownership. Record visited positions, conversion work and rejected probes. | A Bloom hit proves no match by itself. An anti join must rule out every relevant witness. Counts, outer matches and duplicate output cannot stop at the first match. |
| [Single-pass parallel prefix scan](https://research.nvidia.com/publication/2016-03_single-pass-parallel-prefix-scan-decoupled-look-back) separates local compaction from global offsets. | Local survivors can stay compact until the preceding range establishes their global position. | Test carrying run ends and an ordered boundary summary through the [current range workers](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_ordinals.rs). Give a split run one global owner. | A worker waiting for an unscheduled predecessor could deadlock. Use the existing ordered merge and cancellation path. Do not copy a GPU waiting scheme. |
| [Block-Max retrieval](https://research.engineering.nyu.edu/~suel/papers/bmw.pdf) skips candidates whose maximum contribution cannot beat the current threshold. | An upper bound must include **all** contributions still possible for a key. | Start at [completed groups](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_prefix.rs). Select positions before copying validated text. Consider a pre-completion bound only if other occurrences are excluded or explicitly counted. | Late winners, ties at the offset, missing null placement and failed finalization on a loser must retain normal semantics. Local top lists alone cannot establish the global winners. |

## First experiment and rejection tests

1. **Keep first appearance authoritative.** Check each transition before
   publishing a batch. A later nonadjacent repeat invalidates order and
   requires the ordinary index over all retained representatives. Verify
   null-equal grouping, source order and every measure update. No sort
   annotation or sampled prefix can establish the proof.
2. **Keep proofs local.** A run never licenses a different selection,
   table generation or binding. A completed join can know a range after
   the aggregate needed it. In that case use the same algorithm at the
   earlier consumer, or retain compatible evidence during first use.
   Never introduce an extra scan just to build a shortcut.
3. **Make the negative controls expensive.** Change a key at the end,
   split runs across 1,024 and 8,192 row boundaries, change order,
   overlap two workers, insert nulls and overflow a losing decimal group.
   Check the all-unique and alternating cases. Compare exact lookups,
   ordinals, retained bytes and cancelled or denied reservations. Capillary
   reservations have to cover support state through last use.
4. **Keep the shared decision.** A format can supply stronger evidence
   for a held array. The decision belongs to the shared consumer. No
   query ID, SQL spelling, benchmark frequency, prepared column name or
   path may enable an optimization. PulseWeave can use work remaining
   after pruning within a worker grant. It cannot make validation optional.
5. **Measure the complete effect.** Use the [111-statement rule](../skills/benchmarking.md)
   on the immediate retained parent. Check the supplemental inputs, retain
   every slower case and keep the existing competitor receipts. A decline
   in lookup count, bytes or a particular operator's time is independent
   of the full workflow decision.

## What the negative results change

- [Sharing grouped partials](../benchmarks/overall-workload-2026-12-22/grouped-source-partials/README.md)
  removed a second delivery of 4,881,060 rows. It left the first
  reduction in place and lost overall. Start with work inside the first
  reduction.
- [An inferred build restriction](../benchmarks/overall-workload-2026-12-22/validated-build-domains/README.md)
  reduced direct Vortex Q07 to 115,740 indexed keys. That version
  introduced a validation step and lost the primary comparison. Look for
  a proof at the current owner before considering another restriction.
- [Sharing the decimal accumulator](../benchmarks/overall-workload-2026-12-22/shared-decimal-totals/README.md)
  helped Q01 on every input and lost the complete comparison. A new
  design must remove expression or input movement as well.
- [Weighted counts and bounded text work](performance-domain-transfer-2026-09-19.md)
  came from earlier research. Keep the complete-key and validation
  invariants. The historic file strategies themselves do not justify a
  second execution path.
