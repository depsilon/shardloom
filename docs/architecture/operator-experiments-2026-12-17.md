<!-- SPDX-License-Identifier: Apache-2.0 -->

# Thirty experiments for ordinary analytical requests

A join has already identified its matching rows. A scan may already know
which values are valid. A grouped reduction often needs only an ID and a
weight from the preceding operator. Start by asking what the next consumer
can safely omit when the current owner lends it that information.

This is the December 17 intake for [item 20](phased-execution-plan.md)
and RFC 0044. It keeps CG-5, CG-6 and CG-19 through CG-21 in scope.
The target is one shared single-node engine. Bind the same operation
through the existing public surfaces. A file adapter can supply physical
evidence at the boundary. The decision to use it belongs to the existing
shared Rust operator.

## First experiments

1. **Windows W1.** Eight shuffled calls account for 0.600081 s, or
   9.57% of the entire public gap. Four Arrow IPC calls contribute
   0.29775 s and four Parquet calls contribute 0.30233 s. A linear pass
   could replace many comparisons across all four window functions.
2. **Joins J1, then J2.** The three largest join shapes together account
   for 1.016803 s. First borrow the positions. Only add label identity
   if the consumer still compares the same build values across frames.
3. **Grouping G1.** Count remaps and partial ownership on large groups.
   If routing costs more than it saves, move to G5 on exact distinct
   contributions. Keep G3 dependent on complete, disjoint groups.
4. **Sets S1 and S3.** Six IPC calls with a right subset account for
   0.262204 s. Establish whether the existing binding suffices before
   touching the reader. The weighted count is a separate consumer test.
5. **Strings T1, then T2.** First eliminate a column read. Reassess the
   remaining Unicode work on the retained build before changing it.
6. **Other O1 and O3.** Send the exact membership result into the
   existing source demand, then test late projection across three
   expression families. Keep the winning positive membership cases.

The measured protocols already in flight stay in sequence. This list
orders the new engineering work. A prototype has focused local coverage
only at intake. “First” marks a new priority, “Next” a follow-on and
“Conditional” a test that needs stronger evidence or another proof first.
A candidate can end at inspection if the proposed work is already absent.

## What the percentages measure

The [retained comparison](../benchmarks/native-requests-source-reuse-2026-12-16/native-domain-proofs/observations.csv)
on `4cfb042b7` includes 318 matched calls on the same files. ShardLoom
spent 9.033484581 s in the engine and 10.643095 s inside public
`collect()`. Saved Polars calls total 4.370911 s. The adapter exposes
no comparable Polars engine time. The public gap of 6.272183 s includes
20 ShardLoom wins. Its largest three families account for 66.06%.

| Family | Calls | ShardLoom engine s | ShardLoom public s | Polars public s | Public gap s | Share |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 56 | 1.892092 | 2.218655 | 0.754898 | 1.463757 | 23.34% |
| Windows | 26 | 1.979778 | 2.121193 | 0.695737 | 1.425456 | 22.73% |
| Grouped aggregation | 60 | 1.778937 | 2.111191 | 0.856810 | 1.254381 | 20.00% |
| Sets | 24 | 0.855259 | 0.918743 | 0.353321 | 0.565422 | 9.01% |
| Strings | 14 | 0.465688 | 0.534211 | 0.152020 | 0.382190 | 6.09% |
| Other families | 138 | 2.061730 | 2.739102 | 1.558126 | 1.180977 | 18.83% |

Each row below names a **slice of requests to inspect**, measured
against the same total public gap. Slices overlap and include work
outside the proposed optimization. They give neither eligible row
counts nor predicted gains. W1 restricts the four window shapes to the
shuffled profile. S1 restricts EXCEPT and INTERSECT to Arrow IPC.
Other percentages span the named shapes across matched files.
J5 has no matched call. Its comparison is within the separate set of
159 prepared Vortex requests. The 12 interface controls stay separate.

Use the frozen [request definitions](../benchmarks/native-requests-2026-12-13/requests.json)
and [observed operator work](../benchmarks/native-requests-source-reuse-2026-12-16/native-domain-proofs/work.csv).
Compute each public difference by subtracting `polars_collect_s` from
`current_collect_s` before summing. Filter on `role == matched` and group
by `family`, then `query`, `profile` and `format` as indicated. Sum
`current_engine_s` independently. Round only after aggregation.

## Windows

Window order and frame state in the shared operator. See the existing
[window group order](../../shardloom-vortex/src/local_primitives/native_relational_window_group_order.rs),
[order source](../../shardloom-vortex/src/local_primitives/native_relational_order_source.rs),
[window workers](../../shardloom-vortex/src/local_primitives/native_relational_window_workers.rs),
[window retained](../../shardloom-vortex/src/local_primitives/native_relational_window_retained.rs).

The [generator](../../benchmarks/traditional_analytics/query_surface/datasets.py)
uses row indices and shuffles physical layout. The [window expressions](../../benchmarks/traditional_analytics/query_surface/expanded_windows.py)
order by that integer. Requests 245, 249, 260, 340, 348, 368, 377 and
380 each delivered 100,003 rows. None reported an existing ordered
window stage. The engine must inspect the actual key, with no dependency
on the generator, the field name or the row count. The rank experiment
changes ordering work. The [compact scatter](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#compact-partition-scatter)
and [bounded navigation](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#bounded-navigation-results)
attempts both lost a complete cohort. W3 needs proof before the current
winner heap. W4 needs observed imbalance after the order change.

| Test | Request slice | Share of total gap | Change | What would decide it |
| --- | --- | ---: | --- | --- |
| **W1 · Prove every rank once** (First) | Four shuffled window shapes | 9.57% | After the existing forward and reverse proofs decline, test whether a bounded integer key covers a whole interval exactly once. Index original positions by rank, then use the current partition scatter in that order. | Count comparisons inside partitions and peak reserved bytes. Reject duplicates, holes, NULLs, mixed types and a refused reservation before touching the output. |
| **W2 · Merge ordered runs** (Next) | All window shapes with candidate runs | 22.73% | Carry verified endpoints and direction from the selected source. Concatenate disjoint runs, or merge the run heads by key and original position in the same ordering owner. | Count whole runs reused and positions compared. Test overlapping endpoints, equal keys at a seam, reversed ties and an inversion in the last batch. |
| **W3 · Skip losing blocks** (Conditional) | Top-k after navigation | 13.06% | Give the existing bounded result owner exact upper bounds on completed ranks or shifted values. Skip heap work for a block only when even its best row loses under every ordering key. | Count candidates presented to the heap after all required validation. Keep equality at the cutoff, NULL neighbors, ties spanning a block, large offsets and invalid losing rows. |
| **W4 · Split one skewed partition** (Conditional) | Long navigation partitions | 10.52% | Use admitted Capillary units for disjoint output spans. Lend each span the exact preceding or following input positions needed by its offset. PulseWeave may advise on imbalance within the applied grant. | Check the longest lane and duplicated reads with one versus two granted workers. Cross a batch boundary, a partition boundary and a cancelled span. No split for a balanced or short input. |
| **W5 · Keep rolling state in source order** (Next) | Bounded rolling sums | 9.67% | For proved input order within every partition, keep a bounded ring per active group and write to original positions. Avoid retaining a full permutation for a fixed ROWS frame. | Count retained positions and peak credits. Test A, B, A interleaving, all-NULL frames, the first checked overflow, late inversion and insufficient state budget. Preserve the ordinary error order. |

## Joins

Build identity, accepted positions and grouping in the shared operator. See the existing
[join](../../shardloom-vortex/src/local_primitives/native_relational_join.rs),
[match frame](../../shardloom-vortex/src/local_primitives/native_relational_match_frame.rs),
[match dictionary](../../shardloom-vortex/src/local_primitives/native_relational_match_dictionary.rs),
[aggregate matches](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_matches.rs),
[payload validation](../../shardloom-vortex/src/local_primitives/native_payload_validation.rs).

Read the exact [selected-field evidence](request-costs-2026-12-17.md#which-values-converted)
for J5. The separate Vortex request 791 used 1.299770 s, 18.94% of
prepared engine time. The [whole-chunk trial](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#hidden-build-text-coverage)
improved that request but raised the matched total. J5 limits coverage
to actual demand. J1 and J2 must also work with repeated and absent
positions on translated inputs.

| Test | Request slice | Share of total gap | Change | What would decide it |
| --- | --- | ---: | --- | --- |
| **J1 · Lend match positions to grouping** (Prototype) | Three biggest join shapes | 16.21% | Let the exact group-key cache borrow accepted positions and a resident integer or text buffer directly from the match frame. Save a gather and a second key walk. | Count materialized keys and repeated comparisons. Check reordered duplicate positions, NULL extension, sparse matches, a changed owner and a split buffer. |
| **J2 · Resolve a dimension label once** (Next) | Repeated labels on the build side | 16.21% | Map a build ordinal to an exact label ID once per bound dictionary and grouping scope. Combine it with the probe group ID in the existing aggregate. A repeated label can then avoid text lookup across match frames. | Count label comparisons per distinct build value and bytes retained. Swap codes between dictionaries, repeat a label under different codes, change generation and include unseen labels. |
| **J3 · Reject impossible probes early** (Conditional) | Existence and selective builds | 3.69% | Send the completed build membership proof into bound source demand. Use exact absence to prune a semi probe, retain an anti probe or emit the unmatched side of a left join before requesting build payload. | Count payload rows and bytes avoided. Exercise holes inside a key range, a Bloom false positive, residuals, NULLs and required hidden validation. Decline incomplete build evidence. |
| **J4 · Reduce repeated pairs before expansion** (Next) | Many probes to one build key | 16.21% | After pair acceptance, coalesce repeated group and build IDs into checked COUNT weights. Extend to sums only with proof of the same intermediate overflow and input order. | Count state updates per accepted pair. Test duplicate build keys, fanout, late residual rejection, zero contributions and intermediate overflow that would cancel in the final sum. |
| **J5 · Prove only selected OnPair values** (Prototype) | Prepared Vortex join 791 | Vortex only | Use the immutable encoded owner and the sorted unique present positions of one request to prove dictionary codes, token lengths and UTF-8. Reuse those covered positions in the existing hidden-value validator. | Count selected values actually converted, proof bytes and unproved cells. Keep repeated positions, masks, a damaged token, split UTF-8, mixed encodings and the first error. Never credit a whole chunk. |

## Grouped aggregation

Group ordinals, merge policy and statistical state in the shared operator. See the existing
[aggregate ordinals](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_ordinals.rs),
[aggregate count weights](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_count_weights.rs),
[statistics](../../shardloom-vortex/src/local_primitives/native_relational_statistics.rs),
[quantiles](../../shardloom-vortex/src/local_primitives/native_relational_quantiles.rs),
[aggregate distinct merge](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_distinct_merge.rs).

The [request catalog](../../benchmarks/traditional_analytics/query_surface/expanded_catalog.py)
binds the distinct expression as `AVG(DISTINCT signed_value + group_key)`
grouped by a nullable flag. The median coalesces missing values to zero.
The [resident median](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#compact-resident-quantiles)
already packs nearby integer frequencies. G4 needs evidence of costly
rank traversal in that state. G5 must preserve both parts of the average.

| Test | Request slice | Share of total gap | Change | What would decide it |
| --- | --- | ---: | --- | --- |
| **G1 · Assign an exact group to one owner** (First) | Many groups over several ranges | 6.99% | Use certified disjoint key ranges or an admitted exact partition of group IDs to update one state per group. Bypass repeated partial directories and remaps when their cost exceeds routing. | Count remapped IDs, duplicated states and bytes routed. Compare uniform, clustered and one-hot keys. Require deterministic first positions, a collision check and credit for every queue. |
| **G2 · Promote statistical state on the second value** (Conditional) | Sparse moments | 4.64% | Store an inline singleton for a group with one non-NULL value. Promote to the current moments state on a second contribution or a merge with another nonempty partial. | Count promotions and resident state bytes against added branches. Check empty and singleton population and sample semantics, extreme values, repeated merges and floating-point order. |
| **G3 · Select winners before combining final rows** (Conditional) | Ranked groups with a limit | 7.84% | Once group ownership is disjoint and complete, feed each owner’s best K plus offset to the existing final comparator. A losing local group cannot enter the global prefix. | Count final rows and keys materialized. Prove all aggregate errors first. Test a group that recurs in another batch, equal totals, NULL ordering, offset and ties at K. |
| **G4 · Index exact median blocks** (Conditional) | Repeated exact rank selection | 3.02% | Add coarse cumulative counts only over sufficiently populated blocks in the existing integer rank state. Use them to locate both middle ranks before visiting fine frequencies. | Count frequency blocks visited per answer versus updates to the index. Exercise long sparse tails, negative values, even counts, retraction and COALESCE to zero. Stop if maintenance dominates. |
| **G5 · Track distinct contributions by exact value** (Next) | AVG(DISTINCT expression) | 2.79% | Where signed expression results fit narrow local spans, mark each exact value once per group. Update the checked numerator and denominator only on first occurrence, including when combining disjoint contributions. | Count probes and retained bytes. Test duplicates across ranges, NULL groups, negative offsets, wide outliers, checked addition and averaging order. The current count-distinct merge alone is insufficient. |

## Sets

Proved populations, set membership and aggregate weights in the shared operator. See the existing
[filtered set](../../shardloom-vortex/src/local_primitive_relational_filtered_set.rs),
[batch replay](../../shardloom-vortex/src/local_primitive_relational_batch_replay.rs),
[set](../../shardloom-vortex/src/local_primitives/native_relational_set.rs),
[set dictionary](../../shardloom-vortex/src/local_primitives/native_relational_set_dictionary.rs),
[set integer](../../shardloom-vortex/src/local_primitives/native_relational_set_integer.rs).

The [filtered-set rewrite](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#shared-subset-grouping)
already removed a replay on held Parquet and Vortex inputs. The
[IPC attempt](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#shared-ipc-subset-reads)
read 272,960 metadata bytes instead of 5,312 on request 581. It lost
the prepared cohort. S1 must avoid a second directory read. In S2 use
the existing exact group rather than reviving the [second ordinal scheme](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#shared-right-ordinals).

| Test | Request slice | Share of total gap | Change | What would decide it |
| --- | --- | ---: | --- | --- |
| **S1 · Prove the IPC subset at binding** (First) | IPC EXCEPT and INTERSECT | 4.18% | Derive an exact same-generation, same-population proof from the already bound IPC demand. Pass it to the existing filtered-set rewrite that serves held Parquet and Vortex. | For request 581 check whether 1,348,776 delivered rows fall to one million with no extra footer bytes. Replace the file, leave a gap in coverage and vary a projection. |
| **S2 · Record membership in one bit per group** (Next) | Set output consumed by a reduction | 5.17% | Replace a filtered counter with an exact ever-matched bit only for existence consumers. Keep the first left representative and set the bit even if the first qualifying duplicate arrives late. | Check duplicate state writes and bytes per key. A NULL tuple, signed zero, a later matching duplicate and a matching last batch must agree with full set semantics. |
| **S3 · Feed multiplicities into COUNT** (Next) | Repeated population under UNION ALL | 3.14% | For a whole source plus a filtered copy of it, send the existing group counter a weight of one plus predicate truth. Apply argument validity without replaying a second stream. | Count visits and rows replayed. Include a NULL predicate, a NULL argument, a zero-weight group, checked overflow and differing sources. Only admit compatible COUNT consumers. |
| **S4 · Use dictionary identity for compound keys** (Conditional) | Repeated category and integer pairs | 5.33% | Use the bound dictionary domain to select a narrow exact integer directory per repeated label when profitable. Keep a distinct NULL position and confirm equality across changed dictionaries. | Count full tuple hashes, comparisons and allocated words. Test reordered codes, duplicate labels, a sparse extreme outlier, NULL fields and an invalid late dictionary value. |
| **S5 · Retire sealed ranges early** (Conditional) | Disjoint ordered or partitioned inputs | 5.17% | Where source bounds prove that both sides have finished a key range, finalize that range in the same set owner and release its membership state. Retain first-occurrence ordering when visible. | Measure peak retained keys and spill bytes. Use overlapping ranges, missing statistics, NULLs, late duplicates and cancellation. Without exact closure keep the normal lifetime. |

## Strings

Validity, encoded lengths and selected text in the shared operator. See the existing
[source demand](../../shardloom-vortex/src/local_primitive_relational_source_demand.rs),
[scalar batch](../../shardloom-vortex/src/local_primitives/native_relational_scalar_batch.rs),
[dictionary expression](../../shardloom-vortex/src/local_primitives/native_relational_dictionary_expression.rs),
[utf8](../../shardloom-vortex/src/local_primitives/native_utf8.rs),
[payload validation](../../shardloom-vortex/src/local_primitives/native_payload_validation.rs).

Parquet request 755 projected two fields and recorded 17,499,762 copied
input buffer bytes. These are observations for the whole request.
T3 requires an actual frequency consumer after the
[dictionary-mask loss](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#dictionary-predicate-masks).
T4 is an encoded-provider question. The
[FSST history](../benchmarks/native-requests-operator-trials-2026-12-16/README.md#selected-fsst-validation)
does not establish that the matched readers expose an eligible owner.

| Test | Request slice | Share of total gap | Change | What would decide it |
| --- | --- | ---: | --- | --- |
| **T1 · Remove the count-only field** (Prototype) | COUNT of a required integer | 4.86% | Use bound lineage and required source type to turn a count-only argument into a count of selected rows. Carry the original result name and type through the shared aggregate. | For request 755 check whether the projection shrinks from two columns to one. Verify nullable handles, outer joins, expressions that can fail and a field still required elsewhere. |
| **T2 · Decide character thresholds from byte bounds** (First) | `LENGTH(unicode_text) > 3` | 4.86% | With a proved valid UTF-8 owner, reject lengths up to 3 bytes and accept lengths above 12. Count Unicode scalar values only in the uncertain band, stopping after the fourth scalar. Generalize to checked thresholds. | Count values decided by offsets and bytes visited. Compare 3 and 4 scalars, 12 and 13 bytes, combining characters, NULLs and a malformed suffix without a validity proof. |
| **T3 · Evaluate repeated text once per dictionary value** (Next) | Repeated encoded values | 4.86% | Pass selected dictionary frequencies directly to the existing grouped or scalar count. Evaluate the condition once per referenced value when that replaces both a mask expansion and a second value walk. | Count distinct evaluations and expanded rows. Compare one code per row, heavy repetition, missing codes, selected NULLs, changing domains and unselected malformed entries. |
| **T4 · Count across compressed token boundaries** (Conditional) | Text filter, if compressed blocks reach it | 4.86% | For an admitted Vortex provider, summarize a token’s effect on UTF-8 validation and scalar count. Compose summaries over selected codes and escapes. Retain normal validation of demanded values. | First prove the layout reaches this predicate. Compare avoided decoded bytes with table cost. Split a scalar over two tokens, truncate an escape and corrupt a suffix. Decline unsupported encodings. |
| **T5 · Read byte lengths only for winners** (Next) | OCTET_LENGTH after ordered LIMIT | 1.24% | Preserve a verified offset owner until the final ordering by event time and row ID returns its positions. Gather just the 31 winning lengths where totality and validity are already proved. | Count text bytes and lengths inspected. Require the same output for NULLs, equal timestamps, multi-batch slices and an invalid losing row. Keep data-dependent sort keys eager. |

## Other families

Shared consumers across the eleven smaller families in the shared operator. See the existing
[subquery ready](../../shardloom-vortex/src/local_primitives/native_relational_subquery_ready.rs),
[subquery lookup](../../shardloom-vortex/src/local_primitives/native_relational_subquery_lookup.rs),
[unary explode](../../shardloom-vortex/src/local_primitive_unary_explode.rs),
[order completed](../../shardloom-vortex/src/local_primitives/native_relational_order_completed.rs),
[temporal](../../shardloom-vortex/src/native_temporal.rs),
[batch replay](../../shardloom-vortex/src/local_primitive_relational_batch_replay.rs).

These five tests target subqueries, nested values, numeric, temporal,
nullable, distinct, global aggregation and CTE composition. Keep the
remaining multiway joins, predicates and ordering in the controls.
The NULL-aware anti shape alone accounts for more than the net subquery
gap because positive membership wins offset it. O1 requires fewer
payload positions beyond the prior [integer lookup](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#integer-membership).
O2 starts after [bound list positions](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#bound-list-positions).
O4 starts after [ordered DISTINCT grouping](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#shared-ordered-distinct-groups).

| Test | Request slice | Share of total gap | Change | What would decide it |
| --- | --- | ---: | --- | --- |
| **O1 · Carry three-valued membership into the scan** (First) | NULL-aware NOT IN | 3.25% | Use the completed exact build, including empty and contains-NULL state, to classify a probe batch. Pass only surviving positions to the current grouped MIN consumer before asking for its payload. | Count payload positions and bytes requested. Test an empty set, NULL on either side, duplicate build values, holes within the range and an error in a rejected row. Retain the successful positive membership cases. |
| **O2 · Reduce list spans without expanding parents** (Next) | Grouped SUM of list children | 2.18% | After proving the stored child ranges, lend the current aggregate a parent group ordinal and each validated child span. Avoid repeating the parent key for each element. | Count expanded rows, key lookups and charged scratch. Cover empty, NULL and sliced parents, NULL children, overlapping or invalid ranges and checked overflow at a child boundary. |
| **O3 · Project safe expressions after ordering** (Next) | Integer, date and nullable projections | 4.48% | Carry source positions through the bounded ordering owner. Use exact range or type proofs to postpone total integer, date and nullable expressions until the final 31 positions. | Count evaluations before and after ranking. Include an overflowing losing row, leap days, a temporal limit, NULL ordering and a tie at the cutoff. Decline when proof or lineage is incomplete. |
| **O4 · Share exact identity with DISTINCT consumers** (Conditional) | Ordered tuples and scalar cardinality | 3.29% | Where a complete exact domain already exists, expose its first positions or cardinality to the relevant consumer without rebuilding a second row set. Use the declared equality and NULL policy of each operation. | First demonstrate duplicate indexing. Count stored keys and final comparisons. Distinguish SELECT DISTINCT NULL from COUNT(DISTINCT NULL), signed zero, collisions and paginated ties. |
| **O5 · Give both CTE consumers one retained selection** (Next) | Materialized projection plus a filtered consumer | 1.77% | Use Chrysalis coverage of the same generation and fields to lend immutable base columns plus a selection to the second consumer. Keep one Capillary charge until the last reader releases it. | Count copied bytes, lease duration and peak memory. Verify mismatched generations, different fields, partial coverage, cancellation of either branch and last-reader release. Preserve materialization semantics. |

## How to decide

1. Start at the [ordinary request](source-aware-execution-review-2026-12-13.md#what-an-ordinary-request-can-use).
   Prove the expensive work actually occurs under the existing grant.
   Locate the current Vortex provider or shared owner before adding code.
   For a previous loss, record its original scope and the changed physical
   precondition. Reject a duplicate or unreachable idea at this step.
2. Test both admission and refusal on the same action. Compare values,
   types, order and the first error with the original native semantics.
   Include cross-batch ties, denied optional memory, cancellation,
   generation changes and final credit release. Keep required validation
   even for discarded rows. No new user switch or parallel executor.
3. Confirm actual work removed with existing receipts or focused
   correctness-test counters. Look for extra bytes, remapping, state,
   conversion or reads transferred to a different stage. Keep
   [diagnostics](request-costs-2026-12-17.md) outside scored requests.
4. After local checks, compare one isolated change with its last retained
   parent under the [benchmark policy](../skills/benchmarking.md).
   Preserve every answer, both original failures, controls and individual
   regressions. A speed change must lower both complete engine totals
   (318 matched and 159 prepared) after identity, ownership, memory and
   correctness checks. A failed target hypothesis ends that line of
   investigation even if unrelated requests move. Record the timing
   disposition independently. No competitive claim follows from these
   local observations.
