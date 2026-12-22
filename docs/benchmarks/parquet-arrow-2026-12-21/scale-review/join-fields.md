# Where the two Vortex joins first differ

Start with source demand. On the [ranked count build](../ranked-key-sweep/README.md)
both Vortex inputs project ten additional fields for each join. This
difference precedes the hash lookup. All ten runs use the same direct
aggregate over exact match positions. For each query, all five inputs
agree on the matched population and final answer. These are two
different queries, so their ratio cannot measure growth with row count.

| Join | Source | Engine ms | Fields | Match batches | Matched positions | Validation obligations | Data bytes | Positional bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 5M inner | Parquet | 284.652 | 5 | 3,050 | 4,901,137 | 14,703,411 | 38,710,797 | — |
| 5M inner | IPC | 244.118 | 5 | 2,442 | 4,901,137 | 14,703,411 | 131,977,600 | — |
| 5M inner | Prepared Vortex | 627.404 | 15 | 2,442 | 4,901,137 | 63,714,781 | — | 577,095,276 |
| 5M inner | Direct Vortex | 623.576 | 15 | 2,442 | 4,901,137 | 63,714,781 | — | 558,989,404 |
| 5M inner | ORC | 286.746 | 5 | 2,442 | 4,901,137 | 14,703,411 | 24,304,095 | — |
| 1M full outer | Parquet | 51.991 | 5 | 489 | 1,000,000 | 3,000,000 | 7,010,863 | — |
| 1M full outer | IPC | 44.261 | 5 | 489 | 1,000,000 | 3,000,000 | 18,772,484 | — |
| 1M full outer | Prepared Vortex | 229.263 | 15 | 489 | 1,000,000 | 13,000,000 | — | 115,646,276 |
| 1M full outer | Direct Vortex | 227.868 | 15 | 489 | 1,000,000 | 13,000,000 | — | 111,810,460 |
| 1M full outer | ORC | 60.352 | 5 | 489 | 1,000,000 | 3,000,000 | 4,191,754 | — |

The last two columns have different scopes. Data bytes are the local
reader's demand counter. Positional bytes are completed reads on both
held files, including repeats and gaps between coalesced reads. Neither
measures device traffic, decoded bytes or the cost of an individual field.
The fact file accounts for 573,160,188 of the 577,095,276 positional
bytes in the prepared inner join. On direct Vortex it accounts for
555,080,268 of 558,989,404 bytes. No field-level split is available.

## Why projection differs

The [request](../../../../benchmarks/traditional_analytics/query_surface/adapters.py)
selects columns from a joined relation. The [binder](../../../../shardloom-vortex/src/local_primitive_relational_join_demand.rs)
can narrow two private local scans to the two keys and three payload
columns here. Held sources must also preserve errors on selected values.
The [held-field proof](../../../../shardloom-vortex/src/local_primitive_relational_held_demand.rs)
can discharge integers and some typed fields under exact conditions.
A UTF-8 declaration cannot prove the contents. Both Vortex scans retain

- `entity_label` on the build side
- `category`, `short_text`, `long_text`, `unicode_text`, `unique_text`,
  `optional_text`, `items`, `detail` and `json_text` on the fact side

The [counter](../../../../shardloom-vortex/src/local_primitive_relational_join_aggregate_probe.rs)
multiplies each frame's selected rows by the length of its validation
list. The 5M join therefore covers 49,011,370 extra obligations. The
1M join covers 10,000,000 extra. A proof can clear many of these at
once. There is no conversion count in those numbers.

## Validation and reuse

The December 22 maintainer decision distinguishes a lazy DataFrame
join's available columns from an explicit output list. An implicit
join can omit raw fields its consumers never use. Explicit selections,
typed outputs and SQL wildcards still own their declared values.
Predicates, keys, calculations, and their original errors remain
observable. The [new comparison](vortex-demand.md) establishes the
pre-change workload for this decision.

The [held input trial](../held-probe-pages/README.md) tested step 2
below with a later parent. It kept all validation obligations and
reduced the number of times the join bound the probe. Questions about
individual fields and physical reads remain open.

The [older field trace](../../../architecture/request-costs-2026-12-17.md#which-values-converted)
predates the [build-side token directory](../../native-requests-source-reuse-2026-12-16/README.md#hidden-vortex-token-runs).
That directory survives in the [current match owner](../../../../shardloom-vortex/src/local_primitives/native_relational_match_source.rs).
Re-running the earlier per-selection token experiment would repeat a
[rejected change](../../native-requests-source-reuse-2026-12-16/README.md#selected-onpair-text).
Start on the fact side instead.

1. Use a full-width source and a narrow projection with identical keys
   and selected answers. Check which fields reach the read and count
   creations of the fact owner, slices, gathers and decoded values
   separately. Include a malformed last selected value and one outside
   the selection. A narrower query is a control, never a replacement for
   the public request.
2. Keep the immutable input owner while advancing bounded match frames.
   Preserve the order of errors across frames and columns, nullable
   positions, exact aggregation order, cancellation and memory grants.
   Reject the idea if this simply moves work to larger intermediate
   buffers or changes which rows are observed. Keep the [ordinary path](../../../../shardloom-vortex/src/local_primitive_relational_join_aggregate.rs)
   for unsupported shapes within the same native operator.
3. Before omitting a field, require a proof for that exact file
   generation, field, logical type and validation rule. Missing,
   approximate, stale or contradictory evidence retains the field.
   If the scan still reads the same bytes, report only any measured
   reduction in work after delivery.

## Reproduction

From this directory, `python3.13 -IB join_fields.py` checks the ten
archived joins against [handoff records](handoff.json) and prints the
table. With the original candidate files, use
`python3.13 -IB join_fields.py --extract <candidate>` and compare stdout
to [join-fields.json](join-fields.json). The [extractor](join_fields.py)
checks the packet and stdout hashes, success, clock, native execution,
source contracts and join counters. It reads saved files only.
