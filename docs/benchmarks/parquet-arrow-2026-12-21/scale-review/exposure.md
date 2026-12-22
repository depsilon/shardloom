# Where shared execution spends its time

Use the [ranked count build](../ranked-key-sweep/README.md) as the fixed
reference here, even after later trials advance. Three queries dominate
the large-file opportunity. The wider workload makes a stronger case for
joins. The two findings can both be true because the [26 scale probes](../README.md)
and [489 workflows](../ranked-key-sweep/observations.csv) use different
data, queries, interfaces and worker limits.

## Two workloads, one clock

Each family share is its sum of engine seconds divided by the row total.
The original decision includes 159 requests each on Parquet, IPC and
prepared Vortex plus 12 interface controls. The five equal-sized rows
exclude those controls and include [two supplementary formats](../ranked-key-sweep/formats.csv).
Do not add them to the decision row. The joins column excludes the separate
multiway family. The remaining column includes all unlisted families.
Percentages round independently. The four examples compare the same
profile and query across formats. The scale profile in that table
differs from the separate Parquet probes below it.

| Population | Engine s | Joins | Grouped aggregation | Windows | Ordering | Remaining |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Decision (489) | 11.727 | 32.3% | 19.4% | 10.8% | 4.6% | 32.9% |

| Same requests | Engine s | Joins | Grouped aggregation | Windows | Ordering | Remaining |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet (159) | 3.698 | 25.4% | 21.4% | 12.7% | 4.1% | 36.4% |
| IPC (159) | 3.196 | 25.9% | 22.7% | 13.7% | 2.7% | 35.0% |
| Prepared Vortex (159) | 4.820 | 41.9% | 15.8% | 7.4% | 6.1% | 28.8% |
| Direct Vortex (159) | 4.827 | 41.6% | 15.8% | 7.4% | 6.1% | 29.0% |
| ORC (159) | 4.641 | 22.7% | 18.3% | 10.0% | 17.3% | 31.8% |

| Selected engine ms | Scale join | Million full outer group | Scale Top-K | Scale high-cardinality group |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 284.652 | 51.991 | 97.412 | 210.386 |
| IPC | 244.118 | 44.261 | 55.028 | 182.820 |
| Prepared Vortex | 627.404 | 229.263 | 238.824 | 197.521 |
| Direct Vortex | 623.576 | 227.868 | 236.044 | 190.445 |
| ORC | 286.746 | 60.352 | 634.774 | 205.215 |

| Scale join | Scan rows delivered | Source / operator workers | Output rows | Native peak MiB | Child peak RSS MiB | Grouping child peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 5,498,728 | 2 / 2 | 31 | 61.3 | 115.3 | 196.7 |
| IPC | 5,500,000 | 2 / 2 | 31 | 18.8 | 70.3 | 164.6 |
| Prepared Vortex | 5,500,000 | 2 / 2 | 31 | 52.6 | 524.2 | 191.9 |
| Direct Vortex | 5,500,000 | 2 / 2 | 31 | 52.4 | 519.7 | 191.7 |
| ORC | 5,500,000 | 2 / 2 | 31 | 71.1 | 74.0 | 167.8 |

| Parquet rows | Engine ms, all 13 | Engine ms, three text queries | Engine share | Data bytes read, text / all | Intake bytes copied, text / all |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1M | 131.928 | 60.243 | 45.7% | 7,866,594 / 37,349,244 | 7,762,682 / 7,762,682 |
| 5M | 503.980 | 276.251 | 54.8% | 50,845,444 / 215,702,702 | 88,297,520 / 88,308,120 |

| Top 100 | Input batches | Prefix batches | Validated rows | Detached rows | Prefix payload bytes copied |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1M | 140 | 500 | 1,000,000 | 20,100 | 732,607 |
| 5M | 620 | 2,460 | 5,000,000 | 27,080 | 986,997 |

The handoff table comes from [20 saved observations](handoff.json).
The first five numeric columns describe the scale join. Its final
column uses the high-cardinality grouped query as a control. Native
peak counts reserved buffers. The process high-water mark covers the
whole native child, including mapped pages, allocator retention,
libraries and setup. The peaks can occur at different times and must
not be subtracted. A larger process footprint on both Vortex joins,
despite similar rows and worker counts, calls for a check of how
many columns and ranges remain live during probe. These figures
cannot identify the owner, establish a memory leak or show how much
time that work consumed.

The text queries are the prefix filter, ordered DISTINCT and Top 100
with a projected label. On the [local same-file comparison](README.md)
they account for 69.2% of the **added gap in milliseconds** and 42.4%
of the **change in log ratios**. These use SQL through Arrow for every
engine. The 54.8% above measures their share of ShardLoom engine time
at 5M. None of the three percentages predicts recoverable time.

At 5M the three read 23.6% of demanded data bytes and account for
99.99% of copied intake buffer bytes. Those counters have different
boundaries. The latter excludes the prefix's own payload copies.
Transferred buffers are ownership changes. They do not measure physical
memory traffic. The [earlier coverage trial](../covered-domains/README.md)
reduced Top 100 intake copies by over 28 MB while engine time rose.
Use [work counts](../ranked-key-sweep/work.csv) to check the proposed
mechanism, and the whole workload to decide whether to keep it.

## Investigations in priority order

This ranking describes the earlier ranked count build. See the
[current execution queue](README.md#execution-queue-and-acceptance-tests)
for the order after the grouping and ordering trials.

### 1. Reduce what reaches the ordering heap

The [streaming sort](../../../../shardloom-vortex/src/local_primitives/native_relational_sort_streaming.rs)
already owns the winning prefix. A new page goes through payload and key
checks and can still cause another complete heap selection. Keep the
validation page size. After K stable winners exist, use their worst
first key to exclude strictly worse rows in bulk. Keep every tie that
could win on another key. Test rejecting entire pages before emitting
individual heap entries. A second step can lend a settled bound to the
next source unit. The two changes need separate evidence because
eliminating comparisons does not imply less decoding.

[DuckDB tests later keys on ties](https://github.com/duckdb/duckdb/blob/8d78114e90a53823803660bf821f6073ac87da8c/src/execution/operator/order/physical_top_n.cpp#L279-L351).
[ClickHouse uses a changing cutoff against granule bounds](https://clickhouse.com/blog/clickhouse-top-n-queries-granule-level-data-skipping).
Every group in the [5M file](inputs.json) has the same maximum.
The first technique can help even when the second excludes nothing.
Test descending and ascending keys, null placement, all ties, new winners
in the last page, offsets, malformed losing payloads and tight reservations.
Record validation rows, comparisons, batches, detached bytes and peak credit.
Stop if they merely move into a second heap or inflate the lifetime of wide values.

### 2. Keep existing dictionary reuse reachable

The sorted DISTINCT [binds to grouped execution](../../../../shardloom-vortex/src/local_primitive_relational_aggregate_bind.rs).
[RowSet](../../../../shardloom-vortex/src/local_primitives/native_relational_set.rs)
already tries a cross-batch [domain map](../../../../shardloom-vortex/src/local_primitives/native_relational_set_dictionary.rs)
ahead of its batch-local cache. It can compare a snapshot of up to
8,192 slots by validity, type and bytes. The file has 2,048 labels per
group. The [reader](../../../../shardloom-vortex/src/universal_format_io/demanded/parquet_decoder.rs)
chooses ordinary metadata with column coverage. Dictionary pages on disk
therefore cannot prove the operator saw a dictionary. The prefix has
a measured count of zero dictionary batches on this build. DISTINCT
has no equivalent raw measurement on the scored parent. A later
[fixture and trial](../dictionary-consumption/README.md) confirmed the
loss at the reader and at the offset dictionary wrapper. The mixed-key
request remains a separate test.

Check the actual consumer on a separate fixture. If it receives flat
labels, prefer a single source unit's encoded values for consumers that
can immediately reduce the codes. If it receives a dictionary, count
repeated domain checks before changing the map. [Velox's expression
evaluation](https://velox-lib.io/docs/develop/expression-evaluation.html)
illustrates reuse of deterministic dictionary work. Share facts only
within their proven lifetime. Rotate same-sized permutations, duplicate
values, mixed encodings, null codes and missing references. Preserve
every failure, credit and source release. Avoid another general coverage store.

### 3. Trace both sides of a join before changing the hash table

Prepared and direct Vortex have almost the same scale join and million
full outer costs. High-cardinality grouping on those same inputs is
much closer to Parquet and IPC. Compare [file evidence](../../../../shardloom-vortex/src/local_primitive_relational_source_facts.rs),
[probe selection](../../../../shardloom-vortex/src/local_primitives/native_relational_probe_filter.rs)
and [a completed match](../../../../shardloom-vortex/src/local_primitives/native_relational_join.rs)
at the first point where work diverges. The earlier [791 investigation](../../../architecture/source-aware-execution-review-2026-12-13.md#validating-hidden-fields-on-their-own-file)
used an older revision. Reusing its validation cost as today's explanation
would be misleading.

Hold output cardinality fixed and vary key width, build cardinality, order
and payload width separately. Then hold the build fixed and vary match
fan-out. Count build bytes, validated fields, avoided probes, matched
positions, repeated gathers and partial states. For unique matches, test
carrying probe order directly when all rows survive. Polars [proves a
unique build](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-stream/src/nodes/joins/equi_join/probe.rs#L539-L549) before
[reusing that order](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-stream/src/nodes/joins/equi_join/probe.rs#L694-L702).
Duplicate keys, residual predicates, null extension, outer unmatched rows
and hidden-field errors are required controls. If work diverges before
the first match, fix source demand first. The [ten saved joins](join-fields.md)
show that both Vortex inputs already diverge at projection. Prioritize
fact-side field demand and validation before changing the index.

### 4. Decide on local reduction from observed keys and bytes

At 5M, low-cardinality grouping emits 256 partial groups for 64 final
groups. The high-cardinality case emits 200,000 for 50,000. Both reduce
5M rows substantially. The two-key query also imposes an ordered limit.
Its 39,956 emitted and 36,566 final groups are not an unrestricted
estimate of distinct keys. Measure local updates, bytes per state, rows
eliminated before exchange and merge work independently.

[DataFusion samples the reduction ratio](https://github.com/apache/datafusion/blob/500744d5c25499055e3b2ca46b022bc425989203/datafusion/physical-plan/src/aggregates/skip_partial.rs#L93-L108)
[under eligibility checks](https://github.com/apache/datafusion/blob/500744d5c25499055e3b2ca46b022bc425989203/datafusion/physical-plan/src/aggregates/grouped_hash_stream.rs#L543-L573).
Polars checks [state growth](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-stream/src/nodes/group_by/sink.rs#L223-L270)
and [miss concentration](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-stream/src/nodes/group_by/sink.rs#L369-L411).
Start with ShardLoom's existing exact partials. Hold rows constant and
vary the number of keys, hot-key frequency and whether workers share
key ranges. Compare per-lane skew, state bytes, probes and merge time.
Do not change aggregation order for an order-sensitive operation or
skip overflow checks on a losing group.

### 5. Choose a selection by its next consumer

The [Parquet selection](../../../../shardloom-vortex/src/universal_format_io/demanded/selection.rs)
already has runs and masks. [LocalSelection](../../../../shardloom-vortex/src/local_primitive_relational_selection.rs)
can retain one run or use compact ordinals. A fragmented mask may need
neither conversion nor a gathered array if a count, sum or join can
consume it immediately. Compare equal survivor counts in one run,
alternating runs and random positions, including a nullable payload.
Record transitions, full-width passes, gathering, decoded payload rows
and credit. Preserve source coordinates and duplicate selections.
[Roaring's work on container choice](https://arxiv.org/abs/1603.06549)
is useful background. No new bitmap dependency is needed.

### 6. Distinguish memory locality from scheduling

The [separate worker trace](../shared-costs/README.md) found no completed
capacity or worker-limit waits. Ordered consumption dominated Top 100,
while the join caller waited for producers. The intervals overlap.
Use [existing task ownership](../../../../shardloom-vortex/src/scheduler_bridge.rs)
to compare work per lane and last-finisher delay at fixed data and grant.
Then vary probe-table size and key layout with work distribution fixed.
A sharp cost change at constant comparisons would justify a focused
cache study. [Main-memory join experiments](https://cs.uwaterloo.ca/~tozsu/ddbms/publications/other/ICDE13_conf_full_612.pdf)
show why sizes, ordering and processor matter. A [batch hash table study](https://drops.dagstuhl.de/entities/document/10.4230/LIPIcs.ECOOP.2023.27)
suggests separating independent probes to increase locality. The current
measurements contain no CPU cache-miss counts.

Apply [PulseWeave](../../../architecture/pulseweave-runtime-control.md)
as advice only. A real scheduling experiment would assign finite work
units within the current grant, show changed assignments at the executing
owner and keep queued and held bytes charged through final consumption.
Do not increase a grant merely because a caller waited for a result.

### 7. Reuse window order and improve physical layout only where proven

Windows account for 10.8% of the decision clock. The rival window always
handles 10,000 rows and cannot test growing partitions. Count repeated
[partition ordering](../../../../shardloom-vortex/src/local_primitives/native_relational_window_group_order.rs)
for compatible LEAD, LAG and frame expressions using the same nullable
keys. Change frame endpoints and peer density independently. Keep stable
ties and offset defaults. The [rejected histogram](../window-partition-histogram/README.md)
does not justify another identical trial.

For recurring scans, compare source sizes and selection locality before
considering a new prepared layout. Measure preparation, incremental
storage and per-read saving separately. If the saving is positive, the
break-even number of reads is preparation overhead divided by per-read
saving, rounded up. Retain a direct first read as a control. No implicit
rewrite or query-specific precomputation.

## Decision and reproduction

These are hypotheses for item 20. Start with small untimed correctness
fixtures that distinguish each mechanism. Keep new instrumented profiles
separate from performance observations. The [fixed-size isolation](README.md#separating-row-group-width-from-prior-use)
already separates group width and prior use. A later scale study should
add rows at fixed width, distribution, input order, memory and worker
count before changing any one of those factors. Compare per-row growth
as well as totals. Isolate registration and first use. The existing
[Python evidence](../shared-costs/README.md) addresses a separate cost
that cannot explain the engine's marginal row cost.

Require complete answers, deterministic errors, bounded ownership and
native execution. Test SQL and DataFrame calls against the same shared
owner. Preserve the original 489-workflow result. Apply the updated
[three-workload comparison](../workloads.md) to new trials and publish
adverse cases and separate engine totals. These local observations
do not close CG-5 or CG-6.

Run `python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/scale-review/exposure.py`
from the root. It verifies the trial and formats before rendering every
table above. [Raw counter reproduction](README.md#reproduction) also
needs the original local files. Run `python3.13 -IB handoff.py <candidate>`
from this directory to reproduce `handoff.json`. The argument is the
original ranked count candidate folder containing `packets/`,
`direct-vortex/` and `orc/`. It checks the packet and result digests
and correlates the native counts to the frozen observations. None of
these analyses executes a query.
