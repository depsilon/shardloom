# Why the relative gap widens with more rows

**First reduce the work that crosses the reader and operator boundary.** On the
[ranked count build](../ranked-key-sweep/README.md), ShardLoom's public cost
for the next four million rows was much higher even when the retained engine
used four workers. Reusing columns can help, but the gap survives without
reuse. Three queries explain most of the extra milliseconds. The same
three explain less than half the increase in the geometric mean. Use both
measures to choose work.

## Same clock, different questions

The [local comparison](../README.md) uses one verified observation per
query and size on Apple M5. Each rival column uses its saved measurements.
The measurement starts at SQL construction after registration and ends at
Arrow return. The supplied Linux timings have a different build, machine,
affinity and repetition policy. Do not combine them.

* For absolute cost, subtract the fastest rival on **that query at that
  size**. The added gap is the difference of those two signed gaps.
  A negative value offsets other gaps.
* To explain a changing geometric mean, use the change in the logarithm
  of each query's ratio divided by the sum of these changes. For example,
  two-key grouping has a larger absolute gap at 5M and a smaller relative
  one. Its negative contribution is intentional.
* For each individual engine, divide its change in elapsed nanoseconds
  by four million. These are two-point differences, sensitive to startup,
  compression, scheduling and prior requests. They are neither CPU costs
  nor a fitted complexity model. Exclude the first scan, which includes
  deferred initialization, and the window with only 10,000 eligible rows.
  The totals sum the slopes of the named queries.

| Query | 1M gap ms | 5M gap ms | Added ms | Share of added ms | Share of ratio growth |
| --- | ---: | ---: | ---: | ---: | ---: |
| string_filter | 15.929 | 91.925 | 75.996 | 26.1% | 22.8% |
| top_k | 21.103 | 90.740 | 69.637 | 23.9% | 6.0% |
| string_distinct | 15.595 | 71.301 | 55.706 | 19.2% | 13.5% |
| inner_join | 5.173 | 23.993 | 18.820 | 6.5% | 11.3% |
| low_group | 3.204 | 20.203 | 16.999 | 5.8% | 13.8% |
| left_join | 1.979 | 16.957 | 14.978 | 5.1% | 11.4% |
| high_group | 9.703 | 22.472 | 12.768 | 4.4% | 0.3% |
| nullable_agg | 2.288 | 11.590 | 9.302 | 3.2% | 9.7% |
| broad_filter | 2.362 | 10.288 | 7.926 | 2.7% | 7.3% |
| multikey_group | 7.672 | 13.191 | 5.519 | 1.9% | -4.6% |
| selective_filter | 0.032 | 2.220 | 2.188 | 0.8% | 6.5% |
| scan_sum | 11.656 | 12.384 | 0.728 | 0.3% | -0.3% |
| window | -0.045 | 0.252 | 0.297 | 0.1% | 2.3% |
| **Three text-bearing queries** | 52.627 | 253.966 | 201.340 | 69.2% | 42.4% |
| **All** | 96.651 | 387.515 | 290.865 | 100.0% | 100.0% |

| Comparison | 1M | 5M |
| --- | ---: | ---: |
| All 13 | 2.517× | 3.674× |
| Excluding the first scan and fixed window | 2.629× | 4.075× |
| Also excluding the three text-bearing cases | 1.835× | 2.585× |
| Selective and broad filters plus inner join | 1.698× | 2.561× |

| SQL through Arrow, ns per added row | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| top_k | 20.00 | 2.62 | 3.21 | 2.59 |
| string_filter | 19.43 | 0.43 | 1.07 | 1.22 |
| string_distinct | 14.55 | 13.93 | 0.63 | 1.10 |
| multikey_group | 9.29 | 7.91 | 13.26 | 10.72 |
| inner_join | 5.69 | 1.28 | 1.17 | 0.98 |
| left_join | 5.35 | 1.75 | 2.59 | 1.61 |
| low_group | 5.19 | 1.46 | 1.46 | 0.94 |
| high_group | 5.14 | 2.50 | 3.31 | 1.95 |
| nullable_agg | 3.00 | 0.68 | 1.21 | 0.88 |
| broad_filter | 2.75 | 0.79 | 1.55 | 0.74 |
| selective_filter | 0.96 | 0.38 | 1.13 | 0.66 |
| **Three text-bearing queries** | 53.99 | 16.98 | 4.91 | 4.91 |
| **Three numeric controls** | 9.39 | 2.45 | 3.85 | 2.39 |
| **All 11** | 91.35 | 33.72 | 30.60 | 23.40 |

The 11-query change is 91.35 ns per added row across the requests, against
33.72, 30.60 and 23.40 ns respectively. Even if the three text costs
vanished, the numeric controls warrant an independent investigation. They
used **zero** prior field rows and copied **zero** columnar intake buffer
bytes at both sizes in the [native records](../ranked-key-sweep/work.csv).
This does not exclude decoding, kernel allocations, masking or state updates.
The rival comparison also has exceptions. Polars' DISTINCT slope is close
to ShardLoom's. The two-key slope is already lower than DuckDB's and
DataFusion's on this build.

## Separating row-group width from prior use

The original files grew from 1M to 5M with exactly 20 row groups each.
The unscored [controlled study](isolate.py) used the unchanged ranked
count wheel. At each size it rewrote the same ordered table with both
widths. It compared every row with its source, reproduced each original
layout byte for byte and checked an independent copy of each file.

Each cell started in a new worker with the same public context settings.
Before the measured query, a different query read either a byte-identical
copy or the target itself in that context. Both arms recreated both
declarations. No answer cache was requested. Both conditions do work
before the target query. They are not cold-OS-cache tests. A different
file can also change metadata reuse and OS cache residency. Prior use is
the intervention. The number of satisfied field rows is an observation.
A held source can decline reuse.

| Target | Primer | Overlapping fact fields |
| --- | --- | --- |
| Prefix | DISTINCT | label |
| Low-cardinality group | Scan and sum | value |
| Inner join | High-cardinality group | uid, value |
| Top 100 | DISTINCT | label |
| Broad filter | Low-cardinality group | bucket, value |
| DISTINCT | Top 100 | label |

The guarded study verified all **96** complete answers, native clocks and
no-fallback reports. One observation per cell, alternating condition order.
The table shows the second query's engine clock and decimal MB. Field rows
count a row once for each requested field supplied by prior coverage.
All copy controls had zero hits. Intake copies exclude other allocations.

| Query | Rows | Group | Engine ms, copy / same | Reused field rows, same | Read MB, copy / same | Intake copies MB, copy / same |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| string_filter | 1M | 50k | 26.344 / 21.157 | 850,000 | 4.262 / 2.999 | 6.696 / 1.011 |
| string_filter | 1M | 250k | 23.693 / 20.396 | 250,000 | 3.479 / 3.129 | 6.183 / 4.547 |
| string_filter | 5M | 50k | 102.954 / 102.634 | 0 | 21.311 / 21.311 | 31.112 / 31.112 |
| string_filter | 5M | 250k | 100.904 / 99.224 | 0 | 17.395 / 17.395 | 30.720 / 30.720 |
| low_group | 1M | 50k | 6.458 / 6.630 | 800,000 | 3.537 / 1.316 | 0.000 / 0.000 |
| low_group | 1M | 250k | 6.097 / 5.785 | 250,000 | 2.834 / 2.315 | 0.000 / 0.000 |
| low_group | 5M | 50k | 29.712 / 30.041 | 0 | 17.682 / 17.682 | 0.000 / 0.000 |
| low_group | 5M | 250k | 27.797 / 30.556 | 0 | 14.172 / 14.172 | 0.000 / 0.000 |
| inner_join | 1M | 50k | 8.856 / 6.879 | 1,800,000 | 5.936 / 0.596 | 0.000 / 0.000 |
| inner_join | 1M | 250k | 4.331 / 4.518 | 1,000,000 | 4.460 / 2.232 | 0.000 / 0.000 |
| inner_join | 5M | 50k | 56.013 / 51.970 | 3,500,000 | 29.660 / 19.279 | 0.000 / 0.000 |
| inner_join | 5M | 250k | 31.408 / 30.107 | 3,500,000 | 22.290 / 14.489 | 0.000 / 0.000 |
| top_k | 1M | 50k | 27.971 / 26.404 | 900,000 | 7.153 / 5.815 | 6.696 / 0.707 |
| top_k | 1M | 250k | 26.184 / 25.790 | 250,000 | 5.533 / 5.183 | 6.183 / 4.368 |
| top_k | 5M | 50k | 118.075 / 119.023 | 0 | 35.760 / 35.760 | 30.667 / 30.939 |
| top_k | 5M | 250k | 110.585 / 108.925 | 500,000 | 27.662 / 26.961 | 30.310 / 27.170 |
| broad_filter | 1M | 50k | 4.110 / 2.189 | 1,700,000 | 3.537 / 0.531 | 0.000 / 0.000 |
| broad_filter | 1M | 250k | 3.347 / 3.123 | 1,000,000 | 2.834 / 1.417 | 0.000 / 0.000 |
| broad_filter | 5M | 50k | 19.403 / 16.703 | 3,000,000 | 17.682 / 12.378 | 0.000 / 0.000 |
| broad_filter | 5M | 250k | 16.193 / 15.019 | 2,500,000 | 14.172 / 10.629 | 0.000 / 0.000 |
| string_distinct | 1M | 50k | 17.562 / 16.825 | 850,000 | 1.486 / 0.223 | 6.598 / 0.935 |
| string_distinct | 1M | 250k | 21.723 / 17.942 | 250,000 | 1.402 / 1.051 | 5.382 / 3.860 |
| string_distinct | 5M | 50k | 81.817 / 81.500 | 0 | 7.430 / 7.430 | 30.939 / 31.112 |
| string_distinct | 5M | 250k | 78.510 / 79.607 | 250,000 | 7.009 / 6.658 | 29.215 / 28.201 |

* **No general increase in per-row engine cost.** At each fixed width,
  five of six copy controls grew less than 5×. The inner join grew
  6.32× at 50k and 7.25× at 250k. It warrants separate investigation.
  The original cross-engine ratios can still worsen because competitors
  also amortize fixed work, often much more effectively.
* **Larger groups helped at 5M.** With zero hits, increasing
  width reduced the six-query engine sum from 407.974 to 365.397 ms
  and demand reads from 129.525 to 102.699 MB. The join accounted for
  24.605 ms of the difference. Its requests fell from 202 to 42 and
  output batches at intake fell from 173 to 31. Both runs checked 5M
  probe keys and decoded 100,361 matching payload rows. This experiment
  changes physical encoding, group count and the cost of per-group
  setup together. It does not identify one of those as the sole cause.
* **Reuse matters most on the smaller inputs.** At the original 1M width,
  the six-query sum fell from 91.301 to 80.083 ms with prior use.
  At the original 5M width, demand reads fell from 102.699 to 90.304 MB
  and engine time moved from 365.397 to 363.438 ms. Some individual
  cases moved in the opposite direction. The small difference cannot
  establish a stable speedup. The [bounded coverage store](../../../../shardloom-vortex/src/resident_columnar_coverage.rs)
  caps retained bytes at 32 MiB and may evict earlier regions during
  a new scan. No across-the-board budget increase follows from this test.

## Where work expands

1. **The prefix loses its encoded domain.** [File inspection](inputs.json)
   found exactly 2,048 labels per group, 64 matching labels in every
   dictionary, zero plain label rows and no column or offset indexes.
   Both sizes contain 40,960 dictionary entries across the 20 groups.
   Every group spans matching and nonmatching values. Footer range pruning
   alone cannot solve this query. The page count per label chunk rose from
   3 to 13. Compressed label bytes rose from 1,485,932 to 7,008,828.
   Neither file has five million independent strings.
2. The [decoder](../../../../shardloom-vortex/src/universal_format_io/demanded/parquet_decoder.rs)
   requests ordinary metadata for held column coverage. That can remove
   access to dictionary codes even for a cache miss. The [scan](../../../../shardloom-vortex/src/local_primitive_relational_scan.rs)
   admits up to 8,192 rows, while the [expression batch](../../../../shardloom-vortex/src/local_primitive_prepared_relational.rs)
   defaults to 2,048. The [text evaluator](../../../../shardloom-vortex/src/local_primitives/native_relational_dictionary_expression.rs)
   declines dictionary memoization when domain size is at least the
   current slice length. In this run, the evaluator saw no dictionary
   at all. [Observed counts](counters.json) rose from 140 to 620 input
   batches and 500 to 2,460 text batches. It called the row kernel 1M
   and 5M times. [Retaining more dictionary data](../covered-domains/README.md)
   also left 5M calls in that earlier experiment. That trial has a
   different parent. It is evidence about work counts only.
3. **Earlier decisions materially change that path.** A [separate,
   dropped implementation](../borrowed-text-predicate/README.md) made
   the exact lower and upper prefix bounds visible before payload decode.
   The [key reader](../../../../shardloom-vortex/src/universal_format_io/demanded/early_filter.rs)
   uses [native masks](../../../../shardloom-vortex/src/native_mask.rs).
   Vortex can [compare a constant with dictionary values](../../../../vendor/vortex-array/src/arrays/dict/compute/compare.rs)
   when there are at least as many codes as values. The observed proof
   covers mask selection and payload count. It does not count internal
   Vortex comparisons. The 5M filter fell from 95.389 to 18.225 ms
   of engine time. The combined build lost the 489-workflow test and
   is excluded. A missing text counter on that path means unavailable.
4. **Top 100 concentrates work after the readers.** The 5M query used
   four source workers and one operator worker. The [previous trace](../shared-costs/README.md)
   placed 100.174 of 108.421 ms inside the caller's ordered consumption
   callback. That callback includes downstream work. Producer waits
   overlap it. The [ranked reader](../../../../shardloom-vortex/src/universal_format_io/demanded/ranked_admission.rs)
   conservatively declines when K is at least the number of groups.
   Here K is 100 and there are 20 groups. [Streaming order](../../../../shardloom-vortex/src/local_primitive_relational_transform.rs)
   instead admits a single global prefix. On the ranked count build
   262 batches detached 27,080 candidate rows. Avoid dispatching or
   copying losing payloads before their order is known.
5. At 5M every group reaches the same maximum value, 9,999. There are
   247 ties for 100 positions. The last winning ID is 1,892,371 in
   the eighth group. At 1M the 100th value is 9,998 and winners span
   19 groups. A maximum alone cannot implement this order. A conservative
   bound may use the ID minimum after proving the value bound and tie
   direction, provided required validation still runs. The observed
   winning group IDs are never input to that decision.
6. **The join waits before consuming batches.** A separate [worker trace](../shared-costs/README.md)
   placed 95.2% of that query's engine time in receive. This includes
   waiting for ordered producers. It cannot be assigned to disk I/O.
   For a consecutive integer build, [the join index](../../../../shardloom-vortex/src/local_primitives/native_relational_index_adaptive.rs)
   can certify the interval. The [probe filter](../../../../shardloom-vortex/src/local_primitives/native_relational_probe_filter.rs)
   can emit both bounds and membership. Check where identical bounds
   have already been applied before asking for another membership pass.
   The [selection owner](../../../../shardloom-vortex/src/universal_format_io/demanded/selection.rs)
   already chooses runs or a bitmap. Count passes over the same mask,
   retained key fragments and payload requests before changing its
   representation.

## What the open-source engines tell us

The [comparison harness](../../../../benchmarks/traditional_analytics/query_surface/arrow_comparison/run.py) records clocks, versions and results. It does not record the rivals' executed plans. The following are implementation facts and conditions. They identify experiments for ShardLoom. They cannot establish which code ran in a particular rival query or how much time it saved.

### Reuse the cheapest representation that can answer the question

* DuckDB 2.0.1 can [evaluate a safe filter on the Parquet dictionary](https://github.com/duckdb/duckdb/blob/8d78114e90a53823803660bf821f6073ac87da8c/extension/parquet/decoder/dictionary_decoder.cpp#L52-L94) and [reject unsafe cases](https://github.com/duckdb/duckdb/blob/8d78114e90a53823803660bf821f6073ac87da8c/extension/parquet/decoder/dictionary_decoder.cpp#L155-L192). Its [group table](https://github.com/duckdb/duckdb/blob/8d78114e90a53823803660bf821f6073ac87da8c/src/execution/aggregate_hashtable.cpp#L470-L554) can map dictionary entries to group locations and preserve those mappings with a stable identity. The checks differ when identity is absent. This separates the lifetime of reusable work from the batch passed to an operator.
* Polars 2.2.0 has [literal prefix recognition](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-sql/src/sql_expr.rs#L439-L461) and [dictionary filtering for binary views](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-parquet/src/arrow/read/deserialize/binview/mod.rs#L555-L593). The [mask cases](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-parquet/src/arrow/read/deserialize/dictionary_encoded/predicate.rs#L13-L32) distinguish zero, one and multiple matches. The 64 matching labels here rule out an optimization that accepts exactly one code. [Row-group prefilter eligibility](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-stream/src/nodes/io_sources/parquet/row_group_decode.rs#L146-L177) is conditional. The [physical dictionary decoder](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-io/src/parquet/read/mmap.rs#L78-L111) also accounts for rows kept, dictionary length and bytes.
* The DataFusion 55.0.0 Python distribution [locks the core to 55.2.0](https://github.com/apache/datafusion-python/blob/55.0.0/Cargo.lock#L784-L791) and [Parquet to 59.3.0](https://github.com/apache/datafusion-python/blob/55.0.0/Cargo.lock#L2708-L2715). Its [configuration](https://github.com/apache/datafusion/blob/500744d5c25499055e3b2ca46b022bc425989203/datafusion/common/src/config.rs#L1224-L1252) defaults to view types, with decoder filter pushdown disabled. Arrow's [byte-view reader](https://github.com/apache/arrow-rs/blob/f90e061326bd821a7af09281d9e92de6f3b603d9/parquet/src/arrow/array_reader/byte_view_array.rs#L481-L508) can reuse dictionary views, its [prefix predicate](https://github.com/apache/arrow-rs/blob/f90e061326bd821a7af09281d9e92de6f3b603d9/arrow-string/src/predicate.rs#L118-L136) works on bytes, and DataFusion offers [view-specific grouping](https://github.com/apache/datafusion/blob/500744d5c25499055e3b2ca46b022bc425989203/datafusion/physical-plan/src/aggregates/group_values/mod.rs#L174-L197) and [interning](https://github.com/apache/datafusion/blob/500744d5c25499055e3b2ca46b022bc425989203/datafusion/physical-plan/src/aggregates/group_values/single_group_by/bytes_view.rs#L46-L73). Avoiding text copies and avoiding predicate calls are different interventions. The [DataFusion team's pushdown study](https://datafusion.apache.org/blog/2025/03/21/parquet-pushdown/) also explains how extra decoding can outweigh sparse selection.

### Reduce before synchronization

* [DuckDB's local Top-N heaps and combine](https://github.com/duckdb/duckdb/blob/8d78114e90a53823803660bf821f6073ac87da8c/src/execution/operator/order/physical_top_n.cpp#L514-L547), [Polars' small-K path](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-stream/src/nodes/top_k.rs#L37-L94) and [candidate positions](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-stream/src/nodes/top_k.rs#L200-L266), and [DataFusion's threshold filter](https://github.com/apache/datafusion/blob/500744d5c25499055e3b2ca46b022bc425989203/datafusion/physical-plan/src/topk/mod.rs#L397-L464) all permit substantial candidate rejection before a final merge. [Dynamic filters](https://datafusion.apache.org/blog/2025/09/10/dynamic-filters/) can also feed a bound back toward storage. Value ties and source order determine what a bound can legally skip here.
* DuckDB's [perfect aggregate](https://github.com/duckdb/duckdb/blob/8d78114e90a53823803660bf821f6073ac87da8c/src/execution/physical_plan/plan_aggregate.cpp#L131-L243) and [join admission](https://github.com/duckdb/duckdb/blob/8d78114e90a53823803660bf821f6073ac87da8c/src/execution/operator/join/perfect_hash_join_executor.cpp#L69-L129) use checked type, range and shape information. Its [aggregate executor](https://github.com/duckdb/duckdb/blob/8d78114e90a53823803660bf821f6073ac87da8c/src/include/duckdb/common/vector_operations/aggregate_executor.hpp#L63-L89) has a separate validity-aware loop. Polars has [integer grouping with null and thread guards](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-core/src/frame/group_by/into_groups.rs#L23-L59) and [size-dependent join construction](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-ops/src/frame/join/hash_join/single_keys.rs#L10-L74). The [dense probe](https://github.com/duckdb/duckdb/blob/8d78114e90a53823803660bf821f6073ac87da8c/src/execution/operator/join/perfect_hash_join_executor.cpp#L279-L309) evaluates the key vector and [maps positions](https://github.com/duckdb/duckdb/blob/8d78114e90a53823803660bf821f6073ac87da8c/src/execution/operator/join/perfect_hash_join_executor.cpp#L372-L403) with validity and bounds checks, then can reference the probe side if all qualify. A small build and five million probes need separate decisions. A worker count alone says little about which work is parallel.
* Polars exposes a [mask transition cost estimate](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-io/src/parquet/read/read_impl.rs#L478-L499). In the streaming reader, [payload deserialization](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-stream/src/nodes/io_sources/parquet/row_group_decode.rs#L1154-L1175) can receive a mask. A [mask consumer](https://github.com/pola-rs/polars/blob/08b2814ce6386c0efe0fea512912353f42a8b7b6/crates/polars-parquet/src/arrow/read/deserialize/utils/mod.rs#L212-L279) distinguishes runs on required data from packed selection and validity on nullable data. This does not establish that the streaming path calls the cost helper. Our pinned [Parquet reader](../../../../vendor/parquet/src/arrow/arrow_reader/selection/cursor.rs) already chooses a representation by average run length. Test reducing the work requested of that reader or retaining a proof it cannot infer.

All links above are for design review. No rival code is incorporated into ShardLoom and no external engine is used to answer ShardLoom requests.

## Execution queue and acceptance tests

Start with [prepared and direct Vortex](vortex-demand.md). Test field
demand, then the Top-K payload, then sparse reads. Each change must
operate in the shared engine or at the existing file boundary. Keep the
[mixed grouping build](../mixed-group-intake/README.md) as the parent.
The [ordered text trial](../ordered-dictionary-payload/README.md)
improved Top 100 at both sizes but increased the overall score.

The [exact interval trial](../exact-source-intervals/README.md)
tested the prefix and dense membership proposals together. It lowered
the 26-query engine total by 14.3% but increased the original 489
workflow total by 0.44%. Preserve this observation separately from
the later combined test on the retained dictionary build. The maintainer
subsequently retained `e0eab4b06` by explicit exception.

The [first Top-K trial](../ordered-page-cutoff/README.md) reduced
the 5M prefix batches from 2,460 to 620, still validating all 5M rows.
The original 489 workflows rose 0.31%. Keep that observation. The remaining
ordering question is whether the reader can delay fetching payload
for proven losers without hiding invalid values.

The [single text reduction](../dictionary-consumption/README.md)
kept dictionary codes through the shared reducer. On the 5M Parquet
probe the same 20 groups took 15.121 ms instead of 75.228 ms. The
original 489 workflows rose 0.67%. The maintainer retained this build
after considering the two larger workloads. The original DISTINCT
groups two fields. The [mixed grouping trial](../mixed-group-intake/README.md)
extended the handoff to integer and text pairs. Retain it by exception.
The three-workload score rose 0.40% while all eight mixed cases improved.

The [combined trial](../scale-intervals-and-ordering/README.md)
improved [all three workloads](../workloads.md) on the retained
dictionary build. At 5M, prefix filtering and Top 100 used 83.73%
and 33.51% less engine time. The original character-length filters
got slightly slower. The scan still validates every ordered row.
Retain this build and use it as the next comparison.

[Measurements across both workloads](exposure.md) rank these tests.
Each row needs a counter at the executing operator, an untimed control
and the same public answers. A useful change can reduce a local work
count while increasing total cost.

| Priority | Change in shared execution | Evidence of less work | Controls |
| --- | --- | --- | --- |
| 1. Vortex joins and subqueries | Remove unused raw fields in implicit lazy joins. Trace the [remaining obligations](join-fields.md) to their producers. Reuse matched positions and checked encoded values across frames. | Compare the same joins across five formats. Count fields, selected positions, conversion work, retained bytes and file reads independently. | Explicit outputs, duplicate keys, aliases, null-aware membership, match fan-out, invalid matched and unmatched values, residuals and source replacement. |
| 2. Vortex Top-K | Tested page rejection and compaction. Next, use the winner bound before payload handoff when validation permits. | Count payload rows fetched, prefix batches, heap selections, comparisons, detached values and bytes. | Final tie breaker, nullable keys, offsets, projected streams, wide invalid losers and scarce credit. |
| 3. Vortex file reads | Use the existing provider to submit disjoint spans together. Keep ownership for each returned buffer. | Compare worker jobs, useful and completed bytes, peak grants and last-owner release. | Dense sequential reads, tiny budgets, changed generations, partial failure, cancellation and no hidden prefetch. |
| 4. Grouping | Compare the cost of worker reduction with state bytes and final merge work on high-cardinality counts and integer pairs. | Measure lane skew, inflight state and final merge cost at fixed cardinality, then vary cardinality. | Overflow, nullable measures, one hot key, disjoint or shared worker domains, changed dictionary identities and revoked memory. |
| 5. Scan and sum | Reuse selection and validity information for broad and nullable reductions. | Count payload reads, validity visits, and state updates. | Missing values, all-null input, overflow, partial reads and previous coverage. |
| 6. Filters | Let the next consumer take a physical mask, run or row selection without a second assembly. | Count decoded keys, transitions, payload rows, partial sums and gathered bytes. | Equal selectivity with clustered, alternating and scattered positions, nullable payloads, no matches, duplicate coordinates and late errors. |
| 7. Locality and workers | Keep the grant fixed. Vary probe table size and order separately from work assignment. | Compare comparisons, held bytes, work per lane and last finish. Require an applied assignment for a scheduling claim. | Cancellation, uneven input, blocked consumers, bounded queues and no hidden warming. |
| 8. Windows | Share partition and peer order across compatible frames. Test growing partitions outside the fixed 10K comparison. | Count partition builds, sorting, peer visits and frame updates. | Stable ties, shifts, null placement, changed frame ends and incompatible order. |

For each reader, check the first call and explicit prior use. Include
data larger than the resident coverage budget. Keep generation and file
ownership explicit. A repeated request cannot justify a hidden warmup,
a private execution path or unbounded retention.

These are hypotheses. Preserve the separate 489-workflow result,
both engine cohorts, the 26 scale probes,
ORC and direct Vortex separately. The historical workload does not test
every new mechanism. Add matching focused correctness checks and record
the work removed on the target query. Preserve losses independently.
Require answers and resource evidence before speed comparisons. Keep
CSV, TSV, Avro and rival execution paused. This is local prioritization
evidence, with CG-5 and CG-6 still governing competitive claims.

## Reproduction

From the repository root, the portable analysis needs only Python 3.13
and the checked-in evidence. It cannot start a benchmark.

```sh
dir=docs/benchmarks/parquet-arrow-2026-12-21/scale-review
python3.13 -IB "$dir/explain.py"
python3.13 -IB "$dir/explain.py" --study borrowed-text-predicate
python3.13 -IB "$dir/isolation.py"
python3.13 -IB "$dir/exposure.py"
```

With the original local comparison directory in `comparison`, the
pinned PyArrow environment in `python`, a local temporary folder in
`tmp`, and the locked Parquet dependency and its directory in
`parquet_rlib` and `deps`, the following also check the full input
bytes, pages and selected raw counters. The Rust page helper is only
for the hash-checked fixture.

```sh
rustc --edition 2024 -L dependency="$deps" --extern parquet="$parquet_rlib" \
  "$dir/pages.rs" -o "$tmp/inspect-pages"
"$python" -IB "$dir/inspect_files.py" "$comparison" "$tmp/inspect-pages" \
  "$dir/../baseline.json" | diff -u "$dir/inputs.json" -
python3.13 -IB "$dir/counters.py" "$comparison" | diff -u "$dir/counters.json" -
```

[The isolation driver](isolate.py) is the exact study script. It requires
a clean `919cb5e28` source checkout and the recorded wheel, environment
and original local comparison tree. The source differs from the measured
`415d1893b` only in documentation. The script was run from outside that
checkout with isolated Python, in `prepare` and then `run` mode with the
comparison and an empty local output path. Its [portable record](isolation.json)
includes hashes for each pair and both ordered answers. The portable check
does not reopen local execution logs or prove the pilot repeatable. Any new
execution requires its own authorization.
