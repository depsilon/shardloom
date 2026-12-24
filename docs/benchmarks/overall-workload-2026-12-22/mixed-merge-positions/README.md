# Reuse exact mixed group positions across workers

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `39f3398c7`.** Parquet SQL through Arrow fell by 108.927 ms
(0.81%) against the [integer ordering build](../integer-ordering/README.md).
The 111 calls including setup fell from 13.694800 to 13.585175 s.
The 109 common Parquet workflows fell from 12.843109 to 12.728898 s.
All four inputs improved on complete workflows and engine totals.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 13.122144 | 13.009787 | 13.520782 | 13.411855 |
| Direct Vortex | 19.751790 | 19.507577 | 20.258369 | 20.016892 |
| ORC | 17.097497 | 16.962165 | 17.476326 | 17.343103 |
| Arrow IPC | 11.972645 | 11.763382 | 12.349765 | 12.142650 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Shared grouping

Each worker records first-seen ordinals in its own exact dictionary and
integer directory. When integer coordinates and bound fields agree, the
merge looks up each label by its full bytes once. It carries known group
ordinals into the existing ordered state updates and distinct unions.
Missing pairs still probe the complete index with the worker's retained
hash. Different integer ranges, sparse coverage or insufficient credit
leave the ordinary merge in charge.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| TEXT_INT | 546.261 → 396.539 | 811.063 → 652.118 | 797.223 → 653.478 | 646.707 → 468.275 |
| GROUPING | 1282.711 → 1136.796 | 2110.075 → 1915.817 | 1764.746 → 1625.093 | 1299.003 → 1117.958 |

The four mixed cases are part of the 25 grouping calls. All four Parquet
cases improved individually, including the constrained grant. TPC-H SQL
through Arrow rose from 8.036110 to 8.091198 s on Parquet. Q07 and Q02
rose by 37.695 and 33.752 ms. A single pass cannot assign every change
to the merge.

## Checks

Three overlapping workers delivered the same ordered counts as a
separate reference. Each incoming worker supplied 1,285 groups. Five
positions needed retained hashes, including a label outside the first
directory. Binary and UTF-8 labels, both key orders, reversed domains,
duplicate and empty labels, null codes, null numbers, shifted bounds
and tight memory also passed. All credits were released.

The build passed 170 focused native tests, 49 installed wheel tests,
55 harness tests, 3,438 workspace tests and four input preflights.
Formatting and Clippy passed. CSV, TSV and Avro are on hold.
The case clocks, timing tables and build identities replayed byte for byte.
