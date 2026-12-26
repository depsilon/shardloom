# Share selective join evidence with a grouped build

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers matched. The complete Parquet
workflow improved by 164.421 ms. All four engine totals fell.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 8.783626 | 8.612176 | 9.172740 | 9.008318 |
| Direct Vortex | 14.615730 | 14.509971 | 15.118610 | 15.018376 |
| ORC | 12.979810 | 12.963737 | 13.360238 | 13.341637 |
| Arrow IPC | 8.256345 | 8.049915 | 8.634176 | 8.422512 |

Revision `c5458b59090ca3b56e94a6bd151cb8b594b0ea5e` compared with
[join domain propagation](../join-domain-propagation/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [join stages](../../../../shardloom-vortex/src/local_primitive_relational_join_stage.rs)
build a filtered dimension once, then lend its key membership to a grouped
build over the same detail source. The [lineage check](../../../../shardloom-vortex/src/local_primitive_relational_group_domain.rs)
requires equality on the same grouping key. The aggregate receives each
matching fact once. The ordinary join still produces all duplicate matches
in order. A held decimal column has to prove its full value domain before
membership can remove rows.

| Q17 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 292.388 | 428.343 | 284.142 | 258.952 |
| Trial | 121.492 | 290.762 | 207.010 | 80.650 |

On the independent Q17 fixture, 4,823 of 4,881,060 detail rows entered
the reduction. The grouped build held 167 keys, down from 166,000.
The decoder still read the original input. Separate tests cover NULLs,
duplicate matches, mismatched sources, prefixes, empty selections, invalid
hidden values, cancellation, retry and memory release. The scored build
excluded the diagnostic counters. One pass cannot isolate ordinary variation
on unrelated statements.
