# Use an earlier positive match to bound a grouped build

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers matched. Total engine time fell on
each input. The 111 Parquet workflows improved by 150.654 ms.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 8.271468 | 8.118421 | 8.664197 | 8.513543 |
| Direct Vortex | 13.561015 | 13.466065 | 14.065086 | 13.970644 |
| ORC | 12.625089 | 12.466012 | 13.006414 | 12.847610 |
| Arrow IPC | 7.732308 | 7.581794 | 8.111852 | 7.956907 |

Revision `179a231b1dbb917656a8077948e46a1d8af77cb4` compared with
[shared join components](../shared-join-components/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [join planner](../../../../shardloom-vortex/src/local_primitive_relational_group_domain.rs)
resolves the grouping key and its source once before scheduling
a positive inner or semi join. A sealed key domain can reject whole
groups before an independent grouped build uses a second equality.
It cannot remove one contribution to a group while keeping the others.
The input still evaluates its predicates. Held decimal fields keep
their full validation, and the later left join still supplies unmatched
rows and preserves duplicates.

| Q20 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 219.402 | 229.762 | 227.826 | 198.475 |
| Trial | 80.462 | 100.771 | 95.173 | 62.837 |

On an independent dataset the release build's input reports
showed 6,451 total build keys instead of 447,545 on every input.
Delivered scan row counts stayed the same. During development a
counter build on Parquet and direct Vortex showed that 7,761 of
739,124 rows after the date filter contributed to 4,681 groups.
The same input previously produced 445,775 groups. These counters
are absent from the release build.

Checks include signed keys, outer misses, duplicate dimensions and
groups split across batches, all-null measures, aliases, empty and
negative domains, incorrect key origins, invalid held decimal values
and released reservations. The release build passed 80 independent
answers across the four inputs.
