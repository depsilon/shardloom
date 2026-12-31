# Reuse complete matches across sealed join stages

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[All paired changes and positive gaps](comparison.md) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain.** All 444 answers matched. The 111 Parquet workflows saved
34.540 ms. Across the four inputs the engine saved 178.276 ms.
Both grouped star joins improved on every input, accounting for
139.726 ms of the combined engine difference.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.082498 | 4.053979 | 4.485699 | 4.451159 |
| Direct Vortex | 6.992678 | 6.891611 | 7.511340 | 7.411299 |
| ORC | 5.553704 | 5.528202 | 5.943718 | 5.913700 |
| Arrow IPC | 3.564545 | 3.541357 | 3.957521 | 3.929952 |

Revision `5d5d861478cbfc4595a4681b7406f5466e82fc3e` compared with
[Branch domains before joins](../shared-branch-join-domains/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A repeated inner join can take its lookup key from an earlier
dimension. After enough visits to cover that dimension, one worker
tries to resolve every row against the next sealed index. A complete
map stores one physical position per row under a memory grant.
Each later match checks the key owner and the parent positions.
Different rows can lead to the same position.

A missing key, NULL, duplicate target, extra condition or insufficient
credit keeps the ordinary probe. Workers can keep probing during
construction. Only a complete map can be shared. Original validation,
grouping, arithmetic and encounter order still apply to each match.

- In the native control a four-row map served more than three quarters
  of the matches. A miss or NULL in an unreferenced row still prevented
  publication. Other controls checked duplicate matches, a gap in
  physical positions, outer joins, late errors, cancellation and credit
  return. The focused suite passed 154 tests.
- Under 64 MiB, both builds matched all 192 independent answers and
  agreed on matches, validated cells and aggregate rows. The cases
  varied ordering, skew, key coverage and fanout on four inputs at
  one and four workers. Peak native reservations were 9,764,153 bytes
  on both builds.
- All 47 validation stages passed, including workspace checks,
  1,965 native tests with six ignored, 66 runtime tests, 50 public
  tests across five interfaces and 25 more surface checks. Worker
  measurements stayed paused.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Two grouped star joins | 8 | 771.557 | 631.831 |
| Chained date and decimal grouping | 4 | 448.385 | 440.874 |
| Additional grouped join chains | 16 | 1,901.067 | 1,889.465 |
| Date range after row comparisons | 4 | 421.789 | 423.223 |
| Two fanout joins | 8 | 502.081 | 500.388 |
| Other grouped dimension joins | 8 | 399.648 | 411.253 |
| Mixed range and membership joins | 4 | 446.195 | 445.198 |
| Other multi-input reductions | 32 | 3,576.114 | 3,552.694 |
| Paired text alternatives | 4 | 366.118 | 363.893 |
| Other grouped join chains | 12 | 1,534.949 | 1,525.572 |
| Wide integer Top-K | 12 | 924.483 | 928.825 |
| Joins | 96 | 4,295.717 | 4,152.080 |
| TPC-H | 88 | 7,624.380 | 7,589.158 |
| Grouping | 100 | 3,592.905 | 3,590.052 |
| Top-K | 36 | 2,000.765 | 2,003.595 |
| Lookups | 36 | 1,098.144 | 1,086.569 |
| Wide scans | 16 | 429.433 | 444.388 |
| Filters | 40 | 636.756 | 635.813 |
| Distinct | 20 | 245.790 | 246.633 |
| Sets | 8 | 186.920 | 183.887 |
| Windows | 4 | 82.614 | 82.975 |
| All queries | 444 | 20,193.425 | 20,015.149 |

Subsets overlap. Grouped star joins saved 36.841 ms on Parquet,
20.085 ms on direct Vortex, 45.509 ms on ORC and 37.291 ms on
Arrow IPC. Wide scans rose by 14.955 ms across the four inputs.
They do not use this join map. A single pass does not establish
repeatability or explain every movement.
