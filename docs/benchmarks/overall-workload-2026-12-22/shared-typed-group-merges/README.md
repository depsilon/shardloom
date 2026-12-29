# Reuse exact integer group positions and merge typed partials in place

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `3ead171b9`.** All 444 answers passed. The 111 Parquet
workflows took 40.963 ms longer. Across four inputs the increase was
141.312 ms. Keep the completed totals build as the reference.
The [TPC-H work list](tpch.md) uses that retained build.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.670771 | 4.703826 | 5.071260 | 5.112223 |
| Direct Vortex | 7.984159 | 8.006738 | 8.510164 | 8.538774 |
| ORC | 6.550408 | 6.597202 | 6.943394 | 6.998162 |
| Arrow IPC | 4.088726 | 4.095933 | 4.477233 | 4.494205 |

Revision `3ead171b9fb9adbe2bb2a270b4dc549ec1e62eee` compared with
[Completed totals](../shared-completed-total-ranking/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The trial mapped worker groups directly into occupied integer slots
for one or two keys, including partially overlapping ranges and NULLs.
It used the regular row set for missing positions. It combined typed
integer sums or averages and counts in the destination pages. An
overflow had to leave every count for that row untouched so that the
ordinary state merge could resume at that row.

The targeted tests cover missing keys, shifted directories, NULLs,
overflow after earlier successful updates and admission under pressure.
The separate public control used 250,237 rows on each input at one
and four workers. All 32 answers matched. They included 9,856 scalar
groups, 11,142 nullable pairs, 42 ranked sums after skipping 117 rows
and 144 distinct-count groups.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Ranked account totals | 4 | 165.774 | 143.329 |
| Single and paired group keys | 32 | 840.653 | 853.399 |
| Grouped joins | 8 | 1,468.628 | 1,474.097 |
| Mixed grouping | 16 | 1,028.358 | 1,034.012 |
| All grouped reports | 100 | 3,577.662 | 3,620.855 |
| All distinct reports | 20 | 243.993 | 247.465 |
| All joins | 96 | 4,937.670 | 4,989.261 |

Subsets overlap. Ranked accounts improved by 22.445 ms, but single
and paired keys together cost 12.746 ms more. No worker study ran for
this rejected change. Future work should test whether an earlier join
can preserve the key identity and avoid building partial keys in the
first place.
