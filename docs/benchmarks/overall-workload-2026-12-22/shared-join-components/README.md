# Use proven join keys to narrow a composite build

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers matched. The full Parquet workflow
improved by 23.156 ms. ORC took 55.294 ms more engine time across its
111 requests. Each difference is a single observation.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 8.292971 | 8.271468 | 8.687353 | 8.664197 |
| Direct Vortex | 13.615203 | 13.561015 | 14.120496 | 14.065086 |
| ORC | 12.569794 | 12.625089 | 12.949644 | 13.006414 |
| Arrow IPC | 7.752610 | 7.732308 | 8.130639 | 8.111852 |

Revision `5fa748a21ed5bc0fc5273f9b05d78566a64af02a` compared with
[conditional counted joins](../conditional-counted-joins/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [shared join planner](../../../../shardloom-vortex/src/local_primitive_relational_group_domain.rs)
checks the visible key's origin, independent source ownership and the
absence of an order or expression barrier. It can build a filtered
dimension first and use its completed key domain to remove impossible
rows from another index. The original probes still decide multiplicity
and order. The reader evaluates its own predicates and any required
text fields. Held decimal columns must pass validation before selection.

| Q09 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 324.212 | 391.563 | 415.888 | 254.987 |
| Trial | 265.567 | 350.294 | 380.246 | 196.649 |

On separate fixtures the composite build narrowed from 664,000 rows to
35,540 on both Parquet and direct Vortex. A counter build measured
819,744 index probes on Parquet, down from 1,448,204. The release build
omitted the counters and passed 20 independent answers on each input.
Negative controls cover aliases from a different key, shared input,
wrong join direction and hidden invalid coefficients. The tests also
check NULLs, duplicates, output order, cancellation and memory release.
