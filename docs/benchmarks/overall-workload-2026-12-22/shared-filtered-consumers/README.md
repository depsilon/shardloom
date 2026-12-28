# Share worker admission across filtered totals and ordered scans

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `ce40dcad6` under the Parquet decision rule.** All 444 answers
passed. The 111 Parquet workflows took 20.551 ms less. Across all four
inputs the total rose by 141.088 ms. The changed grants on direct Vortex
require investigation before delivery.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.433498 | 5.412360 | 5.838526 | 5.817975 |
| Direct Vortex | 9.393026 | 9.670848 | 9.910953 | 10.196456 |
| ORC | 7.695258 | 7.629563 | 8.088700 | 8.020111 |
| Arrow IPC | 5.033058 | 4.979348 | 5.433478 | 5.378203 |

Revision `ce40dcad6853561b4a0d9e11e5c9afbeb042a6d4` compared with
[flat provider intake](../flat-provider-intake/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The shared Rust planner admits filtered, exact scalar totals to the
same worker pool as grouped reductions. A filtered blocking sort can
receive input from ordered readers and keep one owner for sorting.
Unfiltered metadata counts still require no payload read. Small grants,
partitions, spill, parameters and order-sensitive measures keep their
original restrictions.

A 65,537-row fixture checked nullable counts, integer sums, aliases, a
partial last page and compact pipelines. A separate ordered fixture
checked ties, one binding, cancellation, a constrained grant and release.
The [CPU study](../worker-scaling-filtered-consumers/README.md) used
one, four and automatic workers. Only direct Vortex changed reported
worker counts. Its filters took 110.79 ms longer in the scored workflows.
The measured Parquet difference cannot be attributed to a changed grant.
