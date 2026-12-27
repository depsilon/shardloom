# Share one reader across reduction workers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `69bd00e99`.** All 444 answers passed. Parquet saved
52.571 ms across 111 SQL-to-Arrow calls. ORC saved 61.333 ms.
Direct Vortex took 76.733 ms longer and IPC took 31.360 ms longer.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 6.089032 | 6.024786 | 6.481920 | 6.429349 |
| Direct Vortex | 10.774523 | 10.842328 | 11.278058 | 11.354791 |
| ORC | 8.974548 | 8.906733 | 9.354011 | 9.292678 |
| Arrow IPC | 5.779059 | 5.804654 | 6.157967 | 6.189327 |

Revision `69bd00e99bf48d3a841d4c521e43c01a12315e15` compared with
[shared set membership](../shared-set-membership/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A large row group or stripe can yield multiple owned batches. The
shared [range controller](../../../../shardloom-vortex/src/local_primitive_relational_ranges.rs)
can assign each batch to an independent reduction without opening the
same cursor twice. The caller also works on batches. It accepts
summaries in input order and refunds task credits through the same
completion queue. A consumer failure cancels outstanding work.

Only an exact reduction over a single independently readable region
can use this grant. A floating sum keeps the original update order.
Completed replay, recorded replay, source prefixes, spill and borrowed
batches retain their existing owners. The reader still reports its own
I/O. The number of partial states counts actual summaries, since a
pushed predicate can leave fewer batches than available workers.

| Query | Parquet before, ms | Parquet after, ms | ORC before, ms | ORC after, ms |
| --- | ---: | ---: | ---: | ---: |
| Q03 | 120.358 | 108.899 | 140.893 | 129.192 |
| Q05 | 159.552 | 116.933 | 190.856 | 134.490 |
| Q10 | 187.825 | 129.836 | 222.341 | 160.117 |
| Q13 | 64.775 | 63.629 | 44.467 | 44.792 |

These are engine times. On separate Parquet fixtures, Q03, Q05,
Q10 and Q13 produced 16, 9, 16 and 16 partial states respectively,
up from zero. The physical range task counts stayed at 8, 8, 8
and 4. These counts cover the whole statement, including other
sources. The [ORC control](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_orc_range_tests.rs)
verified identical read requests and bytes on a single stripe.
The [join checks](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_build_range_tests.rs)
exercise nulls, duplicates, unmatched rows, and a short final page.
The [scheduler tests](../../../../shardloom-vortex/src/local_primitive_relational_ranges_tests.rs)
check earlier worker errors against a later reader failure, cancellation,
throttling and memory refunds.

The [CPU measurement](../worker-scaling-batches/README.md) is separate
from the decision above. The native source includes the post-preparation
spill correction from `75faf297b`, which does not affect these non-spill
executions.
