# Keep shared reductions active through membership checks

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `edefa0eaf`.** All 444 answers passed. Parquet saved
39.088 ms across 111 SQL-to-Arrow calls. Direct Vortex saved
152.798 ms. ORC took 7.123 ms longer and IPC took 25.755 ms longer.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.991949 | 5.953661 | 6.390502 | 6.351414 |
| Direct Vortex | 10.847347 | 10.694098 | 11.358993 | 11.206195 |
| ORC | 8.870127 | 8.882573 | 9.255703 | 9.262826 |
| Arrow IPC | 5.740369 | 5.770875 | 6.127430 | 6.153185 |

Revision `edefa0eafb65c0d9450655f0b99a338fb56a6410` compared with
[shared window ranges](../shared-window-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A scan or a joined input can now keep its parallel reduction when it
checks an eager, resident `IN` or `NOT IN` set. Workers share the same
lookup. Filters and projections keep their original order. A guarded,
deferred or correlated subquery stays with its original owner. The
[tests](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_membership_range_tests.rs)
cover duplicate keys, nulls, empty sets, release and cancellation.

On the separate Parquet Q16 control, the same three operator workers
now produced three partial states. They merged 21,211 partial groups
into 16,400 final groups. Both builds recorded three lookup rows and
24,596 detached join rows. On the frozen requests, Q16 engine time
fell from 81.823 to 75.010 ms on Parquet and from 81.789 to 76.178 ms
on ORC. Direct Vortex took 0.103 ms longer and IPC saved 6.326 ms.
These observations do not attribute the changes on the other calls
to this operator.

The [CPU study](../worker-scaling-probes/README.md) verifies all 1,332
worker settings and inputs separately from this workflow decision.
