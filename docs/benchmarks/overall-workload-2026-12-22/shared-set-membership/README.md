# Combine filtered set membership across workers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `84a8eecb1`.** All 444 answers passed. The 111 Parquet
requests saved 55.053 ms from SQL through Arrow. Arrow IPC and ORC
also improved. Direct Vortex took 65.461 ms longer overall.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 6.148731 | 6.089032 | 6.536973 | 6.481920 |
| Direct Vortex | 10.707772 | 10.774523 | 11.212597 | 11.278058 |
| ORC | 9.051074 | 8.974548 | 9.430787 | 9.354011 |
| Arrow IPC | 5.805862 | 5.779059 | 6.186842 | 6.157967 |

Revision `84a8eecb1e09ae7b0e733e60b835e115747702f8` compared with
[shared range balance](../shared-range-balance/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The range workers share a key space for two filtered branches of the
same held integer source. One word of bits per side records which
values appeared. A key can occur on both sides even when no row passes
both filters. A late right match can remove a key from EXCEPT.
UNION ALL adds the two masked row counts directly. COUNT(*) includes
one null class for each distinct set. COUNT(key) excludes it.

| Input | UNION before, ms | UNION after, ms | INTERSECT before, ms | INTERSECT after, ms |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 101.140 | 28.659 | 44.730 | 20.071 |
| Direct Vortex | 89.820 | 40.262 | 65.910 | 34.919 |
| ORC | 93.762 | 31.683 | 44.708 | 23.100 |
| Arrow IPC | 55.906 | 15.953 | 35.720 | 13.530 |

These are individual engine clocks. The [earlier trial](../shared-set-counts/README.md)
built separate distinct tables and slowed INTERSECT. Here both calls
improved on every input. The other 109 direct Vortex calls together
took about 147 ms more inside the engine. Those calls do not use the
new rule. A single pass cannot establish the cause.

The [binding](../../../../shardloom-vortex/src/local_primitive_relational_filtered_set_count.rs)
requires the same typed source and a complete extent. It declines if
it cannot fund the state. The provider cannot replace membership with
a file row count. A regression test checks a ten-row file with only
two common keys. The [merge controls](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_set_membership_tests.rs)
cover sliced masks, exact unsigned endpoints, duplicate keys, late
removal and memory refusal. All 48 independent set controls passed.
The 16 four-worker controls used four source and four operator
workers. None of the decoder inputs required replay. The
[public tests](../../../../python/tests/native_set_count_cases.py)
checked all five access points on every input.

The timed build did not request spill. Review subsequently found that
granting spill after binding could discard both predicates. A ten-row
fixture then returned 10 instead of 2. Revision `75faf297b` restores
the bound set input and its replay requirements before spill compilation.
The [regression test](../../../../shardloom-vortex/src/local_primitive_relational_filtered_set_spill_tests.rs)
verifies both input providers and all four operations after repeated
grants. The figures above remain attached to the original non-spill run.

The [CPU measurement](../worker-scaling-sets/README.md) is separate
from this decision.
