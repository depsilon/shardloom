# Reuse known entry numbers while building joins

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** The complete Parquet workflow fell by 78.487 ms
against exact decimal blocks. All 444 answers verified. This is a
modest overall change. Direct Vortex rose by 89.266 engine ms.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 9.862277 | 9.794705 | 10.262310 | 10.183822 |
| Direct Vortex | 17.925641 | 18.014907 | 18.441542 | 18.521090 |
| ORC | 14.139872 | 13.960012 | 14.521008 | 14.337496 |
| Arrow IPC | 9.252788 | 9.199015 | 9.645154 | 9.572083 |

Revision `ea653067b95fb5e64abd812a42f0ce5f46482663` compared with
[decimal block totals](../decimal-block-totals/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A compact disordered input page can admit a temporary, memory-accounted
table in the existing index. Only a published exact key can supply an
entry number. A miss, outlier or incompatible owner still uses exact
lookup. The ordinary duplicate list, each key's extrema and the original
encounter order remain authoritative. The table is released before the
join allocates its sealed controls.

The [shuffled fixture](../../../../shardloom-vortex/src/local_primitives/native_relational_join_build_slots_tests.rs)
reduced index lookups from 16,320 to 2,048 for 2,048 distinct non-null
keys. All six join kinds preserved the exact reference pairs. Independent
controls checked 12 requests per input, including Q13 and Q22. The scored Parquet engine observations for Q13 were 363.20 and
368.44 ms. Q22 went from 334.21 to 329.91 ms. These two requests together
were slightly slower. The overall gain cannot be attributed to reduced
lookup count alone.

The [ranked gaps](timings.md#where-to-investigate-first) still put
selective joins and repeated inputs first. On the separate input Q18
continues to request the same two columns from 4,881,060 line items twice.
Provider segment reuse and a single execution of the selected columns are
different measurements.
