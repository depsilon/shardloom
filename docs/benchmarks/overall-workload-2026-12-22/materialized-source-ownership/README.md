# Count completed materializations once across aliases

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers matched. The 111 Parquet workflows
improved by 176.345 ms. Engine time fell on Parquet, ORC and IPC.
The direct Vortex engine total rose by 22.313 ms in this one pass.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 8.118421 | 7.939361 | 8.513543 | 8.337198 |
| Direct Vortex | 13.466065 | 13.488378 | 13.970644 | 13.995864 |
| ORC | 12.466012 | 12.276722 | 12.847610 | 12.669040 |
| Arrow IPC | 7.581794 | 7.465346 | 7.956907 | 7.846805 |

Revision `4c09487257e45ac1770d578f832b675751ee8666` compared with
[shared filtered groups](../shared-filtered-groups/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [source planner](../../../../shardloom-vortex/src/local_primitive_relational_batch_input.rs)
counts repeated references to one immutable materialized plan as one
producer. The completed result still serves every consumer. Distinct
plans, ordinary repeated reads, dynamic bindings and recursive steps
keep their own completion and replay requirements. The proof uses plan
identity, never a matching URI, schema or SQL text.

| Q15 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 225.175 | 68.859 | 308.812 | 188.355 |
| Trial | 61.578 | 70.140 | 82.749 | 48.203 |

On the independent Parquet, ORC and IPC checks this removed 4,881,060
rows and 214,766,640 copied bytes from replay per input. Each used four
source and operator workers instead of one. Direct Vortex already used
four. All four inputs kept exactly one materialization, 8,300 completed
rows and one reuse. The independent checks verified 20 answers per input.

Tests cover shared and distinct plan identities, additional raw reads,
a late failure before result publication, cancellation, replay and spill
cleanup. The measured trials contain no added timers.
