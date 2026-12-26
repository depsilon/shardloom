# Count matching rows without expanding every pair

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** The complete Parquet workflow improved by 214.358 ms
against the prior retained build. All 444 answers verified. The largest
change was Q13, whose Parquet engine time fell from 368.44 to 150.38 ms.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 9.794705 | 9.577241 | 10.183822 | 9.969464 |
| Direct Vortex | 18.014907 | 18.025062 | 18.521090 | 18.528943 |
| ORC | 13.960012 | 13.790360 | 14.337496 | 14.168055 |
| Arrow IPC | 9.199015 | 9.030191 | 9.572083 | 9.403778 |

Revision `743ab2b730990642c5dea5340cf754eef11e31c5` compared with
[shared range consumers](../shared-range-consumers/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A left equality join grouped only by its signed probe key can
answer a single COUNT from the build frequency for each key. The
[shared join](../../../../shardloom-vortex/src/local_primitives/native_relational_join_counts.rs)
owns the frequencies. The existing group state applies the checked weights.
Missing matches still create a group on a left join, and COUNT of a required
build column adds zero there. A residual condition, a nullable build measure
or a hidden value that needs validation keeps its original row positions.

The [small controls](../../../../shardloom-vortex/src/local_primitive_relational_join_count_tests.rs)
cover null keys, aliases, duplicates, empty tables, changed order, a hot key
with 2,049 matches and one or two lanes. On the independent Q13 input the
Parquet, ORC and IPC executions preserved 1,248,349 logical matches and
2,496,698 declared cell checks each. Detached rows fell from 1,206,846
to zero and match batches from 651 to 61. Direct Vortex still evaluated
the residual condition across 620 batches.

On the scored input Q13 also went from 356.49 to 142.53 ms in ORC and
312.39 to 142.64 ms in IPC. Direct Vortex went from 486.36 to 506.89 ms.
These observations do not establish a benefit for conditional joins.
