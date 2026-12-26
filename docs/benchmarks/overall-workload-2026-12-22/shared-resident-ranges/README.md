# Share completed replay batches with range workers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers matched. The 111 Parquet workflows
improved by 46.885 ms. The engine totals for direct Vortex and ORC rose by
79.074 and 16.281 ms in this single pass.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 7.939361 | 7.897156 | 8.337198 | 8.290313 |
| Direct Vortex | 13.488378 | 13.567452 | 13.995864 | 14.076166 |
| ORC | 12.276722 | 12.293003 | 12.669040 | 12.680052 |
| Arrow IPC | 7.465346 | 7.379726 | 7.846805 | 7.760261 |

Revision `e010f65c95ab2cf9f09ef7234dff07160eb14e57` compared with
[materialized source ownership](../materialized-source-ownership/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The existing [scan and operator workers](../../../../shardloom-vortex/src/local_primitive_relational_scan_parallel.rs)
may borrow the completed, memory-resident replay directory. Each consumer
applies its own filters and projections. Live, spilled, incomplete,
one-batch and low-headroom sources keep their existing owner.

| Q18 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 214.813 | 436.832 | 290.449 | 199.595 |
| Trial | 163.091 | 445.455 | 256.927 | 143.096 |

The independent Q18 control reused 4,881,060 rows without copying buffers.
Four partials emitted 1,220,003 groups and merged them to 1,220,000.
Q21 increased operator workers from one to four on Parquet, ORC and IPC.
The measured Parquet Q21 engine time fell from 176.557 to 171.630 ms.
The worker count alone gives no assurance of sustained use. Direct Vortex
owns its original ranges. Tests cover opposite filters, reduced grants,
warm reads, cancellation and release. Each input passed 20 independent
answer checks.
