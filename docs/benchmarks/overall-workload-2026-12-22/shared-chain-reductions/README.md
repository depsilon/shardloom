# Keep joined rows on the worker through the last reduction

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers matched. The complete Parquet
workflow improved by 320.636 ms. All four TPC-H engine totals improved.
The full Arrow IPC engine total rose by 42 ms.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 7.512482 | 7.189656 | 7.904900 | 7.584264 |
| Direct Vortex | 13.021574 | 12.171219 | 13.527382 | 12.678325 |
| ORC | 11.458734 | 11.404382 | 11.843339 | 11.814639 |
| Arrow IPC | 7.007699 | 7.049991 | 7.383069 | 7.456224 |

Revision `9b401c4b6279922f65662bc09f7e7527da58cc03` compared with
[shared ordered partials](../shared-ordered-partials/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [join scheduler](../../../../shardloom-vortex/src/local_primitive_relational_join_stage.rs)
applies the preceding filters before it seals each build. Workers can
then probe the chain, apply admitted row-local steps and reduce exact
partial groups. An eligible outer join emits its unmatched build rows
once, after all probes. The
[reducer](../../../../shardloom-vortex/src/local_primitive_relational_join_aggregate_probe.rs)
uses the same admission checks for match positions and joined columns.
Order-sensitive inputs still require one ordered consumer.

| Parquet engine, ms | Parent | Trial | Partial groups | Final groups |
| --- | ---: | ---: | ---: | ---: |
| Q07 | 141.855 | 79.287 | 16 | 4 |
| Q09 | 267.708 | 159.458 | 700 | 175 |
| Q21 | 126.527 | 92.010 | 1,265 | 346 |

All 20 independent controls per input passed. On those three Parquet
controls, four workers built partial states where the parent used one
consumer. Q21 still reused 4,881,060 resident rows without another
source read. Q03, Q05 and Q10 did not gain parallel groups in these
controls. Their larger build inputs warrant a separate investigation.

Fixtures covered repeated signed keys on both sides of a range
boundary, paired membership tests, decimal totals with duplicate
matches and a final outer tail. Another fixture pruned 32,768 rows to
4,096 while preserving all 8,192 matching pairs from a later join.
