# Reject impossible join matches before writing row positions

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** Parquet SQL through Arrow fell by 76.922 ms.
All 444 answers verified. All four full workflows improved. The
[page compaction trial](../joined-key-selection/README.md) lost and
is not the parent. Both compared against the same retained build.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 9.158833 | 9.084995 | 9.552010 | 9.475088 |
| Direct Vortex | 16.115739 | 15.478041 | 16.625305 | 15.981073 |
| ORC | 13.447043 | 13.306340 | 13.830697 | 13.685696 |
| Arrow IPC | 8.608225 | 8.518761 | 8.984253 | 8.894631 |

Revision `bf06f05ac416d4ae092711ea97e2c0e95e505966` compared with
[shared text alternatives](../shared-text-alternatives/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [shared join](../../../../shardloom-vortex/src/local_primitives/native_relational_join_paired.rs)
prepares the extra probe key once per input batch. The ordinary match
loop tests the two keys in the downstream consumer's order. When the
probe key leads, duplicate matches share its hash state. A miss writes
neither row position. The build owns the extra key columns only if
memory permits. A hit still requires ordinary exact equality.

The [tests](../../../../shardloom-vortex/src/local_primitives/native_relational_join_output_tests.rs)
compare both key orders with membership on materialized pairs. They
count position writes across duplicate runs, different page sizes and
a shared build. They also cover invalid hidden decimals, null keys,
unavailable grants and preserving joins. Early rejection requires the
same validation obligations as the original gather.

| Q05 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 328.015 | 1,027.056 | 414.584 | 271.550 |
| Trial | 220.372 | 384.875 | 299.358 | 161.552 |

On independent input the later filter received 7,801 probes on Parquet,
ORC and IPC, and 29,836 on direct Vortex. The earlier implementation
delivered 740,515. The distinct build counts did not change. The skewed
five-way fanout control took 150.087 ms on Parquet compared with
150.746 ms on the retained parent. This does not explain why that control
took longer during the discarded page compaction trial.
