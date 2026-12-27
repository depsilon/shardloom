# Build integer join positions on admitted workers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `51b3e53cb`.** All 444 answers passed. The Parquet workflow
fell by 82.053 ms. All four inputs improved on this pass.
The [CPU check](../worker-scaling-positions/README.md) measures the
same build separately.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 6.361249 | 6.282434 | 6.763222 | 6.681169 |
| Direct Vortex | 11.298203 | 10.911303 | 11.811567 | 11.423284 |
| ORC | 9.289753 | 9.227372 | 9.671513 | 9.608829 |
| Arrow IPC | 5.971542 | 5.855394 | 6.360772 | 6.237433 |

Revision `51b3e53cb0de8caa6e671fc15b206f51badb27a3` compared with
[shared prefilled ranges](../shared-prefilled-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

When an eligible integer build loses key order, each worker can index
its original row positions. Workers use bounded counters and a stable
scatter over the retained native keys. The coordinator appends these
lists in source order. A compact key directory serves both probe
filtering and exact match lookup. Payloads stay in their original
batches. A denied memory grant, incomplete proof or excessive span
keeps the original records for one exact index build.

The [worker test](../../../../shardloom-vortex/src/local_primitive_relational_join_build_range_tests.rs)
isolates the build with a small probe. The unordered build now avoids
a caller-side hash rebuild across all four join kinds. The
[position tests](../../../../shardloom-vortex/src/local_primitives/native_relational_join_positions_tests.rs)
cover both signed extremes, duplicate keys across batches, unique keys
with gaps, NULLs, pressure, failure before publication and cancellation.
Unordered positions never claim physically ordered ranges.

| Engine time, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q03 before | 174.574 | 184.932 | 196.537 | 143.181 |
| Q03 after | 116.730 | 135.384 | 140.513 | 88.246 |
| Q18 before | 147.093 | 389.505 | 222.276 | 127.263 |
| Q18 after | 146.817 | 247.032 | 220.585 | 125.011 |

All 21 independent controls per input passed. The Q03 control needed
no separate Bloom filter on any input. The direct Vortex Q18 control
also eliminated its 262,144-byte Bloom allocation. These counters
measure optional filter storage only. Row positions and key directories
still occupy charged memory.
