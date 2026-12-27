# Complete ordered groups without rebuilding their state

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `d43991c58`.** All 444 answers passed. The 111 Parquet workflows
took 6.337345 s, down 14.631 ms from `00fb14a19`.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.953511 | 5.934364 | 6.351976 | 6.337345 |
| Direct Vortex | 10.775948 | 10.754395 | 11.287025 | 11.268816 |
| ORC | 8.794061 | 8.781159 | 9.176292 | 9.165191 |
| Arrow IPC | 5.728272 | 5.685635 | 6.115436 | 6.071190 |

Revision `d43991c58cae4ae324140eb4752f8d7258803ee0` compared with
[shared recording workers](../shared-recording-workers/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

When exact group states prove a common direction, only their boundary
keys can match. A group can extend across entire workers. Keep the
earliest owner, combine the overlaps in order and let workers evaluate
the first local filter over the final groups. A late reversal leaves
each partial intact for the ordinary group table. Tests cover descending
keys, whole ranges of one key, nulls, decimal overflow, cancellation,
bounded delivery and merge order.

| Q18 | Prior engine, ms | Engine, ms | Prior native peak, MiB | Native peak, MiB |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 146.393 | 143.606 | 441.03 | 359.92 |
| Direct Vortex | 246.862 | 238.813 | 280.90 | 198.93 |
| ORC | 217.980 | 213.480 | 416.56 | 333.43 |
| Arrow IPC | 128.526 | 122.291 | 407.84 | 327.52 |

Peaks measure native reservations. The [separate worker study](../worker-scaling-completion/README.md)
verified 1,332 answers. Across all inputs CPU use fell from 83.5% to
83.4% at four and from 66.5% to 64.3% on automatic. These observations
do not establish a scaling improvement.
