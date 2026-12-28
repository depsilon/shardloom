# One worker budget for reads, queues and retained state

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `ed47fe375`.** Parquet took 6.169710780 s from SQL
through Arrow, down 14.444 ms over 111 calls. The sum across all
four inputs rose from 31.338719461 s to 31.470625988 s. This is
a memory accounting correction. The results do not show a broad
speedup.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.782118 | 5.772081 | 6.184155 | 6.169711 |
| Direct Vortex | 10.321911 | 10.393887 | 10.837783 | 10.907875 |
| ORC | 8.098450 | 8.194198 | 8.488477 | 8.578122 |
| Arrow IPC | 5.437043 | 5.429957 | 5.828305 | 5.814918 |

Revision `ed47fe37530dea1abf34a434381b13de141dd30e` compared with
[shared ordered publication](../shared-ordered-publication/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The shared scheduler charges the live operator state once, then
reserves space for the reader, pending tasks and each private state.
It limits readers separately from workers that can take over part
of a read. The same calculation applies when independent ranges,
a single cursor or previous batches feed the operator. An operator
may impose a smaller cap. The grant keeps the larger of the state
bounds when evidence overlaps.

The tests exercise exact limits, one byte below the limit, explicit
worker caps and pending ordered tasks. All 444 answers passed.
Vortex joins took 84.35 ms longer and ORC TPC-H took 104.52 ms
longer. The separate [CPU study](../worker-scaling-budget/README.md#cpu-use-by-family-and-input)
verified all 1,332 answers. Average CPU use was 84.7% with four
workers and 67.9% on automatic. The 90% goal remains open.
