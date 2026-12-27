# Share the unfinished part of bounded reductions

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `fbe4a4eb6` for the CPU work by maintainer direction.**
All 444 answers passed. The 111 Parquet workflows took 6.389868 s, up
31.311 ms from `b058fb84d`. The timing decision remains drop. All four
inputs were slower on this pass.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.957628 | 5.984129 | 6.358557 | 6.389868 |
| Direct Vortex | 10.743395 | 10.997240 | 11.255905 | 11.514175 |
| ORC | 8.746039 | 8.936523 | 9.133481 | 9.318745 |
| Arrow IPC | 5.733978 | 5.837249 | 6.120092 | 6.225823 |

Revision `fbe4a4eb6c90b96470c3bf68d15ecaeed7d32b4e` compared with
[shared conditional ranges](../shared-conditional-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [worker trace](../worker-stage-study/README.md) showed that
an early finisher could leave the lane idle until the slowest range
completed. Each admitted lane now starts with a share of the first
round. On completion it can claim independent units from the remainder.
PulseWeave caps the active and retained state. The Capillary unit size
limits how finely the source may split. No extra worker is created.

The change covers fixed exact summaries, integer membership and
bounded rankings. Keep one owner for first recordings, paired reads
and yielding stages. Merge completed slots in source order and drain
the pool on cancellation. The indexed IPC fixture produced five
partials on two workers with the same answer and bytes read.

The [CPU study](../worker-scaling-claims/README.md) shows the largest
utilization change on IPC. Across all inputs, automatic rose from 66.3%
to 67.7%. Both the blocking cost and extra CPU work remain open.
