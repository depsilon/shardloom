# Fit shared workers to the live memory budget

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `093491703`.** All 444 answers passed. The 111 Parquet workflows
took 6.322227 s, down 15.118 ms from `d43991c58`.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.934364 | 5.924828 | 6.337345 | 6.322227 |
| Direct Vortex | 10.754395 | 10.712728 | 11.268816 | 11.221476 |
| ORC | 8.781159 | 8.771067 | 9.165191 | 9.155409 |
| Arrow IPC | 5.685635 | 5.737226 | 6.071190 | 6.124924 |

Revision `093491703161b50a66e18fe9e59577bb4afc1eaa` compared with
[shared ordered completion](../shared-ordered-completion/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [worker trace](../worker-stage-study/README.md) found a stage that
went from four readers to serial execution after a larger CPU request.
Use the original replay allowance and subtract the estimated retained
input once. PulseWeave limits concurrent readers using the remaining
bytes, available lanes and independent units. Repartition the entire
source after admission. Apply the same calculation to reusable batches,
ordered Vortex reads, window ordering and partition workers.

The constrained replay fixture held memory fixed and raised requested
workers from two to four to ten. It kept both the physical reduction and
its second use parallel, preserved the complete replay, and read each
row once. A separate native file supplied three usable splits for ten
requested workers. The tests also cover tight grants, an unreadable
tail, output order, cancellation, bounded frames and cleanup.

In the separate [CPU check](../worker-scaling-elastic/README.md) automatic
ORC request 105 fell from 237.5 to 77.4 ms of engine time. The 1,332
answers passed. Whole-workflow CPU use was 83.6% at four workers and
66.9% on automatic. The target remains open.
