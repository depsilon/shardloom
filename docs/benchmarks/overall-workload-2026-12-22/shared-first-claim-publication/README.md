# Publish the first reduction before the caller claims more work

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop this trial.** All 444 answers matched. Engine time rose
on all four inputs. The 111 Parquet workflows took 34.481 ms longer.
Keep the [short-page build](../shared-short-page-cutoffs/README.md).

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.507986 | 4.537010 | 4.902397 | 4.936879 |
| Direct Vortex | 7.838324 | 7.876612 | 8.358767 | 8.400804 |
| ORC | 6.394191 | 6.452744 | 6.784705 | 6.839018 |
| Arrow IPC | 3.952632 | 3.962718 | 4.347306 | 4.353543 |

Revision `70a355bb037cbdaa6bbee88ee3642fce0990c6fd` compared with
[Short page cutoffs](../shared-short-page-cutoffs/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

An exact reduction with unassigned work gave the earliest
range to the caller. The caller published its own summary before
claiming any further work. Other workers could keep claiming
unstarted ranges, including while the caller was blocked. The
same worker grant covered all merges through the final summary.
The trial used the original boundaries and retained no change
from the [balance trial](../shared-balanced-claims/README.md).

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Wide scans | 16 | 881.621 | 895.566 |
| Filters | 40 | 636.318 | 638.299 |
| Grouping | 100 | 3,548.391 | 3,571.499 |
| Joins | 96 | 4,950.126 | 4,979.151 |
| Top-K | 36 | 2,012.099 | 2,011.450 |
| TPC-H | 88 | 9,052.932 | 9,126.461 |
| All queries | 444 | 22,693.133 | 22,829.084 |

Two native tests forced opposite stalls. When the first range
blocked, another lane took the last unit. When the second range
blocked, the caller merged the first result and took the next
unassigned range before releasing the second worker. Both tests
checked ordered delivery and the return of worker and memory
credits. Failure cases covered first and later merge errors,
worker errors, panic and cancellation.

The two [uneven input controls](../shared-balanced-claims/README.md)
matched 200 results on this build. The larger Parquet reduction
read 11 groups once and produced six summaries with two workers
or nine with four. The stall tests establish the new order of
events. They do not measure time saved waiting for a worker.

A separate CLI correctness check overlapped the initial release
build. The guard stopped that build before packaging. The clean
isolated retry passed and its installed artifacts ran once per
statement. No query timing was repeated. Worker measurements
remain paused.
