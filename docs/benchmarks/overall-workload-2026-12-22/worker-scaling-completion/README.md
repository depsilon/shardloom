# Worker use during ordered group completion

The [workflow trial](../shared-ordered-completion/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-recording/README.md), average CPU use
changed from 83.5% to **83.4%** at four workers and from
66.5% to **64.3%** on automatic. The 90% goal remains open.

[Requests](requests.csv) · [Session setup](sessions.csv) ·
[Families](families.csv) · [Input and binary records](identity.json) ·
[Reproduction](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/cpu/README.md)

## Average CPU use

Each input contributed 111 calls per setting. Divide total process CPU
time by total elapsed time from SQL declaration through Arrow return,
then by four requested or ten available cores. The last two columns
count calls at or above 90%. Single-worker results use average cores.

| Input | One, cores | Prior four | Four | Prior auto | Auto | ≥90% at four | ≥90% at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 0.999 | 84.5% | 84.7% | 70.1% | 66.8% | 61 | 8 |
| Direct Vortex | 1.049 | 88.5% | 87.9% | 71.8% | 69.4% | 68 | 3 |
| ORC | 0.998 | 76.5% | 76.6% | 55.5% | 54.6% | 10 | 0 |
| Arrow IPC | 0.997 | 83.7% | 83.6% | 69.7% | 67.1% | 61 | 1 |
| **All inputs** | 1.013 | 83.5% | 83.4% | 66.5% | 64.3% | 200 | 12 |

Including setup once per session gave 82.2% and 62.8%. During
`collect()` the figures were 85.8% and 67.3%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 22.127 CPU
seconds over 21.087 elapsed seconds.

## Cost and scaling

Automatic finished 407 of 444 calls sooner than four workers.
Elapsed time fell by 25.3% and process CPU rose by 44.1%. Of the 37 slower
calls, 37 also used more CPU and added 0.242 s. Of those 37, 29 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.964 | 6.266 | 4.810 | 21.228 | 32.118 | 2.55× | 3.32× | 13 |
| Direct Vortex | 21.087 | 11.748 | 8.552 | 41.315 | 59.365 | 1.79× | 2.47× | 9 |
| ORC | 22.091 | 9.326 | 6.977 | 28.573 | 38.069 | 2.37× | 3.17× | 8 |
| Arrow IPC | 14.613 | 6.246 | 4.743 | 20.897 | 31.806 | 2.34× | 3.08× | 7 |
| **All inputs** | 73.756 | 33.585 | 25.082 | 112.013 | 161.357 | 2.20× | 2.94× | 37 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 404 | 4.089 | 332 | 5.618 |
| Collection, intermediate count | 6 | 0.157 | 78 | 1.649 |
| Collection, one worker | 34 | 0.352 | 34 | 0.511 |
| Declaration and export | 444 | 0.984 | 444 | 1.168 |
| **Whole calls** | **444** | **5.582** | **444** | **8.946** |

Q18 collection on automatic fell from 117.1 to 113.8 ms on Parquet,
218.6 to 212.7 ms on direct Vortex, 198.6 to 197.0 ms on ORC and 104.1
to 99.2 ms on IPC. Those four calls still used only 2.2 to 3.6 cores
during collection. The decline in overall utilization at ten occurred
across other work. High operator counts can include short periods of
concurrency. This run has no measure of when a worker could take on
another range or why it stopped.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 90.3% | 75.3% | 7.748 | 7.953 | 5.062 | 5.142 |
| Top-K | 36 | 91.8% | 76.9% | 3.355 | 3.436 | 2.499 | 2.573 |
| Grouping | 100 | 87.2% | 71.6% | 5.293 | 5.439 | 3.914 | 3.988 |
| Wide scans | 16 | 87.9% | 73.9% | 2.032 | 2.049 | 1.283 | 1.327 |
| Filters | 40 | 89.7% | 59.9% | 0.685 | 0.694 | 0.546 | 0.546 |
| Distinct | 20 | 75.2% | 50.2% | 0.723 | 0.732 | 0.586 | 0.611 |
| Lookups | 36 | 50.2% | 30.9% | 1.687 | 1.737 | 1.478 | 1.547 |
| Sets | 8 | 88.5% | 72.9% | 0.220 | 0.221 | 0.151 | 0.153 |
| Windows | 4 | 31.4% | 14.9% | 0.112 | 0.114 | 0.113 | 0.112 |
| TPC-H | 88 | 79.0% | 57.4% | 10.976 | 11.210 | 8.731 | 9.082 |
| **Outside TPC-H** | 356 | 85.6% | 68.3% | 21.856 | 22.375 | 15.631 | 15.999 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.5% | 66.0% | 5.422 | 4.201 | 18.317 | 27.746 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`d43991c58cae4ae324140eb4752f8d7258803ee0`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-ordered-completion/timings.md)
uses its own isolated run.
