# CPU use during single-reader join builds

The [workflow trial](../shared-batch-builds/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-windows/README.md), average CPU use
changed from 82.9% to **83.2%** at four workers and from
65.8% to **66.1%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 83.7% | 84.2% | 69.0% | 69.7% | 61 | 9 |
| Direct Vortex | 1.056 | 88.3% | 88.4% | 72.1% | 71.5% | 69 | 10 |
| ORC | 0.999 | 75.6% | 76.2% | 54.4% | 55.5% | 12 | 4 |
| Arrow IPC | 0.999 | 83.2% | 83.5% | 68.4% | 68.5% | 61 | 9 |
| **All inputs** | 1.015 | 82.9% | 83.2% | 65.8% | 66.1% | 203 | 32 |

Including setup once per session gave 82.0% and 64.5%. During
`collect()` the figures were 85.6% and 69.2%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 20.985 CPU
seconds over 19.877 elapsed seconds.

## Cost and scaling

Automatic finished 392 of 444 calls sooner than four workers.
Elapsed time fell by 26.0% and process CPU rose by 46.8%. Of the 52 slower
calls, 52 also used more CPU and added 0.124 s. Of those 52, 37 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 16.071 | 6.384 | 4.690 | 21.495 | 32.669 | 2.52× | 3.43× | 11 |
| Direct Vortex | 19.877 | 11.240 | 8.246 | 39.733 | 58.945 | 1.77× | 2.41× | 13 |
| ORC | 21.532 | 9.244 | 6.840 | 28.174 | 37.967 | 2.33× | 3.15× | 16 |
| Arrow IPC | 14.196 | 6.161 | 4.655 | 20.582 | 31.882 | 2.30× | 3.05× | 12 |
| **All inputs** | 71.675 | 33.030 | 24.431 | 109.984 | 161.463 | 2.17× | 2.93× | 52 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 405 | 4.124 | 343 | 5.415 |
| Collection, intermediate count | 2 | 0.011 | 64 | 1.103 |
| Collection, one worker | 37 | 0.438 | 37 | 0.628 |
| Declaration and export | 444 | 0.960 | 444 | 1.139 |
| **Whole calls** | **444** | **5.534** | **444** | **8.285** |

On Q16 Parquet and ORC both went from three to ten reported
operator workers on automatic. Across four inputs, Q16 collection
used 2.41 cores, up from 1.74. It took 301.4 ms after 316.0 ms
and cost 726.4 ms of process CPU after 551.1 ms. At four workers
the same requests took 288.7 ms and cost 460.1 ms of process CPU.

The four-worker controls reached their limit during each build or
another stage of Q16. They still averaged 1.59 cores across the full
collection interval. The next investigation should follow batches
through the probe and grouping stages, where the peak worker count
does not describe how long the workers were active.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 90.8% | 77.9% | 7.775 | 7.728 | 5.073 | 4.985 |
| Top-K | 36 | 92.1% | 79.2% | 3.345 | 3.351 | 2.521 | 2.505 |
| Grouping | 100 | 88.0% | 72.7% | 5.296 | 5.255 | 3.930 | 3.927 |
| Wide scans | 16 | 87.8% | 77.3% | 2.027 | 2.040 | 1.293 | 1.277 |
| Filters | 40 | 90.1% | 60.2% | 0.680 | 0.681 | 0.539 | 0.546 |
| Distinct | 20 | 75.3% | 49.9% | 0.725 | 0.724 | 0.594 | 0.602 |
| Lookups | 36 | 50.6% | 31.9% | 1.684 | 1.686 | 1.486 | 1.486 |
| Sets | 8 | 87.2% | 73.5% | 0.218 | 0.218 | 0.148 | 0.150 |
| Windows | 4 | 31.3% | 14.7% | 0.111 | 0.111 | 0.112 | 0.112 |
| TPC-H | 88 | 77.8% | 58.9% | 11.247 | 11.234 | 8.820 | 8.841 |
| **Outside TPC-H** | 356 | 86.1% | 70.2% | 21.862 | 21.796 | 15.697 | 15.590 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 83.8% | 69.3% | 5.522 | 4.079 | 18.518 | 28.250 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`9b6171fc32fbcf4755102a6c33923fc010be6418`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-batch-builds/timings.md)
uses its own isolated run.
