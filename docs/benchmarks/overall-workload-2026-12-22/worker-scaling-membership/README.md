# CPU use with shared integer membership

The [workflow trial](../shared-integer-distinct/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-budget/README.md), average CPU use
changed from 84.7% to **84.6%** at four workers and from
67.9% to **64.3%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.4% | 84.4% | 69.6% | 69.8% | 64 | 7 |
| Direct Vortex | 1.054 | 89.3% | 89.2% | 72.2% | 63.5% | 75 | 0 |
| ORC | 0.997 | 79.5% | 79.5% | 59.9% | 58.8% | 15 | 1 |
| Arrow IPC | 0.998 | 83.8% | 83.9% | 69.7% | 68.2% | 64 | 2 |
| **All inputs** | 1.014 | 84.7% | 84.6% | 67.9% | 64.3% | 218 | 10 |

Including setup once per session gave 83.3% and 62.7%. During
`collect()` the figures were 87.2% and 67.6%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 20.508 CPU
seconds over 19.452 elapsed seconds.

## Cost and scaling

Automatic finished 395 of 444 calls sooner than four workers.
Elapsed time fell by 22.7% and process CPU rose by 46.8%. Of the 49 slower
calls, 49 also used more CPU and added 0.391 s. Of those 49, 39 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.552 | 6.103 | 4.470 | 20.594 | 31.210 | 2.55× | 3.48× | 7 |
| Direct Vortex | 19.452 | 10.868 | 9.159 | 38.781 | 58.158 | 1.79× | 2.12× | 27 |
| ORC | 21.350 | 8.565 | 6.307 | 27.240 | 37.104 | 2.49× | 3.39× | 9 |
| Arrow IPC | 13.850 | 5.931 | 4.383 | 19.898 | 29.888 | 2.34× | 3.16× | 6 |
| **All inputs** | 70.203 | 31.467 | 24.318 | 106.513 | 156.360 | 2.23× | 2.89× | 49 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 404 | 3.373 | 388 | 6.205 |
| Collection, intermediate count | 6 | 0.150 | 22 | 0.699 |
| Collection, one worker | 34 | 0.337 | 34 | 0.542 |
| Declaration and export | 444 | 0.980 | 444 | 1.236 |
| **Whole calls** | **444** | **4.839** | **444** | **8.682** |

The 20 DISTINCT calls fell from 475.5 to 340.8 ms at four
workers and from 429.3 to 256.3 ms on automatic. At ten, total
process CPU for these calls fell from 2,177.4 to 1,740.9 ms.
For direct Vortex alone it rose from 595.5 to 788.9 ms even though
elapsed time fell from 113.8 to 111.0 ms. The clustered scalar and
filtered grouped calls account for the extra CPU. Inspect the work
performed before the shared integer owner receives the keys.

## CPU use by family and input

Each cell gives four workers / automatic ten. Divide summed process
CPU by summed SQL-through-Arrow elapsed time and by the requested
worker count (ten available on automatic). Keep all calls, even when a source can answer from
metadata. The last column pools the four inputs for that family and
subtracts process CPU divided by nine from elapsed time. It estimates
the distance to 90% at constant CPU cost. A faster algorithm that
does less work can reduce utilization. Check elapsed time and CPU
cost alongside this difference.

| Family | Parquet | Direct Vortex | ORC | Arrow IPC | Auto shortfall, s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Distinct | 90.4% / 77.2% | 103.8% / 71.1% | 82.3% / 58.9% | 85.4% / 60.9% | 0.063 |
| Joins | 92.8% / 80.1% | 99.5% / 75.1% | 81.1% / 61.3% | 93.3% / 83.3% | 0.907 |
| Filters | 92.9% / 76.2% | 102.2% / 48.0% | 78.1% / 59.0% | 89.3% / 75.9% | 0.200 |
| Top-K | 84.7% / 70.0% | 97.8% / 70.6% | 84.5% / 68.3% | 91.9% / 76.7% | 0.484 |
| Sets | 91.2% / 78.6% | 93.9% / 69.1% | 81.4% / 68.3% | 85.9% / 58.8% | 0.037 |
| Grouping | 92.4% / 79.4% | 93.4% / 67.2% | 79.7% / 54.8% | 90.4% / 75.2% | 1.039 |
| Wide scans | 92.4% / 82.7% | 24.4% / 8.5% | 89.3% / 80.1% | 88.5% / 76.2% | 0.211 |
| TPC-H | 77.9% / 63.2% | 81.8% / 61.2% | 79.0% / 57.5% | 78.7% / 62.1% | 2.795 |
| Lookups | 42.6% / 23.1% | 55.8% / 29.6% | 49.2% / 28.5% | 47.3% / 31.7% | 1.113 |
| Windows | 30.4% / 13.1% | 30.1% / 14.0% | 29.9% / 12.5% | 39.0% / 21.3% | 0.096 |

The four-worker process readings above 100% include auxiliary threads.
The caller drives compute at one worker and the provider can use a
separate pool for blocking reads. The figures alone cannot identify
the functions responsible. Direct Vortex accounted for 1.286 s of
the 1.495 s increase on automatic across all families. The five
DISTINCT calls do not explain that increase. Keep the whole setting
and the per-family observations separate.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.4% | 74.3% | 7.255 | 7.196 | 4.721 | 5.193 |
| Top-K | 36 | 90.6% | 70.8% | 3.077 | 3.108 | 2.079 | 2.271 |
| Grouping | 100 | 88.9% | 67.5% | 5.033 | 5.046 | 3.788 | 4.163 |
| Wide scans | 16 | 88.1% | 75.6% | 2.018 | 2.090 | 1.272 | 1.316 |
| Filters | 40 | 92.0% | 58.9% | 0.671 | 0.681 | 0.540 | 0.580 |
| Distinct | 20 | 93.7% | 67.9% | 0.476 | 0.341 | 0.429 | 0.256 |
| Lookups | 36 | 50.2% | 28.9% | 1.679 | 1.706 | 1.473 | 1.641 |
| Sets | 8 | 89.0% | 69.3% | 0.216 | 0.216 | 0.149 | 0.161 |
| Windows | 4 | 31.4% | 14.7% | 0.110 | 0.112 | 0.111 | 0.115 |
| TPC-H | 88 | 79.7% | 60.8% | 10.789 | 10.971 | 8.261 | 8.623 |
| **Outside TPC-H** | 356 | 87.3% | 66.2% | 20.535 | 20.496 | 14.562 | 15.695 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.2% | 69.5% | 5.276 | 3.899 | 17.768 | 27.117 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`b70f8ff985a9bb3026454c78d5bc0386a200043a`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-integer-distinct/timings.md)
uses its own isolated run.
