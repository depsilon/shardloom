# Workers on filtered pages

The [workflow trial](../shared-filtered-pages/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-filtered-consumers/README.md), average CPU use
held at **85.4%** at four workers and **68.9%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.6% | 84.5% | 69.1% | 69.6% | 62 | 6 |
| Direct Vortex | 1.060 | 90.4% | 90.7% | 75.4% | 74.8% | 80 | 30 |
| ORC | 0.999 | 80.3% | 80.1% | 60.3% | 60.2% | 16 | 4 |
| Arrow IPC | 0.999 | 84.8% | 84.7% | 69.5% | 70.6% | 64 | 9 |
| **All inputs** | 1.016 | 85.4% | 85.4% | 68.9% | 68.9% | 222 | 49 |

Including setup once per session gave 84.0% and 67.0%. During
`collect()` the figures were 88.2% and 72.7%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 19.763 CPU
seconds over 18.649 elapsed seconds.

## Cost and scaling

Automatic finished 425 of 444 calls sooner than four workers.
Elapsed time fell by 27.3% and process CPU rose by 46.6%. Of the 19 slower
calls, 18 also used more CPU and added 0.022 s. Of those 18, 13 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.868 | 5.836 | 4.192 | 19.736 | 29.155 | 2.55× | 3.55× | 3 |
| Direct Vortex | 18.649 | 9.942 | 7.164 | 36.058 | 53.616 | 1.88× | 2.60× | 3 |
| ORC | 20.306 | 8.033 | 5.866 | 25.739 | 35.297 | 2.53× | 3.46× | 4 |
| Arrow IPC | 12.995 | 5.412 | 4.013 | 18.331 | 28.318 | 2.40× | 3.24× | 8 |
| **All inputs** | 66.818 | 29.223 | 21.236 | 99.865 | 146.387 | 2.29× | 3.15× | 18 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 416 | 2.888 | 401 | 4.635 |
| Collection, intermediate count | 4 | 0.103 | 19 | 0.516 |
| Collection, one worker | 24 | 0.293 | 24 | 0.295 |
| Declaration and export | 444 | 0.973 | 444 | 1.150 |
| **Whole calls** | **444** | **4.257** | **444** | **6.597** |

The reported source and operator widths matched the parent on all
1,332 calls. The hidden-column fixture exercised larger physical reads.
The diagnostic recorded neither page sizes nor hidden-field time on
the workload itself. The ten direct Vortex filters at four workers
took 357.56 ms of engine time, up from 354.71 ms on the parent and
248.14 ms [before admitting filtered consumers](../worker-scaling-native-providers/README.md).
Their process CPU time over the SQL-through-Arrow interval was 1,520.39 ms
against 1,038.19 ms before admission. They used more CPU and took longer.
Check which provider operations the shared filter consumes and where it
converts values before changing worker counts again.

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
| Distinct | 90.0% / 73.8% | 105.5% / 85.0% | 85.2% / 60.8% | 85.0% / 64.0% | 0.038 |
| Filters | 92.4% / 77.4% | 102.2% / 86.5% | 78.7% / 58.7% | 90.0% / 79.5% | 0.079 |
| Joins | 92.4% / 79.5% | 100.5% / 89.2% | 81.3% / 58.8% | 94.6% / 86.6% | 0.537 |
| Top-K | 85.8% / 70.3% | 100.5% / 85.7% | 84.3% / 70.1% | 91.9% / 80.7% | 0.258 |
| Sets | 93.0% / 78.2% | 96.2% / 80.9% | 83.3% / 70.0% | 87.6% / 71.5% | 0.022 |
| Grouping | 90.4% / 77.3% | 94.3% / 81.6% | 79.6% / 58.9% | 90.6% / 77.1% | 0.609 |
| Wide scans | 92.2% / 81.6% | 24.6% / 9.8% | 87.9% / 80.3% | 86.9% / 75.2% | 0.183 |
| TPC-H | 79.7% / 64.5% | 84.2% / 67.4% | 81.5% / 60.2% | 81.3% / 64.7% | 2.288 |
| Lookups | 42.3% / 22.7% | 65.8% / 50.8% | 49.1% / 28.9% | 46.0% / 33.5% | 0.863 |
| Windows | 30.2% / 13.1% | 29.8% / 14.0% | 29.9% / 12.8% | 38.7% / 19.9% | 0.093 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.3% | 78.8% | 6.481 | 6.529 | 4.223 | 4.297 |
| Top-K | 36 | 91.8% | 77.8% | 2.830 | 2.831 | 1.900 | 1.899 |
| Grouping | 100 | 88.8% | 73.6% | 4.400 | 4.444 | 3.357 | 3.351 |
| Wide scans | 16 | 86.7% | 75.5% | 1.782 | 1.802 | 1.126 | 1.133 |
| Filters | 40 | 93.6% | 77.5% | 0.794 | 0.796 | 0.565 | 0.566 |
| Distinct | 20 | 95.1% | 74.1% | 0.296 | 0.295 | 0.212 | 0.215 |
| Lookups | 36 | 53.8% | 37.0% | 1.733 | 1.739 | 1.466 | 1.467 |
| Sets | 8 | 91.2% | 76.2% | 0.214 | 0.218 | 0.143 | 0.146 |
| Windows | 4 | 31.0% | 14.5% | 0.112 | 0.112 | 0.112 | 0.111 |
| TPC-H | 88 | 82.0% | 64.4% | 10.455 | 10.458 | 7.877 | 8.049 |
| **Outside TPC-H** | 356 | 87.4% | 71.7% | 18.642 | 18.765 | 13.103 | 13.186 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.5% | 69.5% | 5.055 | 3.640 | 17.086 | 25.310 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`30de193e8c31388e7d21449b121432c072098710`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-filtered-pages/timings.md)
uses its own isolated run.
