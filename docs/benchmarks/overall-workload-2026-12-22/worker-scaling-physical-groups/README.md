# Physical group assignments

The [workflow trial](../shared-physical-groups/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-filtered-pages/README.md), average CPU use
changed from 85.4% to **84.9%** at four workers and from
68.9% to **68.9%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.5% | 84.5% | 69.6% | 69.6% | 63 | 7 |
| Direct Vortex | 1.057 | 90.7% | 89.1% | 74.8% | 74.4% | 66 | 23 |
| ORC | 0.999 | 80.1% | 80.2% | 60.2% | 60.7% | 18 | 3 |
| Arrow IPC | 0.999 | 84.7% | 84.9% | 70.6% | 70.5% | 61 | 11 |
| **All inputs** | 1.015 | 85.4% | 84.9% | 68.9% | 68.9% | 208 | 44 |

Including setup once per session gave 83.5% and 66.9%. During
`collect()` the figures were 87.8% and 72.7%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 19.586 CPU
seconds over 18.536 elapsed seconds.

## Cost and scaling

Automatic finished 419 of 444 calls sooner than four workers.
Elapsed time fell by 27.6% and process CPU rose by 46.7%. Of the 25 slower
calls, 25 also used more CPU and added 0.024 s. Of those 25, 22 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.738 | 5.784 | 4.202 | 19.549 | 29.243 | 2.55× | 3.51× | 5 |
| Direct Vortex | 18.536 | 9.641 | 6.865 | 34.357 | 51.057 | 1.92× | 2.70× | 5 |
| ORC | 20.272 | 7.991 | 5.792 | 25.645 | 35.179 | 2.54× | 3.50× | 8 |
| Arrow IPC | 12.940 | 5.377 | 3.977 | 18.264 | 28.035 | 2.41× | 3.25× | 7 |
| **All inputs** | 66.487 | 28.792 | 20.836 | 97.816 | 143.514 | 2.31× | 3.19× | 25 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 416 | 2.985 | 401 | 4.521 |
| Collection, intermediate count | 4 | 0.104 | 19 | 0.526 |
| Collection, one worker | 24 | 0.279 | 24 | 0.290 |
| Declaration and export | 444 | 0.970 | 444 | 1.148 |
| **Whole calls** | **444** | **4.338** | **444** | **6.485** |

The 111 direct Vortex requests used less process CPU and finished sooner
at both parallel settings. Grouping, filters and DISTINCT show the
largest reductions in CPU work on that input.

| Direct Vortex | Four workers, CPU seconds | Automatic ten, CPU seconds |
| --- | ---: | ---: |
| All 111 | 36.059 → 34.357 | 53.616 → 51.057 |
| Grouping | 5.836 → 4.651 | 9.183 → 7.623 |
| Filters | 1.520 → 1.019 | 2.288 → 1.707 |
| DISTINCT | 0.544 → 0.338 | 0.772 → 0.549 |

In this separate check the 111 direct Vortex requests took 9.942 → 9.641 s
at four workers and 7.164 → 6.865 s on automatic. At one worker they
took 18.649 → 18.536 s. The same file groups can now supply one work
assignment each. Completing the same work with fewer CPU seconds can
lower utilization. The four-input target is still open.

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
| Joins | 93.1% / 80.8% | 99.7% / 89.7% | 81.3% / 61.1% | 94.8% / 86.6% | 0.468 |
| Top-K | 85.7% / 72.0% | 100.4% / 85.9% | 84.3% / 68.9% | 92.8% / 80.5% | 0.261 |
| Sets | 92.8% / 80.2% | 97.2% / 82.8% | 82.0% / 68.4% | 88.5% / 67.6% | 0.021 |
| Grouping | 91.2% / 77.4% | 90.4% / 79.6% | 80.2% / 58.8% | 90.6% / 76.2% | 0.620 |
| Distinct | 89.9% / 75.7% | 87.8% / 80.0% | 86.2% / 61.6% | 84.5% / 65.6% | 0.038 |
| Filters | 92.9% / 76.2% | 88.5% / 81.6% | 78.5% / 58.8% | 89.8% / 78.6% | 0.090 |
| Wide scans | 90.4% / 79.3% | 24.6% / 9.8% | 88.4% / 81.3% | 86.9% / 74.5% | 0.189 |
| TPC-H | 79.4% / 64.2% | 84.8% / 68.0% | 81.6% / 61.1% | 81.4% / 65.3% | 2.243 |
| Lookups | 42.2% / 22.7% | 65.5% / 50.7% | 49.3% / 28.4% | 46.8% / 32.8% | 0.866 |
| Windows | 30.4% / 13.0% | 29.9% / 14.1% | 29.9% / 12.8% | 39.0% / 19.8% | 0.094 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.0% | 79.9% | 6.529 | 6.389 | 4.297 | 4.183 |
| Top-K | 36 | 91.9% | 77.6% | 2.831 | 2.810 | 1.899 | 1.889 |
| Grouping | 100 | 87.6% | 72.5% | 4.444 | 4.158 | 3.351 | 3.182 |
| Wide scans | 16 | 86.4% | 75.0% | 1.802 | 1.784 | 1.133 | 1.132 |
| Filters | 40 | 87.1% | 74.2% | 0.796 | 0.711 | 0.566 | 0.514 |
| Distinct | 20 | 87.4% | 71.9% | 0.295 | 0.262 | 0.215 | 0.191 |
| Lookups | 36 | 53.9% | 36.7% | 1.739 | 1.719 | 1.467 | 1.461 |
| Sets | 8 | 90.7% | 75.8% | 0.218 | 0.192 | 0.146 | 0.134 |
| Windows | 4 | 31.2% | 14.6% | 0.112 | 0.112 | 0.111 | 0.112 |
| TPC-H | 88 | 82.2% | 64.9% | 10.458 | 10.655 | 8.049 | 8.037 |
| **Outside TPC-H** | 356 | 86.5% | 71.4% | 18.765 | 18.137 | 13.186 | 12.799 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.4% | 69.4% | 5.008 | 3.656 | 16.906 | 25.385 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`a06fb6818fbf9d647ab348b90334ff721b9c1298`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-physical-groups/timings.md)
uses its own isolated run.
