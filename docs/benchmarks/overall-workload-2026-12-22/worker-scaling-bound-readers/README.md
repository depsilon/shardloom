# Worker scaling with one bound reader

The [workflow trial](../shared-bound-readers/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-reductions/README.md), average CPU use
changed from 84.7% to **85.4%** at four workers and from
68.2% to **68.7%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.3% | 84.5% | 70.0% | 69.8% | 64 | 8 |
| Direct Vortex | 1.055 | 89.4% | 90.7% | 72.4% | 73.3% | 77 | 25 |
| ORC | 0.999 | 79.7% | 80.3% | 60.2% | 61.1% | 17 | 4 |
| Arrow IPC | 0.998 | 83.7% | 83.8% | 69.9% | 70.0% | 62 | 6 |
| **All inputs** | 1.015 | 84.7% | 85.4% | 68.2% | 68.7% | 220 | 43 |

Including setup once per session gave 84.0% and 66.9%. During
`collect()` the figures were 88.1% and 72.4%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 20.275 CPU
seconds over 19.223 elapsed seconds.

## Cost and scaling

Automatic finished 401 of 444 calls sooner than four workers.
Elapsed time fell by 27.2% and process CPU rose by 46.6%. Of the 43 slower
calls, 42 also used more CPU and added 0.044 s. Of those 42, 34 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.996 | 5.887 | 4.286 | 19.888 | 29.908 | 2.55× | 3.50× | 10 |
| Direct Vortex | 19.223 | 10.538 | 7.668 | 38.216 | 56.218 | 1.82× | 2.51× | 9 |
| ORC | 20.507 | 8.131 | 5.908 | 26.108 | 36.113 | 2.52× | 3.47× | 14 |
| Arrow IPC | 13.259 | 5.540 | 4.062 | 18.565 | 28.434 | 2.39× | 3.26× | 9 |
| **All inputs** | 67.986 | 30.096 | 21.924 | 102.777 | 150.672 | 2.26× | 3.10× | 42 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 406 | 2.976 | 391 | 4.670 |
| Collection, intermediate count | 4 | 0.102 | 19 | 0.525 |
| Collection, one worker | 34 | 0.351 | 34 | 0.507 |
| Declaration and export | 444 | 0.974 | 444 | 1.155 |
| **Whole calls** | **444** | **4.402** | **444** | **6.857** |

A bound scan now prepares a reader once under the file lease. The
coordinator can give each range that same immutable reader. Retained
join builds can receive complete credited batches from replay. TPC-H used
less elapsed time at both settings. The 96 standalone joins took
more time at both. Their high CPU percentage alone cannot show
that this build reduced the work.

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
| Distinct | 90.1% / 75.3% | 107.5% / 85.0% | 85.0% / 61.9% | 81.9% / 65.7% | 0.037 |
| Joins | 92.6% / 80.3% | 100.6% / 90.1% | 80.9% / 61.6% | 93.0% / 85.7% | 0.474 |
| Top-K | 86.0% / 72.2% | 100.8% / 85.4% | 84.9% / 70.5% | 92.5% / 81.1% | 0.270 |
| Sets | 92.9% / 80.8% | 96.5% / 84.9% | 84.2% / 69.6% | 86.0% / 71.7% | 0.020 |
| Filters | 92.4% / 76.3% | 97.3% / 50.7% | 78.5% / 58.4% | 89.0% / 77.7% | 0.176 |
| Grouping | 91.2% / 77.4% | 94.6% / 81.0% | 79.9% / 59.0% | 89.0% / 76.2% | 0.628 |
| Wide scans | 91.3% / 80.0% | 24.6% / 9.8% | 88.9% / 81.1% | 87.5% / 72.4% | 0.195 |
| TPC-H | 79.2% / 64.4% | 84.0% / 66.5% | 81.4% / 60.9% | 79.9% / 64.4% | 2.328 |
| Lookups | 42.7% / 23.8% | 56.0% / 35.8% | 49.8% / 29.0% | 46.7% / 33.4% | 0.963 |
| Windows | 30.5% / 13.1% | 30.1% / 14.0% | 29.9% / 12.8% | 38.5% / 20.2% | 0.093 |

The largest automatic shortfalls remain TPC-H, lookups, grouping,
joins and Top-K. On the [earlier stage trace](../worker-entire-study/README.md)
work was uneven even at the same grant. A range is a scheduling
unit. Whole stripes, existing batches and addressable rows offer
different places to split one. Compare work per range, CPU and
time to answer before changing the worker limit.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.7% | 81.0% | 7.234 | 7.294 | 4.725 | 4.760 |
| Top-K | 36 | 92.1% | 78.0% | 3.017 | 3.031 | 2.029 | 2.021 |
| Grouping | 100 | 88.8% | 73.3% | 4.423 | 4.382 | 3.381 | 3.376 |
| Wide scans | 16 | 87.1% | 74.7% | 1.762 | 1.793 | 1.132 | 1.148 |
| Filters | 40 | 90.2% | 60.8% | 0.679 | 0.689 | 0.538 | 0.543 |
| Distinct | 20 | 95.3% | 74.8% | 0.294 | 0.293 | 0.217 | 0.217 |
| Lookups | 36 | 50.4% | 31.8% | 1.696 | 1.699 | 1.477 | 1.489 |
| Sets | 8 | 91.1% | 77.9% | 0.216 | 0.214 | 0.147 | 0.146 |
| Windows | 4 | 31.2% | 14.6% | 0.112 | 0.111 | 0.112 | 0.111 |
| TPC-H | 88 | 81.5% | 64.2% | 10.685 | 10.590 | 8.255 | 8.113 |
| **Outside TPC-H** | 356 | 87.5% | 71.4% | 19.435 | 19.506 | 13.759 | 13.811 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.4% | 69.6% | 5.104 | 3.734 | 17.232 | 25.996 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`6eea710fba5ecc19b2691f2a0c4a99e5111749db`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-bound-readers/timings.md)
uses its own isolated run.
