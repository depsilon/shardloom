# Worker use with page-bound integer probes

The [workflow trial](../shared-bound-join-probes/README.md) and the CPU check used
the same build. All 1,332 answers passed across 72 sessions. Compared
with the [retained parent](../worker-scaling-small-join-intervals/README.md), average CPU use changed
from 84.7% to **84.6%** at four workers and from 68.5% to **68.4%**
on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.4% | 84.3% | 69.5% | 69.4% | 63 | 4 |
| Direct Vortex | 1.061 | 88.6% | 88.5% | 73.8% | 73.9% | 64 | 17 |
| ORC | 0.999 | 80.5% | 80.4% | 60.6% | 60.6% | 16 | 2 |
| Arrow IPC | 0.999 | 84.3% | 84.3% | 69.6% | 69.3% | 58 | 5 |
| **All inputs** | 1.017 | 84.7% | 84.6% | 68.5% | 68.4% | 201 | 28 |

Including setup once per session gave 83.0% and 66.4%. During `collect()`
the figures were 87.7% and 72.6%. All 444 single-worker calls reported one
source and one operator worker. The process clock includes auxiliary
threads. At one worker direct Vortex used 18.452 CPU seconds over 17.394
elapsed seconds.

## Cost and scaling

Automatic finished 417 of 444 calls sooner than four workers. Elapsed time
fell by 26.2% and process CPU rose by 49.3%. Of the 27 slower calls, 26
also used more CPU and added 0.033 s. Of those 26, 23 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 12.876 | 5.175 | 3.798 | 17.442 | 26.357 | 2.49× | 3.39× | 7 |
| Direct Vortex | 17.394 | 8.675 | 6.434 | 30.723 | 47.574 | 2.00× | 2.70× | 6 |
| ORC | 18.292 | 7.258 | 5.309 | 23.338 | 32.146 | 2.52× | 3.45× | 8 |
| Arrow IPC | 10.910 | 4.760 | 3.553 | 16.056 | 24.609 | 2.29× | 3.07× | 5 |
| **All inputs** | 59.472 | 25.869 | 19.093 | 87.558 | 130.687 | 2.30× | 3.11× | 26 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.726 | 403 | 4.200 |
| Collection, intermediate count | 2 | 0.010 | 17 | 0.385 |
| Collection, one worker | 24 | 0.284 | 24 | 0.292 |
| Declaration and export | 444 | 0.958 | 444 | 1.148 |
| **Whole calls** | **444** | **3.979** | **444** | **6.024** |

Across the 60 larger join controls, process CPU during `collect()`
fell from 6.145 to 5.392 seconds at one worker, 8.945 to 8.430 at four
and 12.716 to 11.969 on automatic. The 96 standalone joins also used
less CPU on all three settings. The comparison includes input, work
on the caller and any auxiliary threads. The ratio of CPU to elapsed
time changed little, so faster probes still leave the scheduling
question open.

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
| Joins | 90.8% / 75.6% | 100.0% / 89.5% | 80.2% / 59.2% | 93.6% / 85.6% | 0.420 |
| Sets | 92.7% / 79.7% | 97.5% / 81.7% | 83.0% / 68.4% | 88.1% / 71.5% | 0.021 |
| Distinct | 90.2% / 75.0% | 88.2% / 79.9% | 85.7% / 61.2% | 85.4% / 65.4% | 0.039 |
| Grouping | 91.1% / 77.5% | 90.3% / 79.0% | 80.0% / 58.9% | 90.7% / 76.4% | 0.626 |
| Filters | 93.0% / 77.5% | 88.1% / 79.0% | 78.1% / 56.9% | 88.6% / 73.5% | 0.097 |
| Top-K | 85.8% / 72.5% | 87.0% / 67.7% | 84.1% / 69.8% | 91.8% / 77.8% | 0.345 |
| Wide scans | 87.2% / 75.1% | 24.6% / 9.8% | 86.8% / 77.3% | 77.1% / 59.4% | 0.194 |
| TPC-H | 82.1% / 68.3% | 86.9% / 71.7% | 83.8% / 63.0% | 83.5% / 67.1% | 1.901 |
| Lookups | 42.2% / 22.4% | 65.5% / 51.0% | 49.1% / 28.9% | 46.8% / 33.1% | 0.864 |
| Windows | 30.5% / 13.1% | 51.0% / 27.3% | 29.8% / 12.7% | 39.0% / 19.6% | 0.065 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.8% | 78.8% | 5.270 | 5.089 | 3.467 | 3.367 |
| Top-K | 36 | 86.6% | 71.1% | 2.357 | 2.361 | 1.650 | 1.640 |
| Grouping | 100 | 87.5% | 72.4% | 4.140 | 4.162 | 3.191 | 3.195 |
| Wide scans | 16 | 81.6% | 67.6% | 1.106 | 1.108 | 0.783 | 0.780 |
| Filters | 40 | 86.7% | 72.3% | 0.676 | 0.675 | 0.493 | 0.494 |
| Distinct | 20 | 87.6% | 71.6% | 0.263 | 0.263 | 0.191 | 0.192 |
| Lookups | 36 | 53.9% | 37.0% | 1.730 | 1.721 | 1.484 | 1.467 |
| Sets | 8 | 90.9% | 75.9% | 0.194 | 0.192 | 0.136 | 0.133 |
| Windows | 4 | 42.5% | 21.4% | 0.086 | 0.086 | 0.086 | 0.086 |
| TPC-H | 88 | 84.4% | 67.9% | 10.223 | 10.213 | 7.682 | 7.739 |
| **Outside TPC-H** | 356 | 84.7% | 68.8% | 15.822 | 15.656 | 11.479 | 11.353 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.2% | 69.1% | 4.406 | 3.261 | 14.832 | 22.533 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`1e8831fc70194de8d5fa421f55fe0f60c3c24420`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-bound-join-probes/timings.md)
uses its own isolated run.
