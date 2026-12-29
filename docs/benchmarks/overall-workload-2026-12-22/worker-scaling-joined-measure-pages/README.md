# CPU use with grouped decimal matches

The [workflow trial](../shared-joined-measure-pages/README.md) and the CPU check used
the same build. All 1,332 answers passed across 72 sessions. Compared
with the [retained parent](../worker-scaling-completed-total-ranking/README.md), average CPU use changed
from 84.7% to **84.5%** at four workers and from 68.6% to **68.2%**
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
| Parquet | 0.999 | 84.5% | 84.3% | 69.0% | 68.8% | 64 | 2 |
| Direct Vortex | 1.061 | 88.7% | 88.8% | 74.3% | 74.4% | 65 | 24 |
| ORC | 0.999 | 80.5% | 80.0% | 60.7% | 60.6% | 17 | 4 |
| Arrow IPC | 0.999 | 83.8% | 83.1% | 69.3% | 67.6% | 62 | 7 |
| **All inputs** | 1.017 | 84.7% | 84.5% | 68.6% | 68.2% | 208 | 37 |

Including setup once per session gave 82.9% and 66.1%. During `collect()`
the figures were 87.7% and 72.5%. All 444 single-worker calls reported one
source and one operator worker. The process clock includes auxiliary
threads. At one worker direct Vortex used 18.152 CPU seconds over 17.113
elapsed seconds.

## Cost and scaling

Automatic finished 415 of 444 calls sooner than four workers. Elapsed time
fell by 25.3% and process CPU rose by 50.7%. Of the 29 slower calls, 29
also used more CPU and added 0.033 s. Of those 29, 24 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 12.599 | 5.034 | 3.751 | 16.976 | 25.803 | 2.50× | 3.36× | 8 |
| Direct Vortex | 17.113 | 8.679 | 6.387 | 30.836 | 47.512 | 1.97× | 2.68× | 4 |
| ORC | 17.477 | 6.929 | 5.128 | 22.180 | 31.060 | 2.52× | 3.41× | 7 |
| Arrow IPC | 10.221 | 4.521 | 3.519 | 15.035 | 23.800 | 2.26× | 2.90× | 10 |
| **All inputs** | 57.409 | 25.162 | 18.785 | 85.028 | 128.176 | 2.28× | 3.06× | 29 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.652 | 403 | 4.157 |
| Collection, intermediate count | 2 | 0.010 | 17 | 0.369 |
| Collection, one worker | 24 | 0.285 | 24 | 0.289 |
| Declaration and export | 444 | 0.958 | 444 | 1.152 |
| **Whole calls** | **444** | **3.905** | **444** | **5.967** |

## Where work increased

Across the four Q03 calls the process used 1.651 CPU seconds at one
worker against 1.658 on the parent. With four workers that grew from
2.097 to 2.676 and on automatic from 3.051 to 3.831. Q10 went from
1.519 to 1.678 at four. Across the 88 TPC-H calls the four-worker
utilization fell from 84.7% to 84.2%. The complete workload includes
the rest of the families.

The [operator checks](../shared-joined-measure-pages/README.md#what-the-controls-show)
found extra selection work at intermediate matches. The one-worker
control does not exercise the same parallel final reduction. Do not
attribute the growth to thread selection alone.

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
| Joins | 90.8% / 75.8% | 100.1% / 89.8% | 79.9% / 59.2% | 93.8% / 85.0% | 0.415 |
| Sets | 93.1% / 80.6% | 97.4% / 82.8% | 82.6% / 69.7% | 88.3% / 69.5% | 0.020 |
| Distinct | 90.2% / 73.4% | 88.1% / 79.8% | 85.8% / 60.7% | 84.5% / 64.5% | 0.041 |
| Grouping | 91.9% / 76.4% | 90.5% / 79.5% | 80.5% / 60.1% | 90.6% / 73.0% | 0.603 |
| Filters | 92.9% / 78.0% | 88.3% / 81.0% | 78.0% / 57.1% | 89.2% / 76.7% | 0.089 |
| Top-K | 85.9% / 73.0% | 87.8% / 68.1% | 82.6% / 67.0% | 90.4% / 77.9% | 0.325 |
| Wide scans | 86.9% / 74.0% | 24.6% / 9.8% | 87.1% / 77.0% | 77.7% / 58.3% | 0.200 |
| TPC-H | 82.1% / 67.5% | 87.5% / 72.3% | 83.5% / 63.7% | 81.8% / 65.8% | 1.912 |
| Lookups | 42.0% / 21.7% | 65.5% / 50.6% | 49.2% / 28.8% | 47.1% / 32.8% | 0.871 |
| Windows | 29.9% / 13.0% | 51.7% / 27.2% | 29.9% / 12.7% | 38.4% / 19.9% | 0.066 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.8% | 78.9% | 5.070 | 5.035 | 3.347 | 3.357 |
| Top-K | 36 | 85.8% | 69.9% | 2.048 | 2.049 | 1.472 | 1.457 |
| Grouping | 100 | 88.0% | 72.2% | 3.870 | 3.866 | 3.021 | 3.044 |
| Wide scans | 16 | 81.8% | 67.0% | 1.102 | 1.113 | 0.783 | 0.784 |
| Filters | 40 | 86.8% | 73.7% | 0.675 | 0.676 | 0.494 | 0.491 |
| Distinct | 20 | 87.4% | 70.9% | 0.264 | 0.260 | 0.192 | 0.194 |
| Lookups | 36 | 54.0% | 36.6% | 1.724 | 1.725 | 1.460 | 1.469 |
| Sets | 8 | 90.9% | 76.6% | 0.192 | 0.192 | 0.133 | 0.132 |
| Windows | 4 | 42.5% | 21.4% | 0.086 | 0.088 | 0.087 | 0.087 |
| TPC-H | 88 | 84.2% | 67.9% | 10.049 | 10.158 | 7.695 | 7.770 |
| **Outside TPC-H** | 356 | 84.6% | 68.5% | 15.032 | 15.005 | 10.988 | 11.014 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.2% | 68.6% | 4.278 | 3.217 | 14.399 | 22.057 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`54d495f44140062c1be88d13314ed3df25b5da5a`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-joined-measure-pages/timings.md)
uses its own isolated run.
