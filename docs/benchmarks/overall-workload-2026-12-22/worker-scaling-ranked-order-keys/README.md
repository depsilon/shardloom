# Worker use with shared integer and text order ranks

The [workflow trial](../shared-ranked-order-keys/README.md) and the CPU check used
the same build. All 1,332 answers passed across 72 sessions. Compared
with the [retained parent](../worker-scaling-filtered-payload-checks/README.md), average CPU use changed
from 84.5% to **84.6%** at four workers and from 68.3% to **68.0%**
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
| Parquet | 0.999 | 84.3% | 84.4% | 69.1% | 69.0% | 64 | 4 |
| Direct Vortex | 1.060 | 88.5% | 88.6% | 74.3% | 72.7% | 67 | 12 |
| ORC | 0.999 | 80.2% | 80.2% | 60.3% | 60.6% | 17 | 3 |
| Arrow IPC | 0.999 | 83.7% | 83.8% | 68.3% | 69.0% | 61 | 11 |
| **All inputs** | 1.017 | 84.5% | 84.6% | 68.3% | 68.0% | 209 | 30 |

Including setup once per session gave 83.0% and 65.9%. During `collect()`
the figures were 87.8% and 72.3%. All 444 single-worker calls reported one
source and one operator worker. The process clock includes auxiliary
threads. At one worker direct Vortex used 18.220 CPU seconds over 17.195
elapsed seconds.

## Cost and scaling

Automatic finished 415 of 444 calls sooner than four workers. Elapsed time
fell by 25.6% and process CPU rose by 49.6%. Of the 29 slower calls, 29
also used more CPU and added 0.034 s. Of those 29, 24 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 12.732 | 5.111 | 3.744 | 17.246 | 25.843 | 2.49× | 3.40× | 5 |
| Direct Vortex | 17.195 | 8.679 | 6.481 | 30.760 | 47.127 | 1.98× | 2.65× | 6 |
| ORC | 17.478 | 6.977 | 5.136 | 22.383 | 31.114 | 2.51× | 3.40× | 11 |
| Arrow IPC | 10.137 | 4.496 | 3.445 | 15.061 | 23.783 | 2.25× | 2.94× | 7 |
| **All inputs** | 57.542 | 25.262 | 18.806 | 85.451 | 127.867 | 2.28× | 3.06× | 29 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.636 | 403 | 4.200 |
| Collection, intermediate count | 2 | 0.010 | 17 | 0.369 |
| Collection, one worker | 24 | 0.288 | 24 | 0.293 |
| Declaration and export | 444 | 0.966 | 444 | 1.157 |
| **Whole calls** | **444** | **3.899** | **444** | **6.019** |

For the four grouped DISTINCT reports with a full result sort (TPC-H
Q16), collection used 0.288 CPU seconds at one worker, 0.357 at four
and 0.527 on automatic. The parent used 0.368, 0.462 and 0.645 CPU
seconds. These calls completed sooner at every setting. At ten lanes
the decline in CPU work outpaced the reduction in elapsed time, leaving
utilization at 31.0%. The separate four-call window sample saw no
comparable improvement.

Across the 100 grouping calls, collection averaged 91.9% use at four
and 78.0% on automatic. The 32 high-cardinality and paired grouping
calls alone averaged 91.2% and 75.1%. These are collection intervals.
The workload table below includes declaration and Arrow return.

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
| Joins | 90.9% / 74.3% | 99.9% / 87.9% | 80.0% / 59.3% | 93.5% / 84.8% | 0.458 |
| Sets | 92.7% / 81.0% | 96.9% / 81.0% | 83.6% / 70.2% | 88.3% / 69.6% | 0.020 |
| Distinct | 90.1% / 76.0% | 88.5% / 79.0% | 84.1% / 61.4% | 85.2% / 64.8% | 0.039 |
| Grouping | 91.8% / 78.1% | 90.3% / 78.4% | 81.1% / 60.6% | 90.7% / 75.8% | 0.576 |
| Filters | 92.7% / 78.1% | 88.1% / 78.6% | 78.0% / 57.2% | 89.0% / 76.3% | 0.095 |
| Top-K | 85.5% / 71.2% | 87.4% / 66.8% | 82.2% / 66.1% | 89.4% / 74.4% | 0.359 |
| Wide scans | 87.4% / 73.5% | 24.6% / 9.6% | 86.5% / 77.8% | 77.1% / 60.9% | 0.197 |
| TPC-H | 82.1% / 68.0% | 87.2% / 70.2% | 83.9% / 63.5% | 83.6% / 68.1% | 1.921 |
| Lookups | 42.4% / 22.9% | 65.6% / 50.8% | 49.2% / 28.8% | 46.6% / 32.5% | 0.866 |
| Windows | 30.5% / 13.1% | 51.6% / 27.0% | 29.9% / 12.7% | 38.6% / 19.6% | 0.067 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.7% | 77.8% | 5.073 | 5.093 | 3.353 | 3.388 |
| Top-K | 36 | 85.4% | 68.3% | 2.061 | 2.072 | 1.490 | 1.493 |
| Grouping | 100 | 88.1% | 72.9% | 3.908 | 3.880 | 3.057 | 3.029 |
| Wide scans | 16 | 81.5% | 67.3% | 1.105 | 1.101 | 0.776 | 0.783 |
| Filters | 40 | 86.7% | 72.6% | 0.677 | 0.678 | 0.494 | 0.495 |
| Distinct | 20 | 87.3% | 71.5% | 0.263 | 0.263 | 0.192 | 0.192 |
| Lookups | 36 | 54.0% | 36.9% | 1.730 | 1.742 | 1.462 | 1.467 |
| Sets | 8 | 91.0% | 76.2% | 0.194 | 0.194 | 0.134 | 0.133 |
| Windows | 4 | 42.8% | 21.3% | 0.087 | 0.086 | 0.086 | 0.087 |
| TPC-H | 88 | 84.6% | 67.7% | 10.204 | 10.153 | 7.762 | 7.739 |
| **Outside TPC-H** | 356 | 84.6% | 68.2% | 15.097 | 15.109 | 11.042 | 11.067 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.3% | 68.9% | 4.355 | 3.204 | 14.679 | 22.088 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`163c23a6206b913153bf03da5b1c67d33a67de4f`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-ranked-order-keys/timings.md)
uses its own isolated run.
