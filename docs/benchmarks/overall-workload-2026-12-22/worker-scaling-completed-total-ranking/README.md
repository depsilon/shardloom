# Worker use after publication of ranked group totals

The [workflow trial](../shared-completed-total-ranking/README.md) and the CPU check used
the same build. All 1,332 answers passed across 72 sessions. Compared
with the [retained parent](../worker-scaling-ranked-order-keys/README.md), average CPU use changed
from 84.6% to **84.7%** at four workers and from 68.0% to **68.6%**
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
| Parquet | 0.999 | 84.4% | 84.5% | 69.0% | 69.0% | 66 | 5 |
| Direct Vortex | 1.057 | 88.6% | 88.7% | 72.7% | 74.3% | 65 | 19 |
| ORC | 0.999 | 80.2% | 80.5% | 60.6% | 60.7% | 18 | 2 |
| Arrow IPC | 0.999 | 83.8% | 83.8% | 69.0% | 69.3% | 61 | 6 |
| **All inputs** | 1.016 | 84.6% | 84.7% | 68.0% | 68.6% | 210 | 32 |

Including setup once per session gave 83.1% and 66.5%. During `collect()`
the figures were 88.0% and 72.9%. All 444 single-worker calls reported one
source and one operator worker. The process clock includes auxiliary
threads. At one worker direct Vortex used 18.183 CPU seconds over 17.200
elapsed seconds.

## Cost and scaling

Automatic finished 417 of 444 calls sooner than four workers. Elapsed time
fell by 25.5% and process CPU rose by 50.8%. Of the 27 slower calls, 27
also used more CPU and added 0.048 s. Of those 27, 24 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 12.763 | 5.097 | 3.748 | 17.229 | 25.868 | 2.50× | 3.41× | 4 |
| Direct Vortex | 17.200 | 8.582 | 6.374 | 30.463 | 47.343 | 2.00× | 2.70× | 6 |
| ORC | 17.403 | 6.929 | 5.127 | 22.305 | 31.127 | 2.51× | 3.39× | 10 |
| Arrow IPC | 10.107 | 4.474 | 3.434 | 15.001 | 23.801 | 2.26× | 2.94× | 7 |
| **All inputs** | 57.474 | 25.081 | 18.683 | 84.998 | 128.139 | 2.29× | 3.08× | 27 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.574 | 403 | 4.064 |
| Collection, intermediate count | 2 | 0.010 | 17 | 0.366 |
| Collection, one worker | 24 | 0.282 | 24 | 0.291 |
| Declaration and export | 444 | 0.966 | 444 | 1.148 |
| **Whole calls** | **444** | **3.832** | **444** | **5.869** |

## Completed aggregates

During `collect()` for the eight Q03 and Q10 calls, four-worker CPU use
rose from 81.9% to 83.2% and automatic use rose from 57.9% to 60.8%.
Automatic collection took less time but consumed 5.137 CPU seconds
against 5.132. The four ordered account totals averaged 76.3% and
52.0%, up from 72.2% and 49.2%. Their collection CPU cost fell at
all three settings.

A smaller final output avoids building and sorting rows. The partial
states still need to be combined before their totals can rank. Check
the amount of work and the credit held at that merge separately.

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
| Joins | 90.9% / 77.1% | 100.2% / 89.0% | 80.0% / 59.6% | 93.5% / 85.4% | 0.413 |
| Sets | 93.1% / 79.4% | 97.4% / 82.8% | 83.8% / 68.4% | 88.1% / 70.8% | 0.021 |
| Distinct | 90.0% / 75.2% | 88.4% / 80.3% | 85.5% / 62.4% | 85.8% / 65.2% | 0.038 |
| Grouping | 91.9% / 77.8% | 90.4% / 79.6% | 81.6% / 60.3% | 90.8% / 75.4% | 0.571 |
| Filters | 92.7% / 75.1% | 88.3% / 80.9% | 78.2% / 57.7% | 88.7% / 79.0% | 0.091 |
| Top-K | 86.0% / 71.0% | 87.6% / 68.1% | 82.7% / 66.3% | 90.1% / 75.8% | 0.343 |
| Wide scans | 86.9% / 71.8% | 24.6% / 9.8% | 86.8% / 78.0% | 76.2% / 60.1% | 0.200 |
| TPC-H | 82.4% / 67.5% | 87.1% / 72.5% | 84.2% / 63.6% | 83.7% / 68.3% | 1.846 |
| Lookups | 42.6% / 22.7% | 65.5% / 51.0% | 49.0% / 29.2% | 46.3% / 33.0% | 0.858 |
| Windows | 30.4% / 13.1% | 51.4% / 27.0% | 29.9% / 12.7% | 38.9% / 19.5% | 0.066 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.8% | 78.9% | 5.093 | 5.070 | 3.388 | 3.347 |
| Top-K | 36 | 85.8% | 69.0% | 2.072 | 2.048 | 1.493 | 1.472 |
| Grouping | 100 | 88.3% | 73.0% | 3.880 | 3.870 | 3.029 | 3.021 |
| Wide scans | 16 | 81.4% | 67.1% | 1.101 | 1.102 | 0.783 | 0.783 |
| Filters | 40 | 86.7% | 73.5% | 0.678 | 0.675 | 0.495 | 0.494 |
| Distinct | 20 | 87.7% | 72.1% | 0.263 | 0.264 | 0.192 | 0.192 |
| Lookups | 36 | 53.8% | 37.1% | 1.742 | 1.724 | 1.467 | 1.460 |
| Sets | 8 | 91.3% | 76.0% | 0.194 | 0.192 | 0.133 | 0.133 |
| Windows | 4 | 42.6% | 21.3% | 0.086 | 0.086 | 0.087 | 0.087 |
| TPC-H | 88 | 84.7% | 68.4% | 10.153 | 10.049 | 7.739 | 7.695 |
| **Outside TPC-H** | 356 | 84.7% | 68.7% | 15.109 | 15.032 | 11.067 | 10.988 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.4% | 69.0% | 4.335 | 3.204 | 14.636 | 22.118 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`47450444d0bb0210b5c1e8945b36eb1c2585e94b`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-completed-total-ranking/timings.md)
uses its own isolated run.
