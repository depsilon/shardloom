# Worker use after reusing checked text domains

The [workflow trial](../shared-text-domain-reuse/README.md) and the CPU check used
the same build. All 1,332 answers passed across 72 sessions. Compared
with the [retained parent](../worker-scaling-bound-join-probes/README.md), average CPU use held
at **84.6%** with four workers and fell from 68.4% to **67.6%**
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
| Parquet | 0.999 | 84.3% | 84.3% | 69.4% | 67.2% | 64 | 4 |
| Direct Vortex | 1.063 | 88.5% | 88.3% | 73.9% | 74.0% | 65 | 21 |
| ORC | 0.999 | 80.4% | 80.3% | 60.6% | 59.2% | 17 | 2 |
| Arrow IPC | 0.998 | 84.3% | 84.4% | 69.3% | 69.5% | 61 | 5 |
| **All inputs** | 1.018 | 84.6% | 84.6% | 68.4% | 67.6% | 207 | 32 |

Including setup once per session gave 83.0% and 65.6%. During `collect()`
the figures were 87.7% and 71.8%. All 444 single-worker calls reported one
source and one operator worker. The process clock includes auxiliary
threads. At one worker direct Vortex used 18.339 CPU seconds over 17.248
elapsed seconds.

## Cost and scaling

Automatic finished 412 of 444 calls sooner than four workers. Elapsed time
fell by 25.5% and process CPU rose by 48.9%. Of the 32 slower calls, 31
also used more CPU and added 0.025 s. Of those 31, 27 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 12.753 | 5.132 | 3.806 | 17.300 | 25.572 | 2.49× | 3.35× | 11 |
| Direct Vortex | 17.248 | 8.622 | 6.351 | 30.465 | 46.991 | 2.00× | 2.72× | 5 |
| ORC | 18.087 | 7.192 | 5.378 | 23.113 | 31.859 | 2.51× | 3.36× | 10 |
| Arrow IPC | 10.652 | 4.665 | 3.542 | 15.742 | 24.598 | 2.28× | 3.01× | 5 |
| **All inputs** | 58.740 | 25.611 | 19.076 | 86.620 | 129.019 | 2.29× | 3.08× | 31 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.702 | 403 | 4.345 |
| Collection, intermediate count | 2 | 0.010 | 17 | 0.381 |
| Collection, one worker | 24 | 0.280 | 24 | 0.289 |
| Declaration and export | 444 | 0.963 | 444 | 1.159 |
| **Whole calls** | **444** | **3.956** | **444** | **6.174** |

The 16 mixed text and integer grouping calls used less process CPU
during `collect()` at all three settings. At one worker the total fell
from 3.229 to 2.719 seconds, at four from 4.830 to 4.304 and on automatic
from 8.077 to 7.446. Use during that part of the call rose from 92.4% to
93.5% at four and from 78.4% to 79.1% on automatic. The complete workload
did not show the same increase. The 36 lookups used 69.5% and 55.1%
during collection, before including declaration and Arrow return.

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
| Joins | 90.7% / 75.2% | 99.8% / 89.7% | 80.0% / 55.2% | 93.8% / 85.3% | 0.473 |
| Sets | 92.7% / 77.9% | 97.5% / 83.5% | 82.2% / 68.2% | 88.0% / 66.1% | 0.022 |
| Distinct | 90.0% / 73.6% | 87.3% / 79.5% | 85.2% / 61.5% | 85.0% / 64.3% | 0.041 |
| Grouping | 91.2% / 74.9% | 89.8% / 79.1% | 80.7% / 56.7% | 90.4% / 74.6% | 0.671 |
| Filters | 92.8% / 72.0% | 87.9% / 79.8% | 77.8% / 48.7% | 89.3% / 77.3% | 0.117 |
| Top-K | 85.8% / 70.0% | 87.2% / 67.4% | 84.9% / 68.7% | 92.1% / 81.1% | 0.352 |
| Wide scans | 87.4% / 71.4% | 24.6% / 9.8% | 86.7% / 78.0% | 76.6% / 59.8% | 0.202 |
| TPC-H | 82.2% / 65.6% | 86.8% / 71.7% | 83.3% / 63.1% | 83.6% / 67.7% | 1.931 |
| Lookups | 42.2% / 22.5% | 65.5% / 50.7% | 49.2% / 28.7% | 47.1% / 33.2% | 0.866 |
| Windows | 30.5% / 13.0% | 52.1% / 27.5% | 29.9% / 12.8% | 39.0% / 20.2% | 0.065 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.7% | 77.5% | 5.089 | 5.060 | 3.367 | 3.408 |
| Top-K | 36 | 87.0% | 70.8% | 2.361 | 2.351 | 1.640 | 1.649 |
| Grouping | 100 | 87.6% | 70.8% | 4.162 | 4.008 | 3.195 | 3.153 |
| Wide scans | 16 | 81.6% | 66.9% | 1.108 | 1.108 | 0.780 | 0.785 |
| Filters | 40 | 86.6% | 69.4% | 0.675 | 0.677 | 0.494 | 0.511 |
| Distinct | 20 | 87.0% | 71.1% | 0.263 | 0.265 | 0.192 | 0.193 |
| Lookups | 36 | 54.0% | 36.9% | 1.721 | 1.725 | 1.467 | 1.467 |
| Sets | 8 | 90.7% | 75.0% | 0.192 | 0.193 | 0.133 | 0.135 |
| Windows | 4 | 43.0% | 21.6% | 0.086 | 0.087 | 0.086 | 0.086 |
| TPC-H | 88 | 84.3% | 67.4% | 10.213 | 10.137 | 7.739 | 7.689 |
| **Outside TPC-H** | 356 | 84.7% | 67.8% | 15.656 | 15.474 | 11.353 | 11.387 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.2% | 67.1% | 4.373 | 3.254 | 14.723 | 21.839 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`2a453019de6a3749bbcb372facd91c847fda6836`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-text-domain-reuse/timings.md)
uses its own isolated run.
