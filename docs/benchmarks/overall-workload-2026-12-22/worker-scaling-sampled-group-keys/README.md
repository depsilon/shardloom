# Worker use with sampled integer group keys

The [workflow trial](../shared-sampled-group-keys/README.md) and the CPU check used
the same build. All 1,332 answers passed across 72 sessions. Compared
with the [retained parent](../worker-scaling-scalar-match-fold/README.md), average CPU use held
at **84.9%** at four workers and **68.8%** on automatic, rounded
to one decimal place. The 90% goal remains open.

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
| Parquet | 0.999 | 84.9% | 84.9% | 69.7% | 70.0% | 64 | 6 |
| Direct Vortex | 1.057 | 88.7% | 88.8% | 74.3% | 74.2% | 66 | 22 |
| ORC | 0.999 | 80.4% | 80.3% | 61.0% | 60.6% | 14 | 5 |
| Arrow IPC | 0.998 | 85.0% | 84.9% | 69.8% | 69.9% | 63 | 8 |
| **All inputs** | 1.016 | 84.9% | 84.9% | 68.8% | 68.8% | 207 | 41 |

Including setup once per session gave 83.4% and 66.8%. During `collect()`
the figures were 87.9% and 72.9%. All 444 single-worker calls reported one
source and one operator worker. The process clock includes auxiliary
threads. At one worker direct Vortex used 18.988 CPU seconds over 17.960
elapsed seconds.

## Cost and scaling

Automatic finished 417 of 444 calls sooner than four workers. Elapsed time
fell by 26.1% and process CPU rose by 49.7%. Of the 27 slower calls, 27
also used more CPU and added 0.055 s. Of those 27, 22 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 13.621 | 5.348 | 3.897 | 18.157 | 27.297 | 2.55× | 3.50× | 7 |
| Direct Vortex | 17.960 | 8.831 | 6.568 | 31.362 | 48.745 | 2.03× | 2.73× | 4 |
| ORC | 19.037 | 7.479 | 5.489 | 24.034 | 33.269 | 2.55× | 3.47× | 8 |
| Arrow IPC | 11.729 | 5.014 | 3.766 | 17.033 | 26.319 | 2.34× | 3.11× | 8 |
| **All inputs** | 62.348 | 26.671 | 19.720 | 90.585 | 135.630 | 2.34× | 3.16× | 27 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.766 | 403 | 4.310 |
| Collection, intermediate count | 2 | 0.010 | 17 | 0.391 |
| Collection, one worker | 24 | 0.289 | 24 | 0.304 |
| Declaration and export | 444 | 0.959 | 444 | 1.151 |
| **Whole calls** | **444** | **4.025** | **444** | **6.157** |

Joins reached 92.8% at four workers and 79.5% on automatic. Grouping
reached 87.5% and 71.8%. These are complete family measurements. The
new directory applies only to repeated integer keys in validated matches.
The CPU study does not isolate the time spent placing a group.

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
| Joins | 92.2% / 78.6% | 100.1% / 89.6% | 79.9% / 59.8% | 94.4% / 87.2% | 0.451 |
| Sets | 92.8% / 80.7% | 97.2% / 83.0% | 83.9% / 69.8% | 88.9% / 71.4% | 0.019 |
| Distinct | 90.3% / 75.9% | 87.9% / 80.7% | 84.6% / 61.1% | 85.4% / 66.6% | 0.038 |
| Grouping | 91.1% / 77.6% | 90.1% / 79.2% | 80.1% / 58.7% | 90.8% / 73.7% | 0.650 |
| Filters | 93.1% / 77.1% | 88.2% / 80.0% | 78.2% / 56.7% | 89.6% / 78.6% | 0.092 |
| Top-K | 85.8% / 71.9% | 87.3% / 67.8% | 84.5% / 69.6% | 92.6% / 77.7% | 0.350 |
| Wide scans | 87.2% / 73.8% | 24.6% / 9.8% | 86.9% / 76.7% | 78.8% / 59.3% | 0.201 |
| TPC-H | 82.3% / 68.1% | 87.0% / 71.6% | 83.7% / 63.3% | 83.5% / 68.1% | 1.902 |
| Lookups | 42.4% / 22.9% | 65.6% / 50.9% | 49.2% / 28.6% | 46.9% / 33.2% | 0.882 |
| Windows | 30.5% / 13.0% | 51.5% / 27.4% | 29.8% / 12.7% | 39.5% / 20.5% | 0.065 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.8% | 79.5% | 5.947 | 5.901 | 3.900 | 3.849 |
| Top-K | 36 | 87.0% | 71.0% | 2.346 | 2.360 | 1.651 | 1.656 |
| Grouping | 100 | 87.5% | 71.8% | 4.147 | 4.162 | 3.186 | 3.217 |
| Wide scans | 16 | 81.9% | 66.9% | 1.111 | 1.112 | 0.781 | 0.786 |
| Filters | 40 | 87.0% | 73.2% | 0.675 | 0.675 | 0.496 | 0.495 |
| Distinct | 20 | 87.3% | 72.3% | 0.263 | 0.263 | 0.192 | 0.191 |
| Lookups | 36 | 53.9% | 36.9% | 1.719 | 1.733 | 1.468 | 1.495 |
| Sets | 8 | 91.3% | 77.0% | 0.191 | 0.194 | 0.133 | 0.132 |
| Windows | 4 | 42.8% | 21.6% | 0.087 | 0.087 | 0.086 | 0.086 |
| TPC-H | 88 | 84.4% | 68.1% | 10.194 | 10.182 | 7.698 | 7.814 |
| **Outside TPC-H** | 356 | 85.2% | 69.2% | 16.487 | 16.489 | 11.894 | 11.906 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.8% | 69.9% | 4.582 | 3.355 | 15.548 | 23.461 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`7bff5bbd1316d382509eacba4f249dfeea33b2f8`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-sampled-group-keys/timings.md)
uses its own isolated run.
