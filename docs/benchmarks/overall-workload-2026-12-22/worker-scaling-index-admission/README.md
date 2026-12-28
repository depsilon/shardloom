# Worker scaling with complete ordered join indexes

The [workflow trial](../shared-index-admission/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-row-extents/README.md), average CPU use
changed from 85.5% to **85.6%** at four workers and from
69.1% to **69.0%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.5% | 84.6% | 70.3% | 70.0% | 62 | 7 |
| Direct Vortex | 1.061 | 90.4% | 90.5% | 74.1% | 74.1% | 77 | 38 |
| ORC | 0.999 | 80.3% | 80.4% | 60.8% | 61.0% | 17 | 3 |
| Arrow IPC | 0.999 | 84.8% | 85.0% | 70.7% | 70.1% | 62 | 8 |
| **All inputs** | 1.017 | 85.5% | 85.6% | 69.1% | 69.0% | 218 | 56 |

Including setup once per session gave 84.2% and 67.1%. During
`collect()` the figures were 88.4% and 72.7%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 20.162 CPU
seconds over 18.999 elapsed seconds.

## Cost and scaling

Automatic finished 416 of 444 calls sooner than four workers.
Elapsed time fell by 27.5% and process CPU rose by 45.9%. Of the 28 slower
calls, 27 also used more CPU and added 0.030 s. Of those 27, 22 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.811 | 5.834 | 4.240 | 19.747 | 29.688 | 2.54× | 3.49× | 5 |
| Direct Vortex | 18.999 | 10.543 | 7.546 | 38.168 | 55.923 | 1.80× | 2.52× | 8 |
| ORC | 20.321 | 8.121 | 5.899 | 26.133 | 35.955 | 2.50× | 3.44× | 5 |
| Arrow IPC | 12.954 | 5.446 | 4.011 | 18.510 | 28.112 | 2.38× | 3.23× | 9 |
| **All inputs** | 67.084 | 29.944 | 21.695 | 102.557 | 149.677 | 2.24× | 3.09× | 27 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 406 | 2.894 | 391 | 4.565 |
| Collection, intermediate count | 4 | 0.103 | 19 | 0.517 |
| Collection, one worker | 34 | 0.335 | 34 | 0.493 |
| Declaration and export | 444 | 0.972 | 444 | 1.152 |
| **Whole calls** | **444** | **4.304** | **444** | **6.728** |

A peak count alone misses the shortfall. At automatic ten, 404 of 444
calls used multiple source and operator workers. Those calls account
for 3.362 s of the 3.926 s shortfall inside `collect()` at constant CPU
cost. The full 5.064 s also includes declaration and Arrow export. A
reader can finish before its consumer and leave the rest of a stage
on the caller. Use a separate trace to measure where this occurs.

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
| Distinct | 89.6% / 77.6% | 106.8% / 86.6% | 85.4% / 62.2% | 84.6% / 62.8% | 0.035 |
| Joins | 92.6% / 80.9% | 100.4% / 90.8% | 81.6% / 60.3% | 95.0% / 86.2% | 0.467 |
| Top-K | 85.9% / 72.3% | 100.2% / 86.1% | 85.1% / 70.6% | 91.8% / 79.7% | 0.268 |
| Sets | 92.7% / 82.1% | 96.6% / 85.1% | 84.4% / 70.2% | 88.1% / 72.1% | 0.018 |
| Filters | 93.1% / 78.7% | 99.8% / 51.0% | 78.4% / 58.2% | 89.2% / 78.3% | 0.170 |
| Grouping | 91.1% / 77.6% | 94.5% / 81.7% | 79.8% / 58.7% | 91.0% / 75.7% | 0.620 |
| Wide scans | 92.0% / 81.7% | 24.6% / 9.8% | 88.7% / 82.1% | 86.3% / 74.0% | 0.174 |
| TPC-H | 79.7% / 64.3% | 83.8% / 67.5% | 81.6% / 60.9% | 81.4% / 64.7% | 2.266 |
| Lookups | 42.3% / 23.2% | 55.7% / 36.3% | 49.5% / 29.1% | 47.4% / 33.1% | 0.951 |
| Windows | 29.8% / 12.9% | 30.1% / 14.2% | 30.0% / 12.7% | 38.6% / 19.9% | 0.095 |

A few percentages exceed 100%. Process CPU includes auxiliary provider
work outside the operator grant. Keep the original denominator and check
that work independently.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 94.2% | 81.1% | 7.280 | 7.268 | 4.698 | 4.722 |
| Top-K | 36 | 91.8% | 78.0% | 3.017 | 3.013 | 2.004 | 2.012 |
| Grouping | 100 | 89.0% | 73.3% | 4.395 | 4.375 | 3.324 | 3.338 |
| Wide scans | 16 | 86.9% | 76.0% | 1.756 | 1.781 | 1.129 | 1.124 |
| Filters | 40 | 91.2% | 61.5% | 0.674 | 0.674 | 0.539 | 0.536 |
| Distinct | 20 | 95.5% | 75.4% | 0.290 | 0.291 | 0.215 | 0.213 |
| Lookups | 36 | 50.3% | 31.8% | 1.690 | 1.691 | 1.476 | 1.469 |
| Sets | 8 | 91.4% | 78.5% | 0.212 | 0.212 | 0.147 | 0.143 |
| Windows | 4 | 31.2% | 14.7% | 0.114 | 0.113 | 0.113 | 0.113 |
| TPC-H | 88 | 81.8% | 64.6% | 10.631 | 10.525 | 8.177 | 8.025 |
| **Outside TPC-H** | 356 | 87.7% | 71.6% | 19.428 | 19.419 | 13.644 | 13.670 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.5% | 69.9% | 5.053 | 3.691 | 17.082 | 25.781 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`22429d7f849dfc9b9b1f393b89badff8e7ff8323`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-index-admission/timings.md)
uses its own isolated run.
