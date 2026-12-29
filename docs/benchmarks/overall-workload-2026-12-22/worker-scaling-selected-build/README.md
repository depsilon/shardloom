# Worker use with selected join inputs

The [workflow trial](../shared-selected-build/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-decimal-selection/README.md), average CPU use
changed from 83.0% to **85.0%** at four workers and from
67.0% to **68.6%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 81.5% | 85.5% | 69.0% | 70.5% | 62 | 5 |
| Direct Vortex | 1.057 | 87.8% | 88.2% | 72.5% | 72.7% | 63 | 7 |
| ORC | 0.999 | 80.6% | 80.8% | 60.7% | 61.3% | 19 | 1 |
| Arrow IPC | 0.999 | 80.7% | 85.2% | 65.2% | 70.4% | 64 | 7 |
| **All inputs** | 1.015 | 83.0% | 85.0% | 67.0% | 68.6% | 208 | 20 |

Including setup once per session gave 83.5% and 66.7%. During
`collect()` the figures were 87.9% and 72.5%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 19.367 CPU
seconds over 18.322 elapsed seconds.

## Cost and scaling

Automatic finished 417 of 444 calls sooner than four workers.
Elapsed time fell by 26.3% and process CPU rose by 48.7%. Of the 27 slower
calls, 27 also used more CPU and added 0.028 s. Of those 27, 22 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.864 | 5.774 | 4.188 | 19.755 | 29.504 | 2.57× | 3.55× | 6 |
| Direct Vortex | 18.322 | 9.023 | 6.716 | 31.842 | 48.848 | 2.03× | 2.73× | 3 |
| ORC | 20.233 | 7.970 | 5.814 | 25.772 | 35.615 | 2.54× | 3.48× | 9 |
| Arrow IPC | 13.085 | 5.391 | 4.044 | 18.379 | 28.456 | 2.43× | 3.24× | 9 |
| **All inputs** | 66.505 | 28.159 | 20.761 | 95.749 | 142.423 | 2.36× | 3.20× | 27 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.935 | 403 | 4.658 |
| Collection, intermediate count | 2 | 0.011 | 17 | 0.405 |
| Collection, one worker | 24 | 0.295 | 24 | 0.302 |
| Declaration and export | 444 | 0.981 | 444 | 1.154 |
| **Whole calls** | **444** | **4.221** | **444** | **6.519** |

Across the 12 Q03, Q05 and Q10 calls the new build indexed fewer
keys on independent controls, but took 1.378 s on automatic compared
with 1.273 s for the parent. Their process CPU rose from 6.984 to
8.296 s. On direct Vortex Q03 alone, collection used 1.442 CPU s,
up from 0.651 s. Q10 used 0.829 CPU s, down from 1.134 s.
A gain on all 444 calls does not establish a gain on these three shapes.
Investigate the cost of selecting and retaining projected payloads.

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
| Joins | 92.8% / 79.7% | 99.8% / 88.3% | 81.6% / 60.2% | 94.6% / 86.8% | 0.525 |
| Sets | 92.8% / 79.4% | 97.0% / 80.6% | 81.9% / 65.6% | 88.9% / 70.0% | 0.024 |
| Distinct | 89.7% / 75.4% | 88.5% / 77.2% | 85.7% / 61.9% | 84.7% / 66.5% | 0.041 |
| Grouping | 90.9% / 76.6% | 90.3% / 79.0% | 79.7% / 58.8% | 90.5% / 74.4% | 0.658 |
| Filters | 91.9% / 76.6% | 87.7% / 79.5% | 78.1% / 59.2% | 90.2% / 77.5% | 0.097 |
| Top-K | 85.6% / 71.7% | 86.2% / 66.8% | 84.1% / 69.5% | 92.2% / 78.6% | 0.354 |
| Wide scans | 91.6% / 78.2% | 24.6% / 9.8% | 87.7% / 80.3% | 85.9% / 74.5% | 0.204 |
| TPC-H | 82.0% / 67.2% | 85.9% / 69.1% | 83.7% / 63.1% | 83.1% / 66.4% | 2.072 |
| Lookups | 42.1% / 22.8% | 64.6% / 50.0% | 49.2% / 28.3% | 46.8% / 32.9% | 0.898 |
| Windows | 30.2% / 13.1% | 51.1% / 27.8% | 29.9% / 12.7% | 39.1% / 20.9% | 0.065 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.1% | 78.9% | 7.008 | 6.415 | 4.338 | 4.254 |
| Top-K | 36 | 86.5% | 70.8% | 2.553 | 2.366 | 1.724 | 1.660 |
| Grouping | 100 | 87.3% | 71.7% | 4.333 | 4.180 | 3.305 | 3.238 |
| Wide scans | 16 | 86.2% | 74.3% | 1.868 | 1.801 | 1.217 | 1.168 |
| Filters | 40 | 86.5% | 73.4% | 0.749 | 0.719 | 0.533 | 0.523 |
| Distinct | 20 | 87.5% | 71.2% | 0.269 | 0.265 | 0.202 | 0.194 |
| Lookups | 36 | 53.4% | 36.4% | 1.876 | 1.746 | 1.613 | 1.507 |
| Sets | 8 | 90.7% | 74.4% | 0.202 | 0.195 | 0.141 | 0.137 |
| Windows | 4 | 42.3% | 21.9% | 0.090 | 0.088 | 0.088 | 0.086 |
| TPC-H | 88 | 84.0% | 66.7% | 10.841 | 10.383 | 8.030 | 7.995 |
| **Outside TPC-H** | 356 | 85.6% | 69.8% | 18.947 | 17.776 | 13.162 | 12.766 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 85.6% | 70.5% | 4.990 | 3.623 | 17.082 | 25.554 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`fe04570e6b46c542c43cb1f2a04a8ebde71262e9`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-selected-build/timings.md)
uses its own isolated run.
