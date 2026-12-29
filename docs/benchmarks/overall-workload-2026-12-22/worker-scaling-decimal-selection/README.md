# Worker scaling with selected decimal values

The [workflow trial](../shared-decimal-selection/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-order-ranges/README.md), average CPU use
changed from 84.8% to **83.0%** at four workers and from
67.6% to **67.0%** on automatic. The 90% goal remains open.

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
| Parquet | 0.998 | 85.6% | 81.5% | 71.1% | 69.0% | 51 | 1 |
| Direct Vortex | 1.060 | 88.2% | 87.8% | 70.7% | 72.5% | 63 | 8 |
| ORC | 0.999 | 80.4% | 80.6% | 60.6% | 60.7% | 16 | 0 |
| Arrow IPC | 0.997 | 84.7% | 80.7% | 69.1% | 65.2% | 54 | 0 |
| **All inputs** | 1.015 | 84.8% | 83.0% | 67.6% | 67.0% | 184 | 9 |

Including setup once per session gave 81.7% and 65.1%. During
`collect()` the figures were 85.8% and 70.8%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 19.758 CPU
seconds over 18.643 elapsed seconds.

## Cost and scaling

Automatic finished 423 of 444 calls sooner than four workers.
Elapsed time fell by 28.9% and process CPU rose by 43.5%. Of the 21 slower
calls, 21 also used more CPU and added 0.023 s. Of those 21, 20 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.093 | 6.482 | 4.269 | 21.132 | 29.433 | 2.33× | 3.54× | 6 |
| Direct Vortex | 18.643 | 9.304 | 6.712 | 32.667 | 48.648 | 2.00× | 2.78× | 5 |
| ORC | 20.750 | 8.133 | 5.866 | 26.209 | 35.605 | 2.55× | 3.54× | 7 |
| Arrow IPC | 13.526 | 5.869 | 4.345 | 18.943 | 28.335 | 2.30× | 3.11× | 3 |
| **All inputs** | 68.012 | 29.787 | 21.192 | 98.952 | 142.020 | 2.28× | 3.21× | 21 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 3.713 | 403 | 5.058 |
| Collection, intermediate count | 2 | 0.011 | 17 | 0.418 |
| Collection, one worker | 24 | 0.312 | 24 | 0.318 |
| Declaration and export | 444 | 1.013 | 444 | 1.196 |
| **Whole calls** | **444** | **5.049** | **444** | **6.990** |

Across all inputs, automatic completed 423 of 444 calls sooner than
four workers. The 21 slower calls also used more CPU. Twenty were
outside TPC-H. The largest aggregate shortfalls were TPC-H, lookups,
grouping, joins and Top-K. On the six multi-stage joins Q03, Q05, Q10,
Q12, Q13 and Q22, elapsed time increased from 1.867 to 1.879 s at
automatic. These are complete calls. Their totals do not measure the
cost of converting a decimal.

The fix prevents a native filter from narrowing a hidden coefficient.
It is required for correct results. Neither these observations nor
the scored pass establish a speedup. Source position mapping and
retained payload copying remain separate questions.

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
| Sets | 91.0% / 75.7% | 96.8% / 80.9% | 83.4% / 69.6% | 87.8% / 61.3% | 0.026 |
| Joins | 78.4% / 77.5% | 99.3% / 88.8% | 81.3% / 61.7% | 92.8% / 82.0% | 0.564 |
| Distinct | 89.6% / 72.3% | 88.0% / 77.7% | 85.8% / 59.9% | 85.2% / 60.7% | 0.047 |
| Grouping | 89.4% / 76.0% | 90.1% / 78.4% | 79.5% / 57.7% | 88.9% / 73.3% | 0.703 |
| Filters | 90.1% / 74.4% | 88.1% / 80.1% | 78.6% / 58.0% | 89.6% / 73.5% | 0.104 |
| Wide scans | 90.8% / 76.4% | 24.6% / 9.8% | 88.2% / 79.4% | 83.2% / 64.2% | 0.260 |
| Top-K | 84.7% / 70.7% | 86.6% / 66.3% | 83.7% / 68.2% | 79.4% / 75.5% | 0.394 |
| TPC-H | 81.4% / 65.5% | 85.2% / 68.4% | 83.2% / 61.9% | 78.8% / 61.7% | 2.246 |
| Lookups | 41.9% / 22.6% | 64.9% / 49.5% | 48.8% / 28.3% | 39.4% / 26.1% | 1.000 |
| Windows | 30.4% / 13.1% | 51.9% / 27.3% | 29.9% / 12.7% | 39.0% / 21.1% | 0.067 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 88.8% | 78.3% | 6.454 | 7.008 | 4.219 | 4.338 |
| Top-K | 36 | 83.5% | 69.4% | 2.391 | 2.553 | 1.677 | 1.724 |
| Grouping | 100 | 86.6% | 70.9% | 4.206 | 4.333 | 3.239 | 3.305 |
| Wide scans | 16 | 85.6% | 70.8% | 1.811 | 1.868 | 1.152 | 1.217 |
| Filters | 40 | 86.4% | 72.4% | 0.715 | 0.749 | 0.517 | 0.533 |
| Distinct | 20 | 87.4% | 69.1% | 0.264 | 0.269 | 0.193 | 0.202 |
| Lookups | 36 | 51.2% | 34.2% | 1.828 | 1.876 | 1.509 | 1.613 |
| Sets | 8 | 90.3% | 73.1% | 0.192 | 0.202 | 0.134 | 0.141 |
| Windows | 4 | 42.9% | 21.7% | 0.086 | 0.090 | 0.086 | 0.088 |
| TPC-H | 88 | 82.7% | 64.8% | 10.311 | 10.841 | 7.890 | 8.030 |
| **Outside TPC-H** | 356 | 83.3% | 68.4% | 17.948 | 18.947 | 12.726 | 13.162 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 81.2% | 68.9% | 5.646 | 3.702 | 18.329 | 25.488 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`f95301815fa54473f81c5dda50b5ea9bc893826e`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-decimal-selection/timings.md)
uses its own isolated run.
