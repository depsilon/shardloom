# CPU use with a shared ordering bound

The [workflow trial](../shared-ranking-cutoff/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-claims/README.md), average CPU use
changed from 84.1% to **83.8%** at four workers and from
67.7% to **65.7%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.6% | 84.5% | 69.9% | 69.7% | 61 | 6 |
| Direct Vortex | 1.053 | 89.3% | 88.9% | 73.1% | 71.5% | 69 | 2 |
| ORC | 0.999 | 77.1% | 76.8% | 57.2% | 56.2% | 12 | 3 |
| Arrow IPC | 0.999 | 84.5% | 84.1% | 71.1% | 65.2% | 65 | 3 |
| **All inputs** | 1.014 | 84.1% | 83.8% | 67.7% | 65.7% | 207 | 14 |

Including setup once per session gave 82.6% and 64.1%. During
`collect()` the figures were 86.2% and 68.8%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 21.047 CPU
seconds over 19.985 elapsed seconds.

## Cost and scaling

Automatic finished 401 of 444 calls sooner than four workers.
Elapsed time fell by 26.1% and process CPU rose by 44.8%. Of the 43 slower
calls, 41 also used more CPU and added 0.103 s. Of those 41, 32 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 16.040 | 6.406 | 4.720 | 21.652 | 32.904 | 2.50× | 3.40× | 10 |
| Direct Vortex | 19.985 | 11.154 | 8.094 | 39.676 | 57.849 | 1.79× | 2.47× | 13 |
| ORC | 21.554 | 9.135 | 6.652 | 28.077 | 37.380 | 2.36× | 3.24× | 9 |
| Arrow IPC | 14.725 | 6.108 | 4.761 | 20.545 | 31.021 | 2.41× | 3.09× | 9 |
| **All inputs** | 72.304 | 32.802 | 24.226 | 109.950 | 159.154 | 2.20× | 2.98× | 41 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 404 | 3.845 | 332 | 5.016 |
| Collection, intermediate count | 6 | 0.156 | 78 | 1.637 |
| Collection, one worker | 34 | 0.338 | 34 | 0.508 |
| Declaration and export | 444 | 0.975 | 444 | 1.149 |
| **Whole calls** | **444** | **5.315** | **444** | **8.311** |

Across all 36 Top-K calls, SQL through Arrow fell from 3.775 s to
3.117 s at four workers and from 2.653 s to 2.133 s on automatic.
Across all 444 calls, four workers used 1.837 s less process CPU and
finished 0.428 s sooner. On automatic, process CPU fell by 4.795 s
while elapsed time rose by 19 ms. Reducing work can reduce measured
utilization even when a query finishes sooner.

## Distance from 90 percent

At unchanged CPU cost, the elapsed time at 90% utilization would be
total process CPU divided by 0.9 times the worker count. Subtracting
that value from measured elapsed time gives the following differences.
They describe the scale of the gap. They are not predicted speedups.

| Input | Four workers, seconds | Automatic ten, seconds |
| --- | ---: | ---: |
| Parquet | 0.392 | 1.064 |
| Direct Vortex | 0.132 | 1.666 |
| ORC | 1.336 | 2.498 |
| IPC | 0.401 | 1.314 |
| **All inputs** | **2.260** | **6.542** |

On automatic, 86.2% of unused capacity was in `collect()`, 11.9% in
Arrow export and 1.9% in declaration. TPC-H contributed 2.850 s of
the 6.542 s difference, lookups 1.001 s, grouping 0.780 s and joins
0.724 s. The family and input splits describe the same calls.

The [full worker trace](../worker-entire-study/README.md) measures the
parent. Its intervals distinguish idle workers inside admitted stages
from work outside them. Check whether workers that finish a range
can accept part of another reader's remaining work. Track CPU cost and
completion time alongside the percentage.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 90.7% | 77.3% | 7.799 | 7.859 | 5.043 | 5.121 |
| Top-K | 36 | 90.4% | 75.3% | 3.775 | 3.117 | 2.653 | 2.133 |
| Grouping | 100 | 87.9% | 72.3% | 5.299 | 5.316 | 3.913 | 3.976 |
| Wide scans | 16 | 88.2% | 71.5% | 2.033 | 2.052 | 1.258 | 1.386 |
| Filters | 40 | 90.0% | 60.4% | 0.689 | 0.692 | 0.542 | 0.545 |
| Distinct | 20 | 75.3% | 51.1% | 0.726 | 0.726 | 0.595 | 0.599 |
| Lookups | 36 | 50.1% | 30.8% | 1.695 | 1.690 | 1.477 | 1.522 |
| Sets | 8 | 89.1% | 75.3% | 0.217 | 0.216 | 0.149 | 0.150 |
| Windows | 4 | 31.3% | 14.8% | 0.111 | 0.111 | 0.112 | 0.111 |
| TPC-H | 88 | 80.0% | 60.5% | 10.887 | 11.023 | 8.464 | 8.683 |
| **Outside TPC-H** | 356 | 85.7% | 68.6% | 22.343 | 21.779 | 15.743 | 15.544 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.2% | 69.5% | 5.545 | 4.096 | 18.682 | 28.474 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`1556a0893bfa8f460200a3a0ce4e83753a0495cf`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-ranking-cutoff/timings.md)
uses its own isolated run.
