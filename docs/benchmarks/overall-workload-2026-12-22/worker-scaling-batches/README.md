# CPU use with a single physical cursor

The [shared reduction workers](../shared-batch-reductions/README.md)
verified all 1,332 answers in 72 sessions. Relative to the
[previous check](../worker-scaling-sets/README.md) CPU use rose
from 82.1% to **83.0%** at four workers and from 64.5% to **65.7%**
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
| Parquet | 0.999 | 81.8% | 83.4% | 65.7% | 68.9% | 61 | 9 |
| Direct Vortex | 1.058 | 88.0% | 88.4% | 71.3% | 71.5% | 72 | 11 |
| ORC | 0.999 | 74.6% | 75.9% | 53.4% | 54.8% | 12 | 2 |
| Arrow IPC | 0.999 | 83.1% | 83.2% | 68.0% | 68.3% | 60 | 7 |
| **All inputs** | 1.015 | 82.1% | 83.0% | 64.5% | 65.7% | 205 | 29 |

Including setup once per session gave 81.8% and 64.2%. During
`collect()` the figures were 85.3% and 68.7%. All 444 single-worker
requests reported one source and one operator worker. Auxiliary threads
also contribute process CPU. At one worker direct Vortex used 21.003 CPU
seconds over 19.846 elapsed seconds.

## Cost and scaling

Automatic finished 402 of 444 calls sooner than four workers.
Elapsed time fell by 26.2% and CPU cost rose by 46.2%. The 42 slower
calls also used more CPU and added 0.093 s. Of those, 32 were outside
TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.997 | 6.405 | 4.716 | 21.359 | 32.474 | 2.50× | 3.39× | 9 |
| Direct Vortex | 19.846 | 11.346 | 8.250 | 40.117 | 58.986 | 1.75× | 2.41× | 13 |
| ORC | 21.556 | 9.244 | 6.869 | 28.070 | 37.660 | 2.33× | 3.14× | 12 |
| Arrow IPC | 14.160 | 6.169 | 4.654 | 20.530 | 31.795 | 2.30× | 3.04× | 8 |
| **All inputs** | 71.559 | 33.164 | 24.488 | 110.075 | 160.915 | 2.16× | 2.92× | 42 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. It
cannot identify a cause or predict a speedup. The reported operator
count is a peak. The input reader and operator can use different grants.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 399 | 3.957 | 327 | 4.861 |
| Collection, intermediate count | 4 | 0.128 | 76 | 1.583 |
| Collection, one worker | 41 | 0.600 | 41 | 0.815 |
| Declaration and export | 444 | 0.959 | 444 | 1.138 |
| **Whole calls** | **444** | **5.645** | **444** | **8.397** |

Across the eight Parquet and ORC calls for Q03, Q05, Q10 and Q13,
utilization rose from 57.2% to 74.1% at four workers and from 32.2%
to 48.9% on automatic. The four-worker total fell from 1.127 to
0.892 s. Automatic fell from 0.981 to 0.694 s. Process CPU increased
from 2.577 to 2.642 s and from 3.162 to 3.393 s, respectively.

The 327 calls reaching ten operator workers averaged 7.43 active cores
during collection. TPC-H contributed 3.135 s of their unused capacity.
The four Q18 collections still averaged 2.00 cores at four and 3.00
on automatic. Check finalizing groups, filtering them and handing the
selected results to the next operator after a parallel reduction.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 90.7% | 77.1% | 7.643 | 7.752 | 5.029 | 5.045 |
| Top-K | 36 | 91.9% | 78.4% | 3.361 | 3.364 | 2.502 | 2.489 |
| Grouping | 100 | 88.0% | 73.1% | 5.249 | 5.263 | 3.894 | 3.906 |
| Wide scans | 16 | 88.0% | 77.3% | 2.030 | 2.044 | 1.300 | 1.272 |
| Filters | 40 | 90.3% | 60.3% | 0.681 | 0.684 | 0.546 | 0.540 |
| Distinct | 20 | 75.3% | 50.7% | 0.723 | 0.723 | 0.593 | 0.592 |
| Lookups | 36 | 50.6% | 32.1% | 1.687 | 1.687 | 1.484 | 1.484 |
| Sets | 8 | 87.4% | 75.5% | 0.217 | 0.218 | 0.151 | 0.148 |
| Windows | 4 | 26.9% | 11.7% | 0.222 | 0.219 | 0.219 | 0.219 |
| TPC-H | 88 | 77.6% | 58.8% | 11.443 | 11.210 | 9.134 | 8.793 |
| **Outside TPC-H** | 356 | 85.7% | 69.6% | 21.812 | 21.954 | 15.719 | 15.695 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 82.9% | 68.4% | 5.552 | 4.099 | 18.411 | 28.048 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`69bd00e99bf48d3a841d4c521e43c01a12315e15`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-batch-reductions/timings.md)
uses its own isolated run.
