# CPU use with shared range handoffs

The [workflow trial](../shared-range-handoff/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-claims/README.md), average CPU use
changed from 84.1% to **84.4%** at four workers and from
67.7% to **67.5%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.6% | 84.8% | 69.9% | 70.8% | 62 | 10 |
| Direct Vortex | 1.055 | 89.3% | 89.3% | 73.1% | 72.8% | 70 | 9 |
| ORC | 0.999 | 77.1% | 78.0% | 57.2% | 57.0% | 12 | 3 |
| Arrow IPC | 0.999 | 84.5% | 84.6% | 71.1% | 70.2% | 65 | 10 |
| **All inputs** | 1.015 | 84.1% | 84.4% | 67.7% | 67.5% | 209 | 32 |

Including setup once per session gave 83.2% and 65.9%. During
`collect()` the figures were 86.8% and 70.7%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 21.116 CPU
seconds over 20.013 elapsed seconds.

## Cost and scaling

Automatic finished 398 of 444 calls sooner than four workers.
Elapsed time fell by 26.5% and process CPU rose by 46.9%. Of the 46 slower
calls, 46 also used more CPU and added 0.072 s. Of those 46, 35 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 16.066 | 6.343 | 4.679 | 21.522 | 33.139 | 2.53× | 3.43× | 12 |
| Direct Vortex | 20.013 | 11.385 | 8.256 | 40.683 | 60.106 | 1.76× | 2.42× | 10 |
| ORC | 21.541 | 9.249 | 6.841 | 28.869 | 39.018 | 2.33× | 3.15× | 14 |
| Arrow IPC | 14.505 | 6.257 | 4.644 | 21.176 | 32.595 | 2.32× | 3.12× | 10 |
| **All inputs** | 72.124 | 33.234 | 24.420 | 112.250 | 164.858 | 2.17× | 2.95× | 46 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 407 | 3.762 | 391 | 5.658 |
| Collection, intermediate count | 3 | 0.107 | 19 | 0.633 |
| Collection, one worker | 34 | 0.339 | 34 | 0.502 |
| Declaration and export | 444 | 0.964 | 444 | 1.141 |
| **Whole calls** | **444** | **5.171** | **444** | **7.934** |

The reported peak operator count rose on 59 automatic ORC calls.
Across those same calls, average cores changed from 5.637 to 5.639.
Elapsed time rose from 2.334 to 2.392 seconds and process CPU rose
from 13.158 to 13.490 seconds. Counting available tasks alone would
have overstated the improvement.

On Parquet Q02, the number of source workers rose from three to ten
without changing the 672,330 replay rows or the 8,330 detached rows.
Test replay ownership separately from pairing readers with reducers.
The [complete parent trace](../worker-entire-study/README.md) separates
unused capacity inside and outside the parallel stages.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 91.2% | 78.4% | 7.799 | 7.722 | 5.043 | 5.011 |
| Top-K | 36 | 92.5% | 79.3% | 3.775 | 3.775 | 2.653 | 2.673 |
| Grouping | 100 | 87.5% | 72.1% | 5.299 | 5.362 | 3.913 | 3.997 |
| Wide scans | 16 | 88.4% | 77.0% | 2.033 | 2.037 | 1.258 | 1.285 |
| Filters | 40 | 89.6% | 59.7% | 0.689 | 0.692 | 0.542 | 0.547 |
| Distinct | 20 | 75.3% | 50.7% | 0.726 | 0.727 | 0.595 | 0.601 |
| Lookups | 36 | 50.8% | 31.4% | 1.695 | 1.698 | 1.477 | 1.507 |
| Sets | 8 | 87.6% | 73.0% | 0.217 | 0.219 | 0.149 | 0.152 |
| Windows | 4 | 31.4% | 14.7% | 0.111 | 0.111 | 0.112 | 0.111 |
| TPC-H | 88 | 80.6% | 62.5% | 10.887 | 10.890 | 8.464 | 8.535 |
| **Outside TPC-H** | 356 | 86.3% | 70.2% | 22.343 | 22.343 | 15.743 | 15.885 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.7% | 70.7% | 5.488 | 4.069 | 18.582 | 28.765 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`9818a40e7b70420ae9f82696a45c0ddf1aaffed3`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-range-handoff/timings.md)
uses its own isolated run.
