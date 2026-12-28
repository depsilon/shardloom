# Shared ordering across workers

The [workflow trial](../shared-order-ranges/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-scalar-demand/README.md), average CPU use
changed from 84.3% to **84.8%** at four workers and from
67.6% to **67.6%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 85.4% | 85.6% | 71.4% | 71.1% | 63 | 5 |
| Direct Vortex | 1.061 | 87.8% | 88.2% | 72.9% | 70.7% | 64 | 14 |
| ORC | 0.999 | 79.5% | 80.4% | 58.8% | 60.6% | 15 | 0 |
| Arrow IPC | 0.998 | 84.9% | 84.7% | 68.2% | 69.1% | 63 | 3 |
| **All inputs** | 1.015 | 84.3% | 84.8% | 67.6% | 67.6% | 205 | 22 |

Including setup once per session gave 83.3% and 65.7%. During
`collect()` the figures were 87.8% and 71.5%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 19.185 CPU
seconds over 18.089 elapsed seconds.

## Cost and scaling

Automatic finished 417 of 444 calls sooner than four workers.
Elapsed time fell by 27.0% and process CPU rose by 45.5%. Of the 27 slower
calls, 26 also used more CPU and added 0.022 s. Of those 26, 21 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.846 | 5.708 | 4.106 | 19.555 | 29.210 | 2.60× | 3.62× | 8 |
| Direct Vortex | 18.089 | 8.974 | 6.646 | 31.652 | 46.973 | 2.02× | 2.72× | 5 |
| ORC | 20.778 | 8.079 | 5.813 | 25.974 | 35.209 | 2.57× | 3.57× | 6 |
| Arrow IPC | 13.365 | 5.497 | 4.051 | 18.633 | 28.003 | 2.43× | 3.30× | 7 |
| **All inputs** | 67.077 | 28.259 | 20.615 | 95.813 | 139.394 | 2.37× | 3.25× | 26 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.991 | 403 | 4.804 |
| Collection, intermediate count | 2 | 0.011 | 17 | 0.408 |
| Collection, one worker | 24 | 0.297 | 24 | 0.301 |
| Declaration and export | 444 | 1.006 | 444 | 1.164 |
| **Whole calls** | **444** | **4.305** | **444** | **6.676** |

The full sort and window checks covered Q16 and latest_per_user on
four inputs. On automatic these eight calls took 298.5 ms, down from
371.4 ms. Caller CPU fell from 343.1 to 249.4 ms while process CPU rose
from 779.1 to 836.9 ms. At four workers they took 304.1 ms instead of
375.7 ms. At one they took 589.0 ms instead of 591.2 ms. Sorting ranges
separately can save elapsed time while consuming more CPU.

The one-worker Vortex control still recorded 1.701 s of process CPU
outside the caller during `collect()`. All 111 calls reported a single
operator worker and a single source worker. The prior control also
averaged 1.06 cores. These clocks include auxiliary threads but do not
identify how much CPU each task used. Preserve the measured excess.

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
| Joins | 92.9% / 80.7% | 99.7% / 88.8% | 81.5% / 61.5% | 94.4% / 83.7% | 0.511 |
| Sets | 92.8% / 79.3% | 96.7% / 82.1% | 82.5% / 68.3% | 87.3% / 65.2% | 0.023 |
| Distinct | 90.4% / 73.3% | 88.1% / 79.5% | 84.5% / 60.2% | 85.0% / 65.8% | 0.041 |
| Grouping | 91.0% / 77.5% | 90.2% / 78.0% | 79.5% / 58.2% | 90.1% / 73.7% | 0.675 |
| Filters | 93.1% / 78.3% | 88.2% / 81.5% | 78.3% / 58.3% | 89.7% / 71.6% | 0.095 |
| Wide scans | 91.9% / 81.1% | 24.6% / 9.8% | 88.4% / 78.5% | 86.8% / 72.6% | 0.204 |
| Top-K | 85.7% / 72.0% | 86.9% / 65.5% | 84.0% / 67.7% | 91.9% / 78.6% | 0.378 |
| TPC-H | 81.9% / 67.6% | 85.6% / 64.1% | 83.3% / 61.7% | 83.3% / 66.2% | 2.228 |
| Lookups | 42.4% / 22.3% | 65.4% / 50.7% | 46.9% / 28.3% | 42.5% / 30.8% | 0.906 |
| Windows | 30.5% / 13.1% | 50.9% / 27.0% | 29.7% / 12.7% | 39.2% / 19.9% | 0.066 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.9% | 79.1% | 6.496 | 6.454 | 4.271 | 4.219 |
| Top-K | 36 | 86.5% | 69.7% | 2.408 | 2.391 | 1.754 | 1.677 |
| Grouping | 100 | 87.2% | 71.2% | 4.226 | 4.206 | 3.268 | 3.239 |
| Wide scans | 16 | 86.8% | 74.0% | 1.823 | 1.811 | 1.180 | 1.152 |
| Filters | 40 | 86.9% | 73.4% | 0.723 | 0.715 | 0.533 | 0.517 |
| Distinct | 20 | 87.2% | 70.9% | 0.266 | 0.264 | 0.199 | 0.193 |
| Lookups | 36 | 51.9% | 36.0% | 1.780 | 1.828 | 1.593 | 1.509 |
| Sets | 8 | 90.4% | 74.8% | 0.195 | 0.192 | 0.143 | 0.134 |
| Windows | 4 | 42.2% | 21.3% | 0.112 | 0.086 | 0.112 | 0.086 |
| TPC-H | 88 | 83.8% | 64.6% | 10.592 | 10.311 | 7.937 | 7.890 |
| **Outside TPC-H** | 356 | 85.3% | 69.5% | 18.031 | 17.948 | 13.054 | 12.726 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 85.8% | 71.3% | 4.933 | 3.554 | 16.921 | 25.354 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`1a0991791800dbb08315d3497f38ebbb536ac231`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-order-ranges/timings.md)
uses its own isolated run.
