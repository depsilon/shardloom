# Worker use with exact intervals for small joins

The [workflow trial](../shared-small-join-intervals/README.md) and the CPU check used
the same build. All 1,332 answers passed across 72 sessions. Compared
with the [retained parent](../worker-scaling-sampled-group-keys/README.md), average CPU use changed
from 84.9% to **84.7%** at four workers and from 68.8% to **68.5%**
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
| Parquet | 0.999 | 84.9% | 84.4% | 70.0% | 69.5% | 63 | 4 |
| Direct Vortex | 1.058 | 88.8% | 88.6% | 74.2% | 73.8% | 63 | 18 |
| ORC | 0.999 | 80.3% | 80.5% | 60.6% | 60.6% | 16 | 5 |
| Arrow IPC | 0.998 | 84.9% | 84.3% | 69.9% | 69.6% | 62 | 7 |
| **All inputs** | 1.016 | 84.9% | 84.7% | 68.8% | 68.5% | 204 | 34 |

Including setup once per session gave 83.1% and 66.4%. During `collect()`
the figures were 87.8% and 72.7%. All 444 single-worker calls reported one
source and one operator worker. The process clock includes auxiliary
threads. At one worker direct Vortex used 18.587 CPU seconds over 17.575
elapsed seconds.

## Cost and scaling

Automatic finished 414 of 444 calls sooner than four workers. Elapsed time
fell by 26.4% and process CPU rose by 48.7%. Of the 30 slower calls, 30
also used more CPU and added 0.025 s. Of those 30, 25 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 13.165 | 5.216 | 3.816 | 17.599 | 26.520 | 2.52× | 3.45× | 9 |
| Direct Vortex | 17.575 | 8.680 | 6.337 | 30.764 | 46.795 | 2.02× | 2.77× | 5 |
| ORC | 18.504 | 7.292 | 5.358 | 23.491 | 32.491 | 2.54× | 3.45× | 9 |
| Arrow IPC | 11.317 | 4.857 | 3.650 | 16.385 | 25.389 | 2.33× | 3.10× | 7 |
| **All inputs** | 60.560 | 26.045 | 19.161 | 88.238 | 131.195 | 2.33× | 3.16× | 30 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.727 | 403 | 4.193 |
| Collection, intermediate count | 2 | 0.010 | 17 | 0.394 |
| Collection, one worker | 24 | 0.290 | 24 | 0.303 |
| Declaration and export | 444 | 0.959 | 444 | 1.151 |
| **Whole calls** | **444** | **3.986** | **444** | **6.042** |

The three small-build cases improved at one, four and automatic.
For the other 60 size and fanout controls, process CPU inside
`collect()` rose from 5.738 s to 6.145 s at one worker, 8.659 s to
8.945 s at four and 12.285 s to 12.716 s on automatic. Those controls
cover 10,000 through one million build rows. Their worker occupancy
hardly changed. Check the cost of selecting the key representation
on each probe before changing concurrency.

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
| Joins | 91.1% / 77.5% | 100.0% / 90.2% | 80.8% / 59.4% | 94.0% / 84.8% | 0.417 |
| Sets | 92.8% / 77.0% | 96.5% / 82.7% | 82.3% / 68.3% | 88.3% / 65.3% | 0.024 |
| Distinct | 90.7% / 76.2% | 87.9% / 79.9% | 84.9% / 62.2% | 85.8% / 65.7% | 0.038 |
| Grouping | 91.2% / 77.6% | 90.2% / 79.3% | 80.7% / 58.6% | 91.0% / 76.3% | 0.626 |
| Filters | 92.4% / 76.8% | 88.1% / 80.6% | 78.1% / 57.2% | 89.0% / 77.3% | 0.091 |
| Top-K | 85.7% / 72.0% | 87.3% / 67.4% | 84.1% / 69.2% | 92.1% / 79.6% | 0.347 |
| Wide scans | 87.1% / 73.8% | 24.6% / 9.8% | 86.9% / 78.6% | 77.3% / 58.3% | 0.196 |
| TPC-H | 81.9% / 67.8% | 87.0% / 70.9% | 83.7% / 63.3% | 83.0% / 68.0% | 1.902 |
| Lookups | 42.5% / 23.0% | 65.3% / 50.6% | 49.0% / 28.9% | 46.9% / 32.4% | 0.878 |
| Windows | 30.4% / 13.0% | 51.4% / 27.1% | 29.8% / 12.7% | 39.5% / 20.5% | 0.065 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.9% | 79.2% | 5.901 | 5.270 | 3.849 | 3.467 |
| Top-K | 36 | 86.7% | 71.0% | 2.360 | 2.357 | 1.656 | 1.650 |
| Grouping | 100 | 87.8% | 72.4% | 4.162 | 4.140 | 3.217 | 3.191 |
| Wide scans | 16 | 81.6% | 67.5% | 1.112 | 1.106 | 0.786 | 0.783 |
| Filters | 40 | 86.7% | 73.4% | 0.675 | 0.676 | 0.495 | 0.493 |
| Distinct | 20 | 87.5% | 72.2% | 0.263 | 0.263 | 0.191 | 0.191 |
| Lookups | 36 | 53.8% | 36.7% | 1.733 | 1.730 | 1.495 | 1.484 |
| Sets | 8 | 90.5% | 74.4% | 0.194 | 0.194 | 0.132 | 0.136 |
| Windows | 4 | 42.6% | 21.5% | 0.087 | 0.086 | 0.086 | 0.086 |
| TPC-H | 88 | 84.3% | 67.7% | 10.182 | 10.223 | 7.814 | 7.682 |
| **Outside TPC-H** | 356 | 84.9% | 69.0% | 16.489 | 15.822 | 11.906 | 11.479 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.2% | 69.2% | 4.443 | 3.275 | 14.971 | 22.679 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`f8844cea270769fd99519a5d559a5dce406f9f70`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-small-join-intervals/timings.md)
uses its own isolated run.
