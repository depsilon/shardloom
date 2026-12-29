# CPU use after binding decimal arithmetic

The [workflow trial](../shared-bound-decimal-arithmetic/README.md) and the CPU check used
the same build. All 1,332 answers passed across 72 sessions. Compared
with the [retained parent](../worker-scaling-joined-measure-pages/README.md), average CPU use changed
from 84.5% to **84.5%** at four workers and from 68.2% to **68.3%**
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
| Parquet | 0.999 | 84.3% | 84.0% | 68.8% | 69.1% | 64 | 5 |
| Direct Vortex | 1.063 | 88.8% | 88.7% | 74.4% | 74.0% | 67 | 22 |
| ORC | 0.999 | 80.0% | 80.1% | 60.6% | 60.5% | 18 | 3 |
| Arrow IPC | 0.999 | 83.1% | 83.8% | 67.6% | 68.9% | 60 | 6 |
| **All inputs** | 1.018 | 84.5% | 84.5% | 68.2% | 68.3% | 209 | 36 |

Including setup once per session gave 82.8% and 66.2%. During `collect()`
the figures were 87.8% and 72.7%. All 444 single-worker calls reported one
source and one operator worker. The process clock includes auxiliary
threads. At one worker direct Vortex used 17.917 CPU seconds over 16.863
elapsed seconds.

## Cost and scaling

Automatic finished 425 of 444 calls sooner than four workers. Elapsed time
fell by 25.9% and process CPU rose by 49.9%. Of the 19 slower calls, 19
also used more CPU and added 0.020 s. Of those 19, 16 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 12.460 | 5.020 | 3.710 | 16.877 | 25.623 | 2.48× | 3.36× | 7 |
| Direct Vortex | 16.863 | 8.584 | 6.280 | 30.441 | 46.470 | 1.96× | 2.69× | 2 |
| ORC | 17.242 | 6.882 | 5.080 | 22.054 | 30.735 | 2.51× | 3.39× | 4 |
| Arrow IPC | 9.940 | 4.400 | 3.381 | 14.742 | 23.285 | 2.26× | 2.94× | 6 |
| **All inputs** | 56.504 | 24.886 | 18.451 | 84.113 | 126.112 | 2.27× | 3.06× | 19 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.594 | 403 | 4.032 |
| Collection, intermediate count | 2 | 0.010 | 17 | 0.369 |
| Collection, one worker | 24 | 0.282 | 24 | 0.290 |
| Declaration and export | 444 | 0.972 | 444 | 1.149 |
| **Whole calls** | **444** | **3.858** | **444** | **5.840** |

## What changed for TPC-H

For the same 88 TPC-H calls, utilization moved from 84.2% to 84.3%
at four workers and from 67.9% to 67.8% on automatic. Q01 used
71.8% on automatic through Arrow return and 87.7% within collection.
The first request has a different cost profile from later calls.

| TPC-H work across inputs | Four workers | Automatic ten |
| --- | ---: | ---: |
| Q02 | 38.3% | 18.2% |
| Q04 | 62.9% | 39.1% |
| Q16 | 51.6% | 30.1% |
| Q22 | 43.5% | 22.3% |

For Q04, automatic utilization ranged from 17.7% on direct Vortex
to 74.0% on Arrow IPC. The four automatic calls each reported ten
operator workers. Check whether the build and the probe both reached
the shared workers. A maximum worker count cannot establish that.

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
| Joins | 90.6% / 76.9% | 99.9% / 90.0% | 80.1% / 58.9% | 93.7% / 84.4% | 0.413 |
| Sets | 92.6% / 81.5% | 97.3% / 82.8% | 83.3% / 67.1% | 87.9% / 67.6% | 0.021 |
| Distinct | 89.8% / 76.6% | 88.1% / 80.5% | 86.2% / 60.7% | 85.1% / 65.2% | 0.039 |
| Grouping | 91.7% / 76.1% | 90.4% / 79.4% | 81.0% / 60.7% | 90.6% / 75.4% | 0.580 |
| Filters | 92.7% / 77.8% | 88.3% / 81.1% | 78.1% / 57.5% | 89.0% / 77.3% | 0.088 |
| Top-K | 85.9% / 71.0% | 87.6% / 68.1% | 82.8% / 66.5% | 90.7% / 77.2% | 0.338 |
| Wide scans | 86.6% / 74.3% | 24.6% / 9.8% | 86.9% / 78.6% | 77.7% / 58.3% | 0.193 |
| TPC-H | 81.6% / 67.9% | 87.2% / 71.2% | 83.5% / 63.3% | 83.2% / 67.7% | 1.837 |
| Lookups | 42.2% / 22.3% | 65.5% / 50.8% | 49.2% / 28.9% | 46.7% / 32.6% | 0.865 |
| Windows | 30.5% / 13.1% | 50.8% / 27.4% | 29.9% / 12.7% | 39.3% / 20.1% | 0.065 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.7% | 78.9% | 5.035 | 5.074 | 3.357 | 3.353 |
| Top-K | 36 | 85.9% | 69.3% | 2.049 | 2.056 | 1.457 | 1.467 |
| Grouping | 100 | 88.0% | 72.7% | 3.866 | 3.883 | 3.044 | 3.024 |
| Wide scans | 16 | 81.5% | 67.7% | 1.113 | 1.114 | 0.784 | 0.780 |
| Filters | 40 | 86.8% | 73.9% | 0.676 | 0.677 | 0.491 | 0.493 |
| Distinct | 20 | 87.6% | 72.0% | 0.260 | 0.264 | 0.194 | 0.193 |
| Lookups | 36 | 53.8% | 36.7% | 1.725 | 1.728 | 1.469 | 1.462 |
| Sets | 8 | 90.9% | 75.6% | 0.192 | 0.191 | 0.132 | 0.132 |
| Windows | 4 | 42.3% | 21.6% | 0.088 | 0.086 | 0.087 | 0.086 |
| TPC-H | 88 | 84.3% | 67.8% | 10.158 | 9.813 | 7.770 | 7.461 |
| **Outside TPC-H** | 356 | 84.6% | 68.7% | 15.005 | 15.073 | 11.014 | 10.990 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.1% | 69.1% | 4.335 | 3.213 | 14.586 | 22.203 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`dc9cd4d932b71cdb0fd61f9daddc01011edc82ab`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-bound-decimal-arithmetic/timings.md)
uses its own isolated run.
