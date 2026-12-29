# CPU use with shared signed membership

The [workflow trial](../shared-ordered-witness-marks/README.md) and the CPU check used
the same build. All 1,332 answers passed across 72 sessions. Compared
with the [retained parent](../worker-scaling-bound-decimal-arithmetic/README.md), average CPU use changed
from 84.5% to **84.9%** at four workers and from 68.3% to **69.0%**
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
| Parquet | 0.999 | 84.0% | 84.4% | 69.1% | 69.2% | 65 | 6 |
| Direct Vortex | 1.062 | 88.7% | 89.6% | 74.0% | 75.8% | 67 | 23 |
| ORC | 0.999 | 80.1% | 80.1% | 60.5% | 60.5% | 17 | 3 |
| Arrow IPC | 0.999 | 83.8% | 83.9% | 68.9% | 69.2% | 65 | 8 |
| **All inputs** | 1.018 | 84.5% | 84.9% | 68.3% | 69.0% | 214 | 40 |

Including setup once per session gave 83.2% and 66.8%. During `collect()`
the figures were 88.2% and 73.5%. All 444 single-worker calls reported one
source and one operator worker. The process clock includes auxiliary
threads. At one worker direct Vortex used 18.030 CPU seconds over 16.970
elapsed seconds.

## Cost and scaling

Automatic finished 418 of 444 calls sooner than four workers. Elapsed time
fell by 26.1% and process CPU rose by 50.2%. Of the 26 slower calls, 26
also used more CPU and added 0.021 s. Of those 26, 21 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 12.346 | 5.010 | 3.683 | 16.913 | 25.494 | 2.46× | 3.35× | 7 |
| Direct Vortex | 16.970 | 8.468 | 6.179 | 30.343 | 46.828 | 2.00× | 2.75× | 2 |
| ORC | 17.446 | 6.873 | 5.060 | 22.017 | 30.624 | 2.54× | 3.45× | 10 |
| Arrow IPC | 9.954 | 4.382 | 3.352 | 14.702 | 23.184 | 2.27× | 2.97× | 7 |
| **All inputs** | 56.717 | 24.734 | 18.275 | 83.976 | 126.129 | 2.29× | 3.10× | 26 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.486 | 403 | 3.855 |
| Collection, intermediate count | 2 | 0.010 | 17 | 0.366 |
| Collection, one worker | 24 | 0.282 | 24 | 0.290 |
| Declaration and export | 444 | 0.962 | 444 | 1.150 |
| **Whole calls** | **444** | **3.740** | **444** | **5.662** |

## Shared join observations

Q04 improved on all four inputs in the [separate engine comparison](../shared-ordered-witness-marks/README.md).
A small probe can no longer force a much larger, eligible build into
one worker. A maximum worker count alone cannot show utilization of
an individual stage. See the workload tables below.

This is the last study before the December 29 pause in worker
measurements. Continue testing answers and ordinary workflow timing.
Resume scaling measurements only on explicit request.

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
| Joins | 90.9% / 76.4% | 99.9% / 89.6% | 79.8% / 59.3% | 93.8% / 86.1% | 0.405 |
| Sets | 92.9% / 79.9% | 96.7% / 82.9% | 82.1% / 67.5% | 88.2% / 65.9% | 0.022 |
| Distinct | 90.1% / 76.0% | 87.5% / 80.1% | 85.8% / 62.2% | 85.2% / 67.2% | 0.037 |
| Grouping | 91.8% / 78.2% | 90.1% / 80.0% | 80.9% / 60.3% | 90.5% / 75.7% | 0.561 |
| Filters | 92.9% / 77.2% | 88.2% / 81.1% | 78.1% / 58.1% | 89.0% / 79.4% | 0.086 |
| Top-K | 86.2% / 72.4% | 87.3% / 68.4% | 82.7% / 66.2% | 90.4% / 77.0% | 0.335 |
| Wide scans | 87.3% / 73.9% | 24.6% / 9.8% | 86.6% / 78.6% | 76.2% / 58.7% | 0.193 |
| TPC-H | 82.1% / 67.5% | 89.8% / 75.4% | 83.7% / 63.4% | 83.5% / 67.8% | 1.692 |
| Lookups | 42.4% / 22.7% | 65.3% / 50.9% | 49.1% / 29.0% | 46.8% / 32.4% | 0.864 |
| Windows | 30.4% / 13.1% | 51.5% / 27.5% | 29.9% / 12.7% | 38.8% / 19.9% | 0.065 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.7% | 79.1% | 5.074 | 5.064 | 3.353 | 3.342 |
| Top-K | 36 | 85.8% | 69.5% | 2.056 | 2.053 | 1.467 | 1.466 |
| Grouping | 100 | 87.9% | 73.3% | 3.883 | 3.896 | 3.024 | 3.018 |
| Wide scans | 16 | 81.4% | 67.6% | 1.114 | 1.100 | 0.780 | 0.779 |
| Filters | 40 | 86.7% | 74.2% | 0.677 | 0.678 | 0.493 | 0.491 |
| Distinct | 20 | 87.3% | 72.5% | 0.264 | 0.265 | 0.193 | 0.192 |
| Lookups | 36 | 53.9% | 36.8% | 1.728 | 1.728 | 1.462 | 1.464 |
| Sets | 8 | 90.5% | 75.1% | 0.191 | 0.193 | 0.132 | 0.134 |
| Windows | 4 | 42.7% | 21.5% | 0.086 | 0.087 | 0.086 | 0.086 |
| TPC-H | 88 | 85.4% | 69.2% | 9.813 | 9.669 | 7.461 | 7.304 |
| **Outside TPC-H** | 356 | 84.6% | 68.9% | 15.073 | 15.065 | 10.990 | 10.970 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.5% | 69.5% | 4.325 | 3.182 | 14.623 | 22.102 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`6e9bdd5b681ce7c281183d0e0e93a000da18af7b`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-ordered-witness-marks/timings.md)
uses its own isolated run.
