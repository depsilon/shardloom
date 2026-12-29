# Worker use when only referenced dictionary labels are mapped

The [workflow trial](../shared-referenced-labels/README.md) and the CPU check used
the same build. All 1,332 answers passed across 72 sessions. Compared
with the [retained parent](../worker-scaling-text-domain-reuse/README.md), average CPU use changed
from 84.6% to **84.6%** at four workers and from 67.6% to **68.5%**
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
| Parquet | 0.999 | 84.3% | 84.3% | 67.2% | 69.2% | 63 | 4 |
| Direct Vortex | 1.063 | 88.3% | 88.6% | 74.0% | 73.9% | 65 | 22 |
| ORC | 0.999 | 80.3% | 80.5% | 59.2% | 60.9% | 17 | 5 |
| Arrow IPC | 0.999 | 84.4% | 84.0% | 69.5% | 69.2% | 61 | 7 |
| **All inputs** | 1.018 | 84.6% | 84.6% | 67.6% | 68.5% | 206 | 38 |

Including setup once per session gave 83.0% and 66.4%. During `collect()`
the figures were 87.8% and 72.7%. All 444 single-worker calls reported one
source and one operator worker. The process clock includes auxiliary
threads. At one worker direct Vortex used 18.263 CPU seconds over 17.187
elapsed seconds.

## Cost and scaling

Automatic finished 412 of 444 calls sooner than four workers. Elapsed time
fell by 25.8% and process CPU rose by 50.1%. Of the 32 slower calls, 32
also used more CPU and added 0.038 s. Of those 32, 28 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 12.741 | 5.141 | 3.767 | 17.331 | 26.052 | 2.48× | 3.38× | 10 |
| Direct Vortex | 17.187 | 8.658 | 6.444 | 30.673 | 47.606 | 1.99× | 2.67× | 4 |
| ORC | 17.794 | 7.128 | 5.215 | 22.942 | 31.754 | 2.50× | 3.41× | 11 |
| Arrow IPC | 10.531 | 4.655 | 3.546 | 15.650 | 24.527 | 2.26× | 2.97× | 7 |
| **All inputs** | 58.253 | 25.582 | 18.971 | 86.597 | 129.939 | 2.28× | 3.07× | 32 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.675 | 403 | 4.167 |
| Collection, intermediate count | 2 | 0.010 | 17 | 0.370 |
| Collection, one worker | 24 | 0.287 | 24 | 0.292 |
| Declaration and export | 444 | 0.960 | 444 | 1.148 |
| **Whole calls** | **444** | **3.933** | **444** | **5.977** |

Across all four inputs the 16 mixed text and integer grouping calls
used less process CPU during collection at one, four and automatic
workers. Their four-worker use rose from 93.5% to 94.0% and their
automatic use rose from 79.1% to 79.5%. These are collection
measurements. The family totals below include declaration and Arrow
export. The overall CPU target is still open.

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
| Joins | 90.9% / 77.2% | 99.8% / 89.5% | 80.2% / 58.6% | 93.7% / 85.2% | 0.414 |
| Sets | 92.5% / 81.7% | 97.8% / 83.3% | 82.6% / 69.9% | 88.2% / 68.2% | 0.020 |
| Distinct | 90.2% / 74.1% | 88.3% / 79.9% | 85.5% / 61.0% | 86.0% / 64.8% | 0.040 |
| Grouping | 91.1% / 76.7% | 90.1% / 79.3% | 80.6% / 60.0% | 90.0% / 74.2% | 0.596 |
| Filters | 92.6% / 77.2% | 88.1% / 78.0% | 78.0% / 57.1% | 89.0% / 80.7% | 0.094 |
| Top-K | 85.8% / 72.0% | 87.5% / 67.4% | 84.1% / 69.8% | 91.9% / 79.5% | 0.341 |
| Wide scans | 87.2% / 72.7% | 24.4% / 9.8% | 87.0% / 78.3% | 77.5% / 59.4% | 0.196 |
| TPC-H | 82.2% / 67.9% | 87.0% / 71.4% | 83.8% / 63.5% | 83.4% / 67.5% | 1.902 |
| Lookups | 42.4% / 22.4% | 65.7% / 50.9% | 49.2% / 28.7% | 46.7% / 33.2% | 0.864 |
| Windows | 30.5% / 13.0% | 51.3% / 27.7% | 29.9% / 12.7% | 39.4% / 20.3% | 0.065 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.8% | 79.0% | 5.060 | 5.098 | 3.408 | 3.386 |
| Top-K | 36 | 86.7% | 71.2% | 2.351 | 2.360 | 1.649 | 1.631 |
| Grouping | 100 | 87.6% | 72.4% | 4.008 | 3.920 | 3.153 | 3.047 |
| Wide scans | 16 | 81.7% | 67.3% | 1.108 | 1.108 | 0.785 | 0.778 |
| Filters | 40 | 86.7% | 72.8% | 0.677 | 0.676 | 0.511 | 0.492 |
| Distinct | 20 | 87.7% | 71.3% | 0.265 | 0.265 | 0.193 | 0.193 |
| Lookups | 36 | 54.0% | 36.9% | 1.725 | 1.732 | 1.467 | 1.463 |
| Sets | 8 | 90.9% | 76.8% | 0.193 | 0.194 | 0.135 | 0.133 |
| Windows | 4 | 42.6% | 21.7% | 0.087 | 0.087 | 0.086 | 0.086 |
| TPC-H | 88 | 84.5% | 67.9% | 10.137 | 10.143 | 7.689 | 7.762 |
| **Outside TPC-H** | 356 | 84.7% | 68.9% | 15.474 | 15.439 | 11.387 | 11.209 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.2% | 68.9% | 4.378 | 3.230 | 14.740 | 22.256 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`f35822e8fa2093d5a8002dbddbfbd95357aeddca`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-referenced-labels/timings.md)
uses its own isolated run.
