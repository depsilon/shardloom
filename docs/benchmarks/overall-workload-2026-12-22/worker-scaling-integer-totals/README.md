# Worker use with shared integer totals

The [workflow trial](../shared-integer-totals/README.md) and the CPU check used
the same build. All 1,332 answers passed across 72 sessions. Compared
with the [retained parent](../worker-scaling-probe-consumers/README.md), average CPU use changed
from 85.3% to **84.9%** at four workers and from 69.1% to **68.7%**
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
| Parquet | 0.999 | 85.6% | 85.0% | 69.9% | 69.0% | 64 | 2 |
| Direct Vortex | 1.058 | 88.7% | 88.6% | 73.9% | 74.5% | 64 | 23 |
| ORC | 0.999 | 80.9% | 80.4% | 61.2% | 60.6% | 16 | 4 |
| Arrow IPC | 0.999 | 85.7% | 84.9% | 71.6% | 70.3% | 61 | 3 |
| **All inputs** | 1.016 | 85.3% | 84.9% | 69.1% | 68.7% | 205 | 32 |

Including setup once per session gave 83.3% and 66.7%. During `collect()`
the figures were 87.9% and 72.8%. All 444 single-worker calls reported one
source and one operator worker. The process clock includes auxiliary
threads. At one worker direct Vortex used 19.113 CPU seconds over 18.065
elapsed seconds.

## Cost and scaling

Automatic finished 418 of 444 calls sooner than four workers. Elapsed time
fell by 26.8% and process CPU rose by 48.1%. Of the 26 slower calls, 26
also used more CPU and added 0.020 s. Of those 26, 22 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 13.770 | 5.443 | 3.890 | 18.502 | 26.858 | 2.53× | 3.54× | 6 |
| Direct Vortex | 18.065 | 8.854 | 6.524 | 31.371 | 48.613 | 2.04× | 2.77× | 6 |
| ORC | 19.360 | 7.606 | 5.538 | 24.453 | 33.536 | 2.55× | 3.50× | 8 |
| Arrow IPC | 12.069 | 5.078 | 3.787 | 17.252 | 26.607 | 2.38× | 3.19× | 6 |
| **All inputs** | 63.263 | 26.982 | 19.739 | 91.577 | 135.614 | 2.34× | 3.20× | 26 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.820 | 403 | 4.333 |
| Collection, intermediate count | 2 | 0.010 | 17 | 0.399 |
| Collection, one worker | 24 | 0.289 | 24 | 0.293 |
| Declaration and export | 444 | 0.968 | 444 | 1.154 |
| **Whole calls** | **444** | **4.088** | **444** | **6.178** |

Wide scans used 5.279 CPU-seconds on automatic, down from 8.483.
Their elapsed time fell from 1.182 s to 0.791 s. Joins used 31.941
CPU-seconds, down from 33.318, and took 4.035 s, down from 4.200.
Both families finished sooner with less CPU. This does not establish
better occupancy. Lookups used 36.7% of the automatic allowance in
both checks.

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
| Joins | 92.4% / 79.4% | 99.7% / 89.4% | 80.6% / 59.8% | 93.8% / 86.0% | 0.486 |
| Sets | 92.7% / 80.2% | 97.4% / 83.0% | 82.2% / 70.7% | 88.4% / 68.5% | 0.020 |
| Distinct | 90.1% / 73.7% | 88.0% / 80.1% | 85.8% / 61.9% | 85.7% / 65.0% | 0.039 |
| Grouping | 91.1% / 77.0% | 90.1% / 79.6% | 79.6% / 58.8% | 90.7% / 74.8% | 0.637 |
| Filters | 92.8% / 76.5% | 88.2% / 81.0% | 77.9% / 58.2% | 88.9% / 76.5% | 0.089 |
| Top-K | 85.7% / 70.1% | 87.2% / 67.7% | 84.5% / 69.1% | 92.2% / 79.6% | 0.353 |
| Wide scans | 87.2% / 71.4% | 24.6% / 9.8% | 86.9% / 78.0% | 77.3% / 59.2% | 0.204 |
| TPC-H | 82.3% / 65.9% | 86.7% / 72.2% | 83.7% / 63.0% | 83.8% / 67.8% | 1.905 |
| Lookups | 42.1% / 22.4% | 65.4% / 50.6% | 49.0% / 28.7% | 46.5% / 33.0% | 0.872 |
| Windows | 30.5% / 13.1% | 51.1% / 26.9% | 29.8% / 12.7% | 39.5% / 20.4% | 0.066 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.6% | 79.2% | 6.392 | 6.105 | 4.200 | 4.035 |
| Top-K | 36 | 86.9% | 70.8% | 2.366 | 2.364 | 1.646 | 1.653 |
| Grouping | 100 | 87.4% | 72.1% | 4.143 | 4.183 | 3.196 | 3.201 |
| Wide scans | 16 | 81.7% | 66.8% | 1.777 | 1.113 | 1.182 | 0.791 |
| Filters | 40 | 86.7% | 73.7% | 0.709 | 0.676 | 0.514 | 0.493 |
| Distinct | 20 | 87.6% | 71.6% | 0.264 | 0.264 | 0.192 | 0.194 |
| Lookups | 36 | 53.7% | 36.7% | 1.735 | 1.739 | 1.471 | 1.473 |
| Sets | 8 | 90.8% | 76.6% | 0.192 | 0.193 | 0.133 | 0.133 |
| Windows | 4 | 42.6% | 21.4% | 0.088 | 0.086 | 0.085 | 0.086 |
| TPC-H | 88 | 84.4% | 67.7% | 10.191 | 10.258 | 7.727 | 7.682 |
| **Outside TPC-H** | 356 | 85.1% | 69.4% | 17.666 | 16.724 | 12.620 | 12.058 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.9% | 68.9% | 4.658 | 3.336 | 15.824 | 22.995 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`c8910bd1e7b33808707a30251df98b39c62677fc`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-integer-totals/timings.md)
uses its own isolated run.
