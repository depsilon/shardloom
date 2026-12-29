# Worker use after reusing checked payloads

The [workflow trial](../shared-filtered-payload-checks/README.md) and the CPU check used
the same build. All 1,332 answers passed across 72 sessions. Compared
with the [retained parent](../worker-scaling-referenced-labels/README.md), average CPU use changed
from 84.6% to **84.5%** at four workers and from 68.5% to **68.3%**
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
| Parquet | 0.999 | 84.3% | 84.3% | 69.2% | 69.1% | 63 | 5 |
| Direct Vortex | 1.062 | 88.6% | 88.5% | 73.9% | 74.3% | 65 | 18 |
| ORC | 0.999 | 80.5% | 80.2% | 60.9% | 60.3% | 16 | 2 |
| Arrow IPC | 0.999 | 84.0% | 83.7% | 69.2% | 68.3% | 59 | 3 |
| **All inputs** | 1.018 | 84.6% | 84.5% | 68.5% | 68.3% | 203 | 28 |

Including setup once per session gave 82.9% and 66.2%. During `collect()`
the figures were 87.7% and 72.5%. All 444 single-worker calls reported one
source and one operator worker. The process clock includes auxiliary
threads. At one worker direct Vortex used 18.279 CPU seconds over 17.208
elapsed seconds.

## Cost and scaling

Automatic finished 416 of 444 calls sooner than four workers. Elapsed time
fell by 25.7% and process CPU rose by 50.2%. Of the 28 slower calls, 27
also used more CPU and added 0.035 s. Of those 27, 23 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 12.729 | 5.142 | 3.750 | 17.331 | 25.905 | 2.48× | 3.39× | 8 |
| Direct Vortex | 17.208 | 8.677 | 6.406 | 30.728 | 47.571 | 1.98× | 2.69× | 4 |
| ORC | 17.441 | 6.968 | 5.187 | 22.348 | 31.299 | 2.50× | 3.36× | 8 |
| Arrow IPC | 10.140 | 4.513 | 3.461 | 15.112 | 23.648 | 2.25× | 2.93× | 7 |
| **All inputs** | 57.518 | 25.300 | 18.804 | 85.518 | 128.423 | 2.27× | 3.06× | 27 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.664 | 403 | 4.148 |
| Collection, intermediate count | 2 | 0.010 | 17 | 0.375 |
| Collection, one worker | 24 | 0.284 | 24 | 0.292 |
| Declaration and export | 444 | 0.963 | 444 | 1.147 |
| **Whole calls** | **444** | **3.921** | **444** | **5.962** |

The 16 wide Top-K calls over one, four, 16 or 32 payload columns used
less process CPU during collection at every setting. The totals fell
from 3.254 to 2.427 CPU seconds at one worker, 4.918 to 3.829 at four,
and 6.868 to 5.489 on automatic ten. Automatic collection time fell from
0.848 to 0.707 seconds even though utilization fell from 81.0% to 77.7%.
The engine performed less work. The 16 filtered ranking calls remained
at 0.598 seconds of collection on automatic. Those calls and wide ranks
use the same validation code, with different payloads and row counts.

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
| Joins | 90.9% / 76.9% | 99.9% / 89.3% | 80.3% / 58.5% | 93.8% / 84.7% | 0.427 |
| Sets | 92.7% / 80.4% | 97.2% / 82.8% | 83.9% / 70.0% | 88.1% / 66.3% | 0.021 |
| Distinct | 90.2% / 77.0% | 88.3% / 79.9% | 85.8% / 60.8% | 85.5% / 66.8% | 0.038 |
| Grouping | 91.0% / 77.2% | 90.0% / 78.9% | 80.7% / 59.9% | 90.2% / 73.9% | 0.603 |
| Filters | 92.5% / 76.6% | 87.9% / 80.9% | 77.9% / 56.9% | 89.2% / 78.5% | 0.090 |
| Top-K | 85.5% / 70.3% | 87.3% / 67.6% | 82.7% / 66.3% | 89.4% / 74.6% | 0.354 |
| Wide scans | 87.3% / 75.1% | 24.6% / 9.8% | 86.7% / 78.3% | 76.4% / 59.4% | 0.189 |
| TPC-H | 82.2% / 67.5% | 87.1% / 72.5% | 83.6% / 63.4% | 83.5% / 67.4% | 1.885 |
| Lookups | 42.3% / 22.9% | 65.7% / 51.0% | 49.2% / 28.8% | 46.6% / 32.7% | 0.862 |
| Windows | 30.5% / 13.1% | 51.9% / 27.4% | 29.9% / 12.7% | 39.5% / 20.6% | 0.065 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.9% | 78.5% | 5.098 | 5.073 | 3.386 | 3.353 |
| Top-K | 36 | 85.5% | 68.6% | 2.360 | 2.061 | 1.631 | 1.490 |
| Grouping | 100 | 87.6% | 72.2% | 3.920 | 3.908 | 3.047 | 3.057 |
| Wide scans | 16 | 81.5% | 68.1% | 1.108 | 1.105 | 0.778 | 0.776 |
| Filters | 40 | 86.6% | 73.5% | 0.676 | 0.677 | 0.492 | 0.494 |
| Distinct | 20 | 87.7% | 72.2% | 0.265 | 0.263 | 0.193 | 0.192 |
| Lookups | 36 | 54.1% | 36.9% | 1.732 | 1.730 | 1.463 | 1.462 |
| Sets | 8 | 91.1% | 75.9% | 0.194 | 0.194 | 0.133 | 0.134 |
| Windows | 4 | 43.1% | 21.7% | 0.087 | 0.087 | 0.086 | 0.086 |
| TPC-H | 88 | 84.4% | 68.1% | 10.143 | 10.204 | 7.762 | 7.762 |
| **Outside TPC-H** | 356 | 84.5% | 68.4% | 15.439 | 15.097 | 11.209 | 11.042 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.1% | 68.9% | 4.376 | 3.217 | 14.721 | 22.153 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`b5cd7c99cc5e06fe71ed426350128ef526ef62d3`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-filtered-payload-checks/timings.md)
uses its own isolated run.
