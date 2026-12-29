# Worker use with scalar totals folded during matching

The [workflow trial](../shared-scalar-match-fold/README.md) and the CPU check used
the same build. All 1,332 answers passed across 72 sessions. Compared
with the [retained parent](../worker-scaling-integer-totals/README.md), average CPU use changed
from 84.9% to **84.9%** at four workers and from 68.7% to **68.8%**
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
| Parquet | 0.999 | 85.0% | 84.9% | 69.0% | 69.7% | 63 | 4 |
| Direct Vortex | 1.059 | 88.6% | 88.7% | 74.5% | 74.3% | 65 | 22 |
| ORC | 0.999 | 80.4% | 80.4% | 60.6% | 61.0% | 16 | 5 |
| Arrow IPC | 0.999 | 84.9% | 85.0% | 70.3% | 69.8% | 63 | 7 |
| **All inputs** | 1.016 | 84.9% | 84.9% | 68.7% | 68.8% | 207 | 38 |

Including setup once per session gave 83.4% and 66.8%. During `collect()`
the figures were 87.9% and 72.9%. All 444 single-worker calls reported one
source and one operator worker. The process clock includes auxiliary
threads. At one worker direct Vortex used 19.156 CPU seconds over 18.093
elapsed seconds.

## Cost and scaling

Automatic finished 418 of 444 calls sooner than four workers. Elapsed time
fell by 26.6% and process CPU rose by 48.8%. Of the 26 slower calls, 26
also used more CPU and added 0.031 s. Of those 26, 22 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 13.728 | 5.371 | 3.924 | 18.230 | 27.354 | 2.56× | 3.50× | 8 |
| Direct Vortex | 18.093 | 8.794 | 6.522 | 31.216 | 48.445 | 2.06× | 2.77× | 5 |
| ORC | 19.131 | 7.520 | 5.456 | 24.180 | 33.268 | 2.54× | 3.51× | 7 |
| Arrow IPC | 11.767 | 4.996 | 3.689 | 16.992 | 25.734 | 2.36× | 3.19× | 6 |
| **All inputs** | 62.719 | 26.681 | 19.592 | 90.618 | 134.802 | 2.35× | 3.20× | 26 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.776 | 403 | 4.280 |
| Collection, intermediate count | 2 | 0.010 | 17 | 0.391 |
| Collection, one worker | 24 | 0.287 | 24 | 0.296 |
| Declaration and export | 444 | 0.954 | 444 | 1.145 |
| **Whole calls** | **444** | **4.027** | **444** | **6.112** |

Across 96 join calls, automatic used 30.949 CPU seconds against
31.941 on the parent. Four workers used 22.046 against 22.620. Join
utilization was 92.7% with four workers and 79.4% on automatic. A
one-pass comparison cannot separate code effects from run variation.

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
| Joins | 92.5% / 79.0% | 99.7% / 90.0% | 80.2% / 60.3% | 94.3% / 84.8% | 0.461 |
| Sets | 92.9% / 80.0% | 96.7% / 82.4% | 84.1% / 68.1% | 88.5% / 67.8% | 0.022 |
| Distinct | 90.3% / 75.8% | 88.2% / 80.1% | 85.9% / 61.2% | 85.5% / 65.8% | 0.039 |
| Grouping | 91.2% / 77.4% | 90.1% / 79.4% | 79.8% / 59.0% | 90.9% / 76.0% | 0.624 |
| Filters | 92.7% / 73.4% | 88.2% / 80.4% | 78.0% / 57.5% | 89.3% / 77.1% | 0.095 |
| Top-K | 85.9% / 69.9% | 86.9% / 66.5% | 84.7% / 70.2% | 92.3% / 80.6% | 0.348 |
| Wide scans | 87.2% / 73.5% | 24.6% / 9.8% | 86.9% / 78.2% | 77.7% / 59.8% | 0.196 |
| TPC-H | 81.9% / 67.8% | 87.2% / 71.7% | 83.6% / 63.3% | 83.6% / 66.7% | 1.899 |
| Lookups | 42.4% / 22.6% | 65.4% / 51.0% | 49.5% / 29.1% | 47.1% / 32.6% | 0.865 |
| Windows | 30.5% / 13.1% | 51.9% / 27.2% | 29.9% / 12.7% | 39.6% / 20.5% | 0.066 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.7% | 79.4% | 6.105 | 5.947 | 4.035 | 3.900 |
| Top-K | 36 | 86.9% | 71.0% | 2.364 | 2.346 | 1.653 | 1.651 |
| Grouping | 100 | 87.5% | 72.4% | 4.183 | 4.147 | 3.201 | 3.186 |
| Wide scans | 16 | 81.7% | 67.5% | 1.113 | 1.111 | 0.791 | 0.781 |
| Filters | 40 | 86.8% | 72.7% | 0.676 | 0.675 | 0.493 | 0.496 |
| Distinct | 20 | 87.7% | 71.9% | 0.264 | 0.263 | 0.194 | 0.192 |
| Lookups | 36 | 54.0% | 37.0% | 1.739 | 1.719 | 1.473 | 1.468 |
| Sets | 8 | 91.1% | 75.5% | 0.193 | 0.191 | 0.133 | 0.133 |
| Windows | 4 | 43.1% | 21.5% | 0.086 | 0.087 | 0.086 | 0.086 |
| TPC-H | 88 | 84.5% | 67.8% | 10.258 | 10.194 | 7.682 | 7.698 |
| **Outside TPC-H** | 356 | 85.2% | 69.5% | 16.724 | 16.487 | 12.058 | 11.894 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.8% | 69.7% | 4.601 | 3.379 | 15.611 | 23.554 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`7e6bdb38b43b5bc9754a01898a97bfdd91b00966`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-scalar-match-fold/timings.md)
uses its own isolated run.
