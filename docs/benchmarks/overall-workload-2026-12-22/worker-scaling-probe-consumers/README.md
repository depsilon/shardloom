# Worker use with shared join and membership probes

The [workflow trial](../shared-probe-consumers/README.md) and the CPU check used
the same build. All 1,332 answers passed across 72 sessions. Compared
with the [retained parent](../worker-scaling-selected-build/README.md), average CPU use changed
from 85.0% to **85.3%** at four workers and from 68.6% to **69.1%**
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
| Parquet | 0.999 | 85.5% | 85.6% | 70.5% | 69.9% | 64 | 3 |
| Direct Vortex | 1.056 | 88.2% | 88.7% | 72.7% | 73.9% | 67 | 7 |
| ORC | 0.999 | 80.8% | 80.9% | 61.3% | 61.2% | 17 | 4 |
| Arrow IPC | 0.999 | 85.2% | 85.7% | 70.4% | 71.6% | 64 | 5 |
| **All inputs** | 1.015 | 85.0% | 85.3% | 68.6% | 69.1% | 212 | 19 |

Including setup once per session gave 83.8% and 67.1%. During `collect()`
the figures were 88.2% and 73.0%. All 444 single-worker calls reported one
source and one operator worker. The process clock includes auxiliary
threads. At one worker direct Vortex used 19.333 CPU seconds over 18.309
elapsed seconds.

## Cost and scaling

Automatic finished 423 of 444 calls sooner than four workers. Elapsed time
fell by 27.0% and process CPU rose by 47.9%. Of the 21 slower calls, 21
also used more CPU and added 0.022 s. Of those 21, 15 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.685 | 5.710 | 4.143 | 19.552 | 28.952 | 2.57× | 3.54× | 5 |
| Direct Vortex | 18.309 | 8.873 | 6.545 | 31.465 | 48.349 | 2.06× | 2.80× | 3 |
| ORC | 20.303 | 7.887 | 5.709 | 25.515 | 34.955 | 2.57× | 3.56× | 7 |
| Arrow IPC | 13.156 | 5.387 | 3.950 | 18.465 | 28.291 | 2.44× | 3.33× | 6 |
| **All inputs** | 66.453 | 27.857 | 20.346 | 94.998 | 140.546 | 2.39× | 3.27× | 21 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 418 | 2.842 | 403 | 4.449 |
| Collection, intermediate count | 2 | 0.011 | 17 | 0.403 |
| Collection, one worker | 24 | 0.294 | 24 | 0.295 |
| Declaration and export | 444 | 0.960 | 444 | 1.144 |
| **Whole calls** | **444** | **4.107** | **444** | **6.292** |

For Q03, Q05 and Q10 together on all inputs, automatic elapsed time
fell from 1.378 to 1.327 s and process CPU fell from 8.296 to 7.948 s.
Direct Vortex Q03 still used 1.362 CPU s in collection, down from
1.442 s. The two grouped star joins across the four inputs used 9.55
CPU s on automatic. They averaged 80.2% of ten cores, compared with
92.0% at four. Check the cost of identifying groups from match
positions as well as the time spent waiting for more work.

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
| Joins | 92.9% / 78.5% | 99.6% / 88.9% | 80.9% / 61.3% | 94.7% / 86.8% | 0.498 |
| Sets | 93.0% / 79.8% | 97.8% / 78.9% | 83.7% / 68.5% | 87.3% / 72.1% | 0.022 |
| Distinct | 90.0% / 74.8% | 87.9% / 78.0% | 84.8% / 61.3% | 85.6% / 64.7% | 0.041 |
| Grouping | 91.2% / 77.0% | 90.3% / 79.1% | 80.2% / 59.1% | 91.2% / 75.7% | 0.631 |
| Filters | 92.9% / 76.1% | 88.1% / 80.7% | 78.6% / 57.8% | 90.5% / 79.6% | 0.093 |
| Top-K | 85.7% / 71.7% | 86.0% / 67.0% | 84.5% / 69.5% | 92.2% / 79.9% | 0.345 |
| Wide scans | 91.2% / 75.5% | 24.6% / 9.8% | 88.0% / 75.9% | 87.2% / 74.0% | 0.240 |
| TPC-H | 82.0% / 66.9% | 87.1% / 71.0% | 83.7% / 63.1% | 83.5% / 68.2% | 1.924 |
| Lookups | 42.5% / 22.2% | 64.9% / 50.6% | 49.4% / 28.5% | 46.8% / 33.4% | 0.871 |
| Windows | 30.5% / 13.1% | 51.6% / 27.3% | 29.8% / 12.7% | 39.5% / 20.7% | 0.065 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.8% | 79.3% | 6.415 | 6.392 | 4.254 | 4.200 |
| Top-K | 36 | 86.6% | 71.1% | 2.366 | 2.366 | 1.660 | 1.646 |
| Grouping | 100 | 87.7% | 72.2% | 4.180 | 4.143 | 3.238 | 3.196 |
| Wide scans | 16 | 86.5% | 71.7% | 1.801 | 1.777 | 1.168 | 1.182 |
| Filters | 40 | 87.1% | 73.7% | 0.719 | 0.709 | 0.523 | 0.514 |
| Distinct | 20 | 87.3% | 70.8% | 0.265 | 0.264 | 0.194 | 0.192 |
| Lookups | 36 | 53.7% | 36.7% | 1.746 | 1.735 | 1.507 | 1.471 |
| Sets | 8 | 91.2% | 75.3% | 0.195 | 0.192 | 0.137 | 0.133 |
| Windows | 4 | 42.9% | 21.6% | 0.088 | 0.088 | 0.086 | 0.085 |
| TPC-H | 88 | 84.4% | 67.6% | 10.383 | 10.191 | 7.995 | 7.727 |
| **Outside TPC-H** | 356 | 85.7% | 70.0% | 17.776 | 17.666 | 12.766 | 12.620 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 85.7% | 70.1% | 4.930 | 3.585 | 16.895 | 25.117 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`626f1481d8938d14190bac8ea39f8c96dc643827`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-probe-consumers/timings.md)
uses its own isolated run.
