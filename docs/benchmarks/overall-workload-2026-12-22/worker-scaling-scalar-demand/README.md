# Field demand through a shared scalar subquery

The [workflow trial](../shared-scalar-demand/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-join-marks/README.md), average CPU use
changed from 84.7% to **84.3%** at four workers and from
68.5% to **67.6%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 85.1% | 85.4% | 70.4% | 71.4% | 63 | 7 |
| Direct Vortex | 1.059 | 87.9% | 87.8% | 72.8% | 72.9% | 65 | 18 |
| ORC | 0.984 | 80.5% | 79.5% | 60.6% | 58.8% | 14 | 0 |
| Arrow IPC | 0.998 | 85.0% | 84.9% | 71.0% | 68.2% | 63 | 2 |
| **All inputs** | 1.010 | 84.7% | 84.3% | 68.5% | 67.6% | 205 | 27 |

Including setup once per session gave 82.9% and 65.7%. During
`collect()` the figures were 87.2% and 71.6%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 19.171 CPU
seconds over 18.099 elapsed seconds.

## Cost and scaling

Automatic finished 410 of 444 calls sooner than four workers.
Elapsed time fell by 26.7% and process CPU rose by 47.0%. Of the 34 slower
calls, 34 also used more CPU and added 0.142 s. Of those 34, 27 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.858 | 5.780 | 4.132 | 19.740 | 29.490 | 2.57× | 3.60× | 7 |
| Direct Vortex | 18.099 | 8.951 | 6.607 | 31.445 | 48.186 | 2.02× | 2.74× | 2 |
| ORC | 21.304 | 8.290 | 6.085 | 26.352 | 35.799 | 2.57× | 3.50× | 16 |
| Arrow IPC | 13.534 | 5.601 | 4.166 | 19.015 | 28.426 | 2.42× | 3.25× | 9 |
| **All inputs** | 67.796 | 28.622 | 20.991 | 96.552 | 141.902 | 2.37× | 3.23× | 34 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 416 | 3.089 | 400 | 4.641 |
| Collection, intermediate count | 4 | 0.102 | 20 | 0.621 |
| Collection, one worker | 24 | 0.305 | 24 | 0.311 |
| Declaration and export | 444 | 0.988 | 444 | 1.227 |
| **Whole calls** | **444** | **4.484** | **444** | **6.801** |

For Q22 across the four inputs, SQL through Arrow fell from 262.4 to
174.9 ms with one worker, from 226.3 to 136.0 ms with four and from
215.5 to 127.9 ms at automatic ten. At ten, process CPU fell from
371.8 to 285.8 ms and caller CPU from 202.6 to 117.8 ms. This example
uses fewer columns when one source serves two consumers. It is one
part of the workload. Full utilization fell in this check despite the
improvement on these calls. ORC and IPC also took longer overall in
this separate diagnostic.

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
| Joins | 92.8% / 80.4% | 99.9% / 88.3% | 81.0% / 61.3% | 94.2% / 84.0% | 0.533 |
| Sets | 92.9% / 79.1% | 97.4% / 82.8% | 81.8% / 61.0% | 88.3% / 68.1% | 0.027 |
| Grouping | 91.1% / 78.6% | 90.3% / 79.4% | 79.9% / 57.4% | 90.5% / 74.3% | 0.669 |
| Distinct | 90.1% / 75.2% | 88.1% / 79.8% | 85.1% / 58.0% | 84.6% / 59.1% | 0.045 |
| Filters | 92.5% / 78.4% | 88.6% / 80.6% | 78.2% / 54.1% | 89.6% / 73.4% | 0.108 |
| Wide scans | 91.6% / 81.4% | 24.6% / 9.8% | 88.8% / 75.2% | 86.9% / 71.6% | 0.228 |
| Top-K | 85.5% / 73.1% | 86.7% / 67.2% | 83.9% / 62.0% | 92.4% / 78.4% | 0.431 |
| TPC-H | 81.5% / 67.5% | 85.1% / 69.9% | 79.7% / 60.3% | 82.1% / 65.3% | 2.117 |
| Lookups | 42.1% / 23.0% | 65.4% / 50.2% | 49.0% / 28.0% | 47.2% / 29.1% | 0.970 |
| Windows | 30.4% / 13.1% | 30.0% / 14.1% | 29.9% / 12.6% | 39.4% / 21.2% | 0.094 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 92.8% | 78.8% | 6.449 | 6.496 | 4.206 | 4.271 |
| Top-K | 36 | 86.5% | 67.9% | 2.370 | 2.408 | 1.649 | 1.754 |
| Grouping | 100 | 87.4% | 71.6% | 4.170 | 4.226 | 3.198 | 3.268 |
| Wide scans | 16 | 86.9% | 72.6% | 1.783 | 1.823 | 1.135 | 1.180 |
| Filters | 40 | 86.9% | 71.7% | 0.716 | 0.723 | 0.519 | 0.533 |
| Distinct | 20 | 87.3% | 69.4% | 0.262 | 0.266 | 0.192 | 0.199 |
| Lookups | 36 | 53.7% | 35.2% | 1.743 | 1.780 | 1.467 | 1.593 |
| Sets | 8 | 90.6% | 72.7% | 0.195 | 0.195 | 0.133 | 0.143 |
| Windows | 4 | 31.3% | 14.8% | 0.111 | 0.112 | 0.112 | 0.112 |
| TPC-H | 88 | 82.3% | 66.0% | 10.511 | 10.592 | 7.761 | 7.937 |
| **Outside TPC-H** | 356 | 85.5% | 68.6% | 17.800 | 18.031 | 12.610 | 13.054 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 85.4% | 71.5% | 4.996 | 3.581 | 17.073 | 25.604 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`d4d67dd41d795df4e4faf9c09302810aa00d2868`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-scalar-demand/timings.md)
uses its own isolated run.
