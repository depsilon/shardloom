# Worker scaling with ordered join boundaries

The [workflow trial](../shared-ordered-key-proofs/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-row-extents/README.md), average CPU use
changed from 85.5% to **85.8%** at four workers and from
69.1% to **69.2%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.5% | 84.7% | 70.3% | 70.2% | 63 | 6 |
| Direct Vortex | 1.060 | 90.4% | 90.7% | 74.1% | 74.1% | 79 | 37 |
| ORC | 0.999 | 80.3% | 80.5% | 60.8% | 61.1% | 16 | 4 |
| Arrow IPC | 0.999 | 84.8% | 85.1% | 70.7% | 70.5% | 64 | 9 |
| **All inputs** | 1.016 | 85.5% | 85.8% | 69.1% | 69.2% | 222 | 56 |

Including setup once per session gave 84.3% and 67.3%. During
`collect()` the figures were 88.5% and 72.9%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 20.080 CPU
seconds over 18.952 elapsed seconds.

## Cost and scaling

Automatic finished 402 of 444 calls sooner than four workers.
Elapsed time fell by 26.9% and process CPU rose by 47.4%. Of the 42 slower
calls, 42 also used more CPU and added 0.050 s. Of those 42, 31 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.832 | 5.801 | 4.286 | 19.661 | 30.105 | 2.56× | 3.46× | 8 |
| Direct Vortex | 18.952 | 10.444 | 7.559 | 37.899 | 56.008 | 1.81× | 2.51× | 14 |
| ORC | 20.271 | 8.102 | 5.904 | 26.095 | 36.070 | 2.50× | 3.43× | 11 |
| Arrow IPC | 12.991 | 5.398 | 3.996 | 18.378 | 28.188 | 2.41× | 3.25× | 9 |
| **All inputs** | 67.045 | 29.745 | 21.745 | 102.033 | 150.372 | 2.25× | 3.08× | 42 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 406 | 2.833 | 391 | 4.535 |
| Collection, intermediate count | 4 | 0.102 | 19 | 0.522 |
| Collection, one worker | 34 | 0.334 | 34 | 0.497 |
| Declaration and export | 444 | 0.967 | 444 | 1.154 |
| **Whole calls** | **444** | **4.236** | **444** | **6.707** |

The four requests whose join index shrank were Q03, Q05, Q10
and Q18. Each of the 16 input and statement pairs had lower engine
time at both four and automatic than on the retained build. The same
pairs improved on the scored runs, but the entire scored Parquet
workflow took 40.666 ms longer. A subset cannot decide the trial.

The 391 requests reporting a peak of ten operator workers still
leave unused time. A full peak can represent one brief overlap.
Check ordered handoff, late work and repeated conversion before
increasing the size of the worker pool.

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
| Distinct | 89.4% / 76.2% | 106.7% / 85.6% | 86.7% / 61.0% | 83.9% / 60.7% | 0.038 |
| Joins | 92.2% / 79.1% | 100.5% / 90.3% | 81.3% / 60.3% | 95.2% / 86.3% | 0.496 |
| Top-K | 85.6% / 71.2% | 100.7% / 86.5% | 85.0% / 71.4% | 92.7% / 80.6% | 0.257 |
| Sets | 93.0% / 78.9% | 96.3% / 85.4% | 84.3% / 69.2% | 88.7% / 70.3% | 0.021 |
| Filters | 93.2% / 76.1% | 98.6% / 50.8% | 78.7% / 57.9% | 89.4% / 80.4% | 0.174 |
| Grouping | 91.3% / 77.2% | 94.7% / 81.3% | 79.4% / 58.8% | 90.9% / 75.8% | 0.624 |
| Wide scans | 91.8% / 80.7% | 24.6% / 9.8% | 89.2% / 82.3% | 85.8% / 74.3% | 0.177 |
| TPC-H | 80.2% / 66.5% | 84.0% / 67.9% | 82.1% / 61.3% | 81.5% / 65.4% | 2.203 |
| Lookups | 42.5% / 23.4% | 56.0% / 36.8% | 49.5% / 28.7% | 47.5% / 33.2% | 0.953 |
| Windows | 29.9% / 12.9% | 30.2% / 14.0% | 29.8% / 12.6% | 38.2% / 20.0% | 0.094 |

The automatic TPC-H shortfall was 2.203 s. Lookups accounted
for 0.953 s, grouping for 0.624 s and standalone joins for
0.496 s. The four TPC-H requests above also include filters,
joins and aggregates. Do not add their costs to family totals.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 94.1% | 80.6% | 7.280 | 7.248 | 4.698 | 4.734 |
| Top-K | 36 | 92.1% | 78.5% | 3.017 | 2.998 | 2.004 | 2.008 |
| Grouping | 100 | 89.0% | 73.2% | 4.395 | 4.337 | 3.324 | 3.336 |
| Wide scans | 16 | 86.9% | 75.8% | 1.756 | 1.763 | 1.129 | 1.125 |
| Filters | 40 | 90.9% | 61.0% | 0.674 | 0.678 | 0.539 | 0.540 |
| Distinct | 20 | 95.8% | 74.3% | 0.290 | 0.288 | 0.215 | 0.215 |
| Lookups | 36 | 50.5% | 31.9% | 1.690 | 1.677 | 1.476 | 1.476 |
| Sets | 8 | 91.4% | 77.3% | 0.212 | 0.210 | 0.147 | 0.146 |
| Windows | 4 | 31.2% | 14.5% | 0.114 | 0.113 | 0.113 | 0.113 |
| TPC-H | 88 | 82.2% | 65.4% | 10.631 | 10.432 | 8.177 | 8.054 |
| **Outside TPC-H** | 356 | 87.7% | 71.4% | 19.428 | 19.313 | 13.644 | 13.691 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.7% | 70.2% | 5.023 | 3.729 | 17.011 | 26.181 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`39702f4e9bf32afce5cd6209bb6d5c5904fa80c5`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-ordered-key-proofs/timings.md)
uses its own isolated run.
