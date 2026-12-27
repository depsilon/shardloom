# CPU use when sharing the first reduction

The [workflow trial](../shared-recording-workers/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-probes/README.md), average CPU use
changed from 82.9% to **83.5%** at four workers and from
65.5% to **66.5%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 83.7% | 84.5% | 68.3% | 70.1% | 59 | 9 |
| Direct Vortex | 1.058 | 88.2% | 88.5% | 71.2% | 71.8% | 69 | 7 |
| ORC | 0.999 | 75.9% | 76.5% | 55.1% | 55.5% | 12 | 4 |
| Arrow IPC | 0.999 | 83.3% | 83.7% | 67.9% | 69.7% | 59 | 2 |
| **All inputs** | 1.015 | 82.9% | 83.5% | 65.5% | 66.5% | 199 | 22 |

Including setup once per session gave 82.3% and 64.9%. During
`collect()` the figures were 85.9% and 69.6%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 21.035 CPU
seconds over 19.891 elapsed seconds.

## Cost and scaling

Automatic finished 406 of 444 calls sooner than four workers.
Elapsed time fell by 25.8% and process CPU rose by 47.8%. Of the 38 slower
calls, 38 also used more CPU and added 0.193 s. Of those 38, 30 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 16.039 | 6.350 | 4.662 | 21.472 | 32.681 | 2.53× | 3.44× | 9 |
| Direct Vortex | 19.891 | 11.177 | 8.285 | 39.548 | 59.490 | 1.78× | 2.40× | 12 |
| ORC | 21.885 | 9.191 | 6.843 | 28.134 | 37.953 | 2.38× | 3.20× | 9 |
| Arrow IPC | 14.193 | 6.116 | 4.572 | 20.476 | 31.882 | 2.32× | 3.10× | 8 |
| **All inputs** | 72.008 | 32.832 | 24.362 | 109.630 | 162.006 | 2.19× | 2.96× | 38 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 404 | 3.966 | 332 | 4.887 |
| Collection, intermediate count | 6 | 0.157 | 78 | 1.642 |
| Collection, one worker | 34 | 0.339 | 34 | 0.497 |
| Declaration and export | 444 | 0.964 | 444 | 1.135 |
| **Whole calls** | **444** | **5.425** | **444** | **8.161** |

The largest gap remains inside calls that reached the worker limit
at least once. Reaching that limit says little about how long each
worker ran. At four workers the TPC-H calls took 0.336 s less than
on the parent. The remaining 356 calls took 0.002 s more.

## Matching automatic and explicit parallelism

The [paired control](explicit-ten.csv) uses the automatic Parquet rows
above and one additional set of 111 verified calls in six sessions.
The control set the context's `max_parallelism` to ten with the same
thread environment as automatic. It kept the build, input identities,
query order, memory budgets and result checks fixed. Both modes declared
and admitted ten on every call. Source, operator and Parquet worker
counts matched on all 111 pairs, as did schemas, answers and operation
counters. Configuration provenance, reservation observations and timings
could differ.

| Setting | SQL to Arrow, s | Process CPU, s | Average cores | Share of ten | Engine, s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Automatic | 4.662225 | 32.681155 | 7.010 | 70.1% | 4.273026 |
| Explicit ten | 4.664384 | 32.453462 | 6.958 | 69.6% | 4.276519 |

Explicit ten finished 66 calls sooner and 45 later. A single pair of
passes cannot establish a small speed difference. This control found
no evidence of a separate worker count problem in automatic mode.
It does not enter the 1,332 observations or the workflow verdict.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 90.3% | 77.4% | 7.683 | 7.748 | 5.120 | 5.062 |
| Top-K | 36 | 92.0% | 79.1% | 3.394 | 3.355 | 2.524 | 2.499 |
| Grouping | 100 | 87.5% | 73.1% | 5.263 | 5.293 | 3.917 | 3.914 |
| Wide scans | 16 | 87.6% | 76.5% | 2.086 | 2.032 | 1.307 | 1.283 |
| Filters | 40 | 89.6% | 59.5% | 0.682 | 0.685 | 0.556 | 0.546 |
| Distinct | 20 | 74.9% | 51.4% | 0.725 | 0.723 | 0.594 | 0.586 |
| Lookups | 36 | 50.5% | 32.0% | 1.693 | 1.687 | 1.497 | 1.478 |
| Sets | 8 | 87.1% | 74.3% | 0.215 | 0.220 | 0.149 | 0.151 |
| Windows | 4 | 31.3% | 14.7% | 0.114 | 0.112 | 0.113 | 0.113 |
| TPC-H | 88 | 79.0% | 60.0% | 11.312 | 10.976 | 9.073 | 8.731 |
| **Outside TPC-H** | 356 | 85.7% | 70.2% | 21.854 | 21.856 | 15.778 | 15.631 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.3% | 69.8% | 5.493 | 4.054 | 18.529 | 28.303 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`00fb14a192c57c4e47981aa07df8b2a21d433b27`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-recording-workers/timings.md)
uses its own isolated run.
