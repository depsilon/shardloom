# CPU use with conditional join counts on workers

The [workflow trial](../shared-conditional-ranges/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-elastic/README.md), average CPU use
changed from 83.6% to **83.5%** at four workers and from
66.9% to **66.3%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.6% | 84.6% | 69.9% | 69.7% | 62 | 8 |
| Direct Vortex | 1.055 | 88.6% | 89.1% | 72.0% | 72.0% | 69 | 7 |
| ORC | 0.999 | 76.6% | 77.0% | 56.7% | 56.5% | 12 | 0 |
| Arrow IPC | 0.998 | 83.9% | 82.0% | 69.7% | 67.0% | 57 | 4 |
| **All inputs** | 1.014 | 83.6% | 83.5% | 66.9% | 66.3% | 200 | 19 |

Including setup once per session gave 82.3% and 64.7%. During
`collect()` the figures were 85.9% and 69.4%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 21.060 CPU
seconds over 19.963 elapsed seconds.

## Cost and scaling

Automatic finished 396 of 444 calls sooner than four workers.
Elapsed time fell by 25.8% and process CPU rose by 47.1%. Of the 48 slower
calls, 48 also used more CPU and added 0.083 s. Of those 48, 36 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.952 | 6.325 | 4.701 | 21.412 | 32.753 | 2.52× | 3.39× | 14 |
| Direct Vortex | 19.963 | 11.159 | 8.222 | 39.770 | 59.205 | 1.79× | 2.43× | 12 |
| ORC | 21.656 | 9.199 | 6.827 | 28.328 | 38.539 | 2.35× | 3.17× | 13 |
| Arrow IPC | 14.282 | 6.294 | 4.706 | 20.650 | 31.547 | 2.27× | 3.03× | 9 |
| **All inputs** | 71.852 | 32.977 | 24.456 | 110.160 | 162.045 | 2.18× | 2.94× | 48 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 404 | 3.969 | 332 | 4.950 |
| Collection, intermediate count | 6 | 0.154 | 78 | 1.643 |
| Collection, one worker | 34 | 0.344 | 34 | 0.513 |
| Declaration and export | 444 | 0.970 | 444 | 1.145 |
| **Whole calls** | **444** | **5.437** | **444** | **8.251** |

The [focused trace](../worker-stage-study/README.md) showed little
concurrency during a conditional build. On direct Vortex Q13 the
reported operator peak was ten on both builds. Average cores during
`collect()` rose from 1.10 to 5.74 on automatic. Engine time fell
from 126.9 to 37.0 ms. Process CPU time in `collect()` rose from
141.0 to 217.7 ms. At four workers the same measure rose from 1.06 to
3.22 cores as engine time fell from 123.3 to 47.3 ms.

This local improvement did not increase whole-workflow utilization.
The next scheduler change needs to let a free lane claim unfinished
work while limiting the number of simultaneously retained summaries.
It must preserve source order, cancellation and the one-worker path.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 90.4% | 77.0% | 7.767 | 7.746 | 4.987 | 5.050 |
| Top-K | 36 | 91.7% | 77.1% | 3.361 | 3.383 | 2.510 | 2.566 |
| Grouping | 100 | 87.8% | 72.2% | 5.261 | 5.297 | 3.928 | 3.953 |
| Wide scans | 16 | 87.4% | 75.8% | 2.031 | 2.043 | 1.276 | 1.331 |
| Filters | 40 | 89.8% | 60.0% | 0.678 | 0.687 | 0.547 | 0.542 |
| Distinct | 20 | 75.3% | 50.4% | 0.723 | 0.723 | 0.596 | 0.599 |
| Lookups | 36 | 48.0% | 29.8% | 1.687 | 1.797 | 1.481 | 1.570 |
| Sets | 8 | 85.8% | 74.6% | 0.217 | 0.223 | 0.151 | 0.149 |
| Windows | 4 | 31.3% | 14.8% | 0.111 | 0.112 | 0.111 | 0.112 |
| TPC-H | 88 | 79.7% | 61.2% | 11.035 | 10.967 | 8.542 | 8.584 |
| **Outside TPC-H** | 356 | 85.4% | 69.0% | 21.835 | 22.010 | 15.588 | 15.871 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.4% | 69.4% | 5.471 | 4.087 | 18.476 | 28.365 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`b058fb84d9af35ecf91c65d43fe477e77b642118`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-conditional-ranges/timings.md)
uses its own isolated run.
