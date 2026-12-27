# CPU use when filtering completed groups

The [group delivery trial](../shared-group-delivery/README.md)
verified all 1,332 answers in 72 sessions. Relative to the
[retained parent](../worker-scaling-batches/README.md), average CPU use
went from 83.0% to **82.7%** at four workers and stayed at **65.7%** on
automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 83.4% | 82.9% | 68.9% | 68.7% | 60 | 10 |
| Direct Vortex | 1.060 | 88.4% | 88.1% | 71.5% | 71.5% | 71 | 11 |
| ORC | 0.999 | 75.9% | 75.6% | 54.8% | 54.9% | 12 | 4 |
| Arrow IPC | 0.999 | 83.2% | 83.2% | 68.3% | 68.1% | 62 | 4 |
| **All inputs** | 1.016 | 83.0% | 82.7% | 65.7% | 65.7% | 205 | 29 |

Including setup once per session gave 81.5% and 64.1%. During
`collect()` the figures were 85.0% and 68.7%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 21.072 CPU
seconds over 19.883 elapsed seconds.

## Cost and scaling

Automatic finished 396 of 444 calls sooner than four workers.
Elapsed time fell by 25.8% and process CPU rose by 47.3%. Of the 48 slower
calls, 47 also used more CPU and added 0.141 s. Of those 47, 36 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.986 | 6.455 | 4.731 | 21.406 | 32.523 | 2.48× | 3.38× | 13 |
| Direct Vortex | 19.883 | 11.169 | 8.303 | 39.368 | 59.386 | 1.78× | 2.39× | 15 |
| ORC | 21.529 | 9.316 | 6.885 | 28.190 | 37.795 | 2.31× | 3.13× | 10 |
| Arrow IPC | 14.316 | 6.156 | 4.629 | 20.476 | 31.540 | 2.33× | 3.09× | 9 |
| **All inputs** | 71.714 | 33.096 | 24.549 | 109.440 | 161.244 | 2.17× | 2.92× | 47 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 399 | 4.052 | 327 | 4.868 |
| Collection, intermediate count | 4 | 0.128 | 76 | 1.595 |
| Collection, one worker | 41 | 0.598 | 41 | 0.823 |
| Declaration and export | 444 | 0.957 | 444 | 1.139 |
| **Whole calls** | **444** | **5.736** | **444** | **8.424** |

The four Q18 collections used 2.01 cores at four workers and 3.12 on
automatic. Collection took 740 and 608 ms, compared with 742 and 635 ms
on the retained build. The caller used 57.2% and 50.8% of one core,
down from 68.5% and 66.5%. Moving work off the caller had little effect
on the average number of cores in use. The next check should measure
earlier stages of the grouped reduction and subsequent join build.

The 327 calls that reached ten operator workers averaged 7.43 active
cores during collection. TPC-H contributed 3.149 s to their unused
capacity. The four window calls reported one operator worker on every
input and used about 1.18 cores during collection on automatic.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 90.5% | 77.1% | 7.752 | 7.684 | 5.045 | 5.031 |
| Top-K | 36 | 91.7% | 78.8% | 3.364 | 3.354 | 2.489 | 2.518 |
| Grouping | 100 | 87.6% | 72.9% | 5.263 | 5.269 | 3.906 | 3.908 |
| Wide scans | 16 | 87.9% | 77.5% | 2.044 | 2.022 | 1.272 | 1.272 |
| Filters | 40 | 90.1% | 60.5% | 0.684 | 0.684 | 0.540 | 0.538 |
| Distinct | 20 | 75.4% | 50.5% | 0.723 | 0.725 | 0.592 | 0.594 |
| Lookups | 36 | 50.5% | 31.4% | 1.687 | 1.683 | 1.484 | 1.485 |
| Sets | 8 | 89.1% | 73.9% | 0.218 | 0.213 | 0.148 | 0.149 |
| Windows | 4 | 26.9% | 11.8% | 0.219 | 0.222 | 0.219 | 0.223 |
| TPC-H | 88 | 77.1% | 58.9% | 11.210 | 11.241 | 8.793 | 8.831 |
| **Outside TPC-H** | 356 | 85.5% | 69.5% | 21.954 | 21.856 | 15.695 | 15.718 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 82.4% | 68.3% | 5.604 | 4.120 | 18.472 | 28.139 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`eb348017212e45b3eb7f63cda49e84cfc27ab6f6`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-group-delivery/timings.md)
uses its own isolated run.
