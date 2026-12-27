# CPU use with filtered join workers

The [filtered build](../shared-filtered-build-workers/README.md) verified
1,332 answers in 72 sessions. Against the
[previous check](../worker-scaling-positions/README.md), CPU use
rose from 80.7% to **80.9%** at four workers and from 62.3% to
**63.0%** on automatic. Both settings remain below the target of 90%.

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
| Parquet | 0.999 | 80.3% | 80.5% | 64.5% | 64.8% | 59 | 7 |
| Direct Vortex | 1.057 | 87.3% | 87.8% | 69.9% | 70.7% | 70 | 12 |
| ORC | 0.999 | 72.1% | 72.1% | 49.5% | 50.0% | 11 | 3 |
| Arrow IPC | 0.999 | 82.0% | 82.1% | 66.3% | 67.3% | 60 | 9 |
| **All inputs** | 1.015 | 80.7% | 80.9% | 62.3% | 63.0% | 200 | 31 |

Including setup once per session gave 79.8% and 61.5%. Inside
`collect()` the averages were 83.1% and 65.7%. All 444 one-worker
calls reported one source worker and one operator worker. Direct Vortex
used 21.059 process CPU seconds in 19.925 elapsed seconds at this
setting. Process CPU also includes any work on auxiliary threads.

## Cost and scaling

Automatic finished 392 calls sooner than four workers. Across the
444 calls the elapsed total fell by 24.9% and process CPU increased by
46.1%. The 52 calls that took longer and used more CPU added 0.130 s.
Of these, 42 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.939 | 6.603 | 4.949 | 21.269 | 32.080 | 2.41× | 3.22× | 9 |
| Direct Vortex | 19.925 | 11.442 | 8.416 | 40.172 | 59.468 | 1.74× | 2.37× | 18 |
| ORC | 21.478 | 9.499 | 7.281 | 27.397 | 36.378 | 2.26× | 2.95× | 15 |
| Arrow IPC | 14.175 | 6.194 | 4.691 | 20.350 | 31.587 | 2.29× | 3.02× | 10 |
| **All inputs** | 71.517 | 33.737 | 25.337 | 109.188 | 159.512 | 2.12× | 2.82× | 52 |

## Where workers still go idle

For each interval, subtract process CPU seconds divided by the lane
limit from elapsed seconds. This measures unused capacity in equivalent
elapsed seconds. It cannot identify the cause of a stall or predict a
speedup. The reported operator count is the highest observed count for
the request. It does not measure sustained activity.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 388 | 4.390 | 317 | 5.099 |
| Collection, intermediate count | 4 | 0.128 | 75 | 1.874 |
| Collection, one worker | 52 | 0.963 | 52 | 1.275 |
| Declaration and export | 444 | 0.959 | 444 | 1.139 |
| **Whole calls** | **444** | **6.440** | **444** | **9.386** |

The 317 calls reaching ten operator workers averaged 7.32 active
cores in collection. TPC-H accounted for 3.438 s of their unused
capacity. Of the 75 calls reporting two through nine workers, joins
accounted for 0.668 s of unused capacity and grouping for 0.581 s.
All eight set and four window requests reported one operator worker.

Across the four inputs the eight Q13 and Q22 calls took 0.498 s at
four workers and 0.456 s on automatic, down from 0.695 and 0.674 s.
On automatic, CPU cost fell from 1.693 to 0.984 s for those calls
and average active cores fell from 2.51 to 2.16. Lower work per answer
can reduce utilization even as it improves response time.

## Whole requests by family

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 89.8% | 76.0% | 7.651 | 7.754 | 5.057 | 5.073 |
| Top-K | 36 | 91.9% | 78.8% | 3.364 | 3.353 | 2.509 | 2.515 |
| Grouping | 100 | 86.1% | 70.2% | 5.235 | 5.255 | 3.974 | 3.956 |
| Wide scans | 16 | 87.9% | 77.4% | 2.028 | 2.029 | 1.272 | 1.267 |
| Filters | 40 | 88.0% | 56.4% | 0.688 | 0.686 | 0.564 | 0.552 |
| Distinct | 20 | 73.8% | 48.6% | 0.725 | 0.726 | 0.611 | 0.606 |
| Lookups | 36 | 50.6% | 32.0% | 1.678 | 1.673 | 1.478 | 1.473 |
| Sets | 8 | 34.2% | 16.5% | 0.538 | 0.539 | 0.530 | 0.527 |
| Windows | 4 | 26.9% | 11.5% | 0.223 | 0.222 | 0.221 | 0.224 |
| TPC-H | 88 | 75.8% | 56.5% | 11.682 | 11.501 | 9.331 | 9.144 |
| **Outside TPC-H** | 356 | 83.6% | 66.6% | 22.129 | 22.236 | 16.215 | 16.193 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 79.7% | 63.9% | 5.761 | 4.334 | 18.360 | 27.696 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`2eb8588ea5940b802134ee33d195e97c11dae51d`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-filtered-build-workers/timings.md)
uses its own isolated run.
