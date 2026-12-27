# CPU use with unordered integer positions

The [integer positions build](../shared-integer-build-positions/README.md)
verified 1,332 answers across 72 sessions. Compared with the
[previous check](../worker-scaling-nested/README.md), CPU use rose from
79.9% to **80.7%** at four workers and from 61.7% to **62.3%** on
automatic. Both settings remain below the target of about 90%.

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
| Parquet | 0.999 | 79.9% | 80.3% | 64.0% | 64.5% | 59 | 9 |
| Direct Vortex | 1.053 | 85.9% | 87.3% | 68.6% | 69.9% | 69 | 8 |
| ORC | 0.999 | 71.7% | 72.1% | 49.3% | 49.5% | 11 | 1 |
| Arrow IPC | 0.999 | 81.5% | 82.0% | 66.0% | 66.3% | 59 | 9 |
| **All inputs** | 1.014 | 79.9% | 80.7% | 61.7% | 62.3% | 198 | 27 |

Including setup once per session gave 79.5% and 60.9%. Inside
`collect()` the averages were 82.8% and 65.0%. All 444 one-worker
calls reported one source and one operator worker. Direct Vortex used
21.061 process CPU seconds in 20.004 elapsed seconds at this setting.
Process CPU includes auxiliary threads. The worker count describes
admission, while the clock measures work across the entire process.

## Cost and scaling

Automatic finished 382 calls sooner than four workers. Across the
444 calls the elapsed total fell by 24.4% and process CPU increased by
45.9%. The 62 calls that took longer and used more CPU added 0.156 s.
Of these, 47 were outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 16.048 | 6.618 | 4.983 | 21.251 | 32.124 | 2.42× | 3.22× | 13 |
| Direct Vortex | 20.004 | 11.437 | 8.431 | 39.934 | 58.895 | 1.75× | 2.37× | 17 |
| ORC | 21.600 | 9.528 | 7.329 | 27.463 | 36.258 | 2.27× | 2.95× | 20 |
| Arrow IPC | 14.265 | 6.228 | 4.803 | 20.431 | 31.861 | 2.29× | 2.97× | 12 |
| **All inputs** | 71.916 | 33.811 | 25.546 | 109.079 | 159.137 | 2.13× | 2.82× | 62 |

## Where workers still go idle

For each interval, subtract process CPU seconds divided by the lane
limit from elapsed seconds. This measures unused capacity in equivalent
elapsed seconds. It cannot identify the cause of a stall or predict a
speedup. The reported operator count is the highest observed count for
the request. It does not measure sustained activity.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 388 | 4.489 | 317 | 5.293 |
| Collection, intermediate count | 4 | 0.128 | 75 | 1.921 |
| Collection, one worker | 52 | 0.966 | 52 | 1.280 |
| Declaration and export | 444 | 0.958 | 444 | 1.139 |
| **Whole calls** | **444** | **6.541** | **444** | **9.632** |

The 317 calls reaching ten operator workers averaged 7.24 active
cores in collection. TPC-H accounted for 3.614 s of their unused
capacity. The 75 calls reporting two through nine operator workers
included 0.668 s of unused capacity in joins and 0.585 s in grouping.
All eight set and four window calls still used one operator worker.

Across the four inputs the 12 Q03, Q05 and Q10 calls took 1.973 s
at four workers and 1.625 s on automatic, down from 2.260 and 1.920 s.
The four Q18 calls on automatic used 2.99 cores on average, up from
2.63, while elapsed time fell from 0.774 to 0.632 s. These are subsets
of the totals below. The operator counts cannot localize the remaining
serial sections.

## Whole requests by family

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 89.7% | 75.9% | 7.691 | 7.651 | 5.039 | 5.057 |
| Top-K | 36 | 91.5% | 78.6% | 3.359 | 3.364 | 2.498 | 2.509 |
| Grouping | 100 | 86.0% | 70.1% | 5.266 | 5.235 | 3.950 | 3.974 |
| Wide scans | 16 | 88.0% | 77.3% | 2.041 | 2.028 | 1.270 | 1.272 |
| Filters | 40 | 87.5% | 55.5% | 0.687 | 0.688 | 0.558 | 0.564 |
| Distinct | 20 | 73.7% | 48.4% | 0.721 | 0.725 | 0.606 | 0.611 |
| Lookups | 36 | 50.7% | 31.9% | 1.686 | 1.678 | 1.471 | 1.478 |
| Sets | 8 | 34.1% | 16.3% | 0.538 | 0.538 | 0.526 | 0.530 |
| Windows | 4 | 26.9% | 11.5% | 0.220 | 0.223 | 0.220 | 0.221 |
| TPC-H | 88 | 75.4% | 55.1% | 12.134 | 11.682 | 9.812 | 9.331 |
| **Outside TPC-H** | 356 | 83.4% | 66.4% | 22.209 | 22.129 | 16.139 | 16.215 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 79.4% | 63.5% | 5.776 | 4.366 | 18.354 | 27.704 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`51b3e53cb0de8caa6e671fc15b206f51badb27a3`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-integer-build-positions/timings.md)
uses its own isolated run.
