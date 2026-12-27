# CPU use after sharing completed inputs

The [nested input build](../shared-prefilled-ranges/README.md)
verified 1,332 answers across 72 sessions. CPU use rose from 79.5% to
**79.9%** at four workers and from 61.1% to **61.7%** on automatic.
The goal of about 90% on both settings remains open. The comparison
is with the [previous measured build](../worker-scaling-joins/README.md).
The [ordered directory trial](../shared-join-directories/README.md)
did not enter this build.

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
| Parquet | 0.999 | 79.2% | 79.9% | 62.4% | 64.0% | 59 | 7 |
| Direct Vortex | 1.059 | 86.0% | 85.9% | 68.6% | 68.6% | 69 | 8 |
| ORC | 0.999 | 71.3% | 71.7% | 48.7% | 49.3% | 11 | 3 |
| Arrow IPC | 0.999 | 80.7% | 81.5% | 65.2% | 66.0% | 62 | 7 |
| **All inputs** | 1.016 | 79.5% | 79.9% | 61.1% | 61.7% | 201 | 25 |

Including setup once per session gave 78.8% and 60.4%. Inside
`collect()` the averages were 82.1% and 64.4%. Engine measurements
record elapsed time only. At a one-worker limit, all 444 calls reported
one source and one operator worker. Direct Vortex used 21.193 process
CPU seconds over 20.012 elapsed seconds. The timers include auxiliary
threads and cannot attribute their activity to a particular task.

## Cost and scaling

Automatic completed 390 calls sooner than four workers. Across the
444 calls the elapsed total fell by 24.4% and process CPU increased by
45.9%. Of the 53 calls that took longer and used more CPU, 38 were
outside TPC-H. These 53 added 0.158 s in total.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 16.160 | 6.798 | 5.091 | 21.727 | 32.590 | 2.38× | 3.17× | 9 |
| Direct Vortex | 20.012 | 11.579 | 8.646 | 39.803 | 59.311 | 1.73× | 2.31× | 17 |
| ORC | 21.557 | 9.628 | 7.401 | 27.605 | 36.469 | 2.24× | 2.91× | 16 |
| Arrow IPC | 14.366 | 6.338 | 4.812 | 20.661 | 31.781 | 2.27× | 2.99× | 11 |
| **All inputs** | 72.095 | 34.344 | 25.951 | 109.796 | 160.151 | 2.10× | 2.78× | 53 |

## Where workers still go idle

For each interval, subtract process CPU seconds divided by the lane
limit from elapsed seconds. This measures unused capacity in equivalent
elapsed seconds. It cannot identify the cause of a stall or predict a
speedup. The reported operator count is the highest observed count for
the request. It does not measure sustained activity.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 388 | 4.841 | 317 | 5.624 |
| Collection, intermediate count | 4 | 0.130 | 75 | 1.914 |
| Collection, one worker | 52 | 0.965 | 52 | 1.266 |
| Declaration and export | 444 | 0.959 | 444 | 1.131 |
| **Whole calls** | **444** | **6.894** | **444** | **9.936** |

The 317 automatic calls reaching ten operator workers averaged 7.13
cores in collection. TPC-H accounts for 3.968 s of their 5.624 s of
unused capacity. For intermediate counts the largest components were
joins (0.670 s) and grouping (0.579 s). Check uneven source ranges
and caller-owned completion before increasing the number of tasks.
All set and window calls still reported one operator worker.

Across the four Q11 calls, elapsed time fell from 239.8 to 89.9 ms
at four workers and from 237.9 to 80.6 ms on automatic. CPU use went
from 28.4% to 53.3% and from 12.5% to 33.3%. All four inputs now
report multiple workers. This is a subset of the totals below.

## Whole requests by family

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 89.6% | 76.0% | 7.689 | 7.691 | 5.059 | 5.039 |
| Top-K | 36 | 91.7% | 78.4% | 3.360 | 3.359 | 2.509 | 2.498 |
| Grouping | 100 | 86.1% | 70.2% | 5.237 | 5.266 | 3.944 | 3.950 |
| Wide scans | 16 | 88.2% | 77.5% | 2.036 | 2.041 | 1.272 | 1.270 |
| Filters | 40 | 87.4% | 56.3% | 0.687 | 0.687 | 0.554 | 0.558 |
| Distinct | 20 | 74.1% | 48.7% | 0.721 | 0.721 | 0.599 | 0.606 |
| Lookups | 36 | 50.5% | 32.2% | 1.690 | 1.686 | 1.484 | 1.471 |
| Sets | 8 | 34.2% | 16.4% | 0.540 | 0.538 | 0.540 | 0.526 |
| Windows | 4 | 27.0% | 11.6% | 0.220 | 0.220 | 0.220 | 0.220 |
| TPC-H | 88 | 73.5% | 53.7% | 12.322 | 12.134 | 10.073 | 9.812 |
| **Outside TPC-H** | 356 | 83.4% | 66.6% | 22.179 | 22.209 | 16.180 | 16.139 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 79.0% | 62.9% | 5.935 | 4.478 | 18.748 | 28.155 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`275e1a1aa25feccadafd9cb7607f1ad40c75ef8f`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-prefilled-ranges/timings.md)
uses its own isolated run.
