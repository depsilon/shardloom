# Workers on filtered scans and exact totals

The [workflow trial](../shared-filtered-consumers/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-native-providers/README.md), average CPU use
changed from 85.2% to **85.4%** at four workers and from
68.4% to **68.9%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.5% | 84.6% | 69.4% | 69.1% | 64 | 6 |
| Direct Vortex | 1.059 | 89.7% | 90.4% | 73.3% | 75.4% | 79 | 26 |
| ORC | 0.999 | 80.3% | 80.3% | 60.4% | 60.3% | 17 | 3 |
| Arrow IPC | 0.999 | 84.7% | 84.8% | 70.4% | 69.5% | 64 | 8 |
| **All inputs** | 1.016 | 85.2% | 85.4% | 68.4% | 68.9% | 224 | 43 |

Including setup once per session gave 84.0% and 67.0%. During
`collect()` the figures were 88.2% and 72.8%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 19.590 CPU
seconds over 18.503 elapsed seconds.

## Cost and scaling

Automatic finished 419 of 444 calls sooner than four workers.
Elapsed time fell by 27.9% and process CPU rose by 45.4%. Of the 25 slower
calls, 25 also used more CPU and added 0.031 s. Of those 25, 22 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.674 | 5.807 | 4.164 | 19.641 | 28.786 | 2.53× | 3.52× | 8 |
| Direct Vortex | 18.503 | 9.935 | 7.125 | 35.925 | 53.736 | 1.86× | 2.60× | 4 |
| ORC | 20.250 | 7.986 | 5.766 | 25.650 | 34.771 | 2.54× | 3.51× | 8 |
| Arrow IPC | 12.947 | 5.369 | 3.924 | 18.204 | 27.277 | 2.41× | 3.30× | 5 |
| **All inputs** | 66.374 | 29.097 | 20.980 | 99.421 | 144.570 | 2.28× | 3.16× | 25 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 416 | 2.881 | 401 | 4.548 |
| Collection, intermediate count | 4 | 0.102 | 19 | 0.526 |
| Collection, one worker | 24 | 0.286 | 24 | 0.293 |
| Declaration and export | 444 | 0.972 | 444 | 1.155 |
| **Whole calls** | **444** | **4.241** | **444** | **6.523** |

## Which requests changed grants

The only changes in reported source or operator workers were on direct
Vortex. All ten filter requests already used parallel readers. At four
workers their reductions moved from one operator worker to four. Four
lookups moved from one reader to four and still used one ordered consumer.
At automatic ten, all ten filters reported ten operator workers. Three
lookups used ten readers and the fourth used six. All other grant pairs
matched the parent on the same request and setting.

| Filter requests on direct Vortex | Prior engine, ms | Trial engine, ms | Prior SQL through Arrow CPU, ms | Trial SQL through Arrow CPU, ms |
| --- | ---: | ---: | ---: | ---: |
| One | 377.97 | 380.52 | 513.65 | 518.80 |
| Four | 248.14 | 354.71 | 1038.19 | 1503.92 |
| Automatic | 227.81 | 246.87 | 1296.15 | 2274.29 |

Every four-worker filter took longer in the engine. The small change at
one worker helps distinguish the altered execution path from the fixture.
More active cores did not make these calls faster. Check the number of
physical reads, the hidden predicate inputs and the delivered page size
before accepting this as a scaling gain.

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
| Distinct | 90.1% / 74.1% | 105.3% / 84.8% | 85.1% / 61.6% | 85.2% / 66.1% | 0.036 |
| Filters | 93.0% / 76.7% | 101.9% / 87.0% | 78.3% / 59.2% | 89.6% / 77.1% | 0.079 |
| Joins | 92.7% / 79.3% | 100.2% / 89.5% | 81.6% / 61.2% | 94.9% / 86.3% | 0.489 |
| Top-K | 85.6% / 71.2% | 100.3% / 86.1% | 84.5% / 68.6% | 92.1% / 80.3% | 0.266 |
| Sets | 93.0% / 80.2% | 96.1% / 85.8% | 82.7% / 66.3% | 88.2% / 71.7% | 0.020 |
| Grouping | 91.2% / 76.7% | 94.1% / 81.3% | 80.4% / 58.4% | 90.8% / 76.6% | 0.626 |
| Wide scans | 91.6% / 81.7% | 24.6% / 9.8% | 87.9% / 81.6% | 86.7% / 72.8% | 0.181 |
| TPC-H | 79.5% / 63.6% | 84.0% / 68.7% | 81.5% / 60.0% | 81.1% / 62.6% | 2.255 |
| Lookups | 42.2% / 22.5% | 65.4% / 50.8% | 49.5% / 28.3% | 46.5% / 33.0% | 0.869 |
| Windows | 30.0% / 13.0% | 29.8% / 14.0% | 29.9% / 12.8% | 39.2% / 20.0% | 0.094 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.4% | 79.6% | 6.524 | 6.481 | 4.208 | 4.223 |
| Top-K | 36 | 91.9% | 77.4% | 2.828 | 2.830 | 1.908 | 1.900 |
| Grouping | 100 | 89.2% | 73.2% | 4.401 | 4.400 | 3.376 | 3.357 |
| Wide scans | 16 | 86.5% | 75.5% | 1.772 | 1.782 | 1.129 | 1.126 |
| Filters | 40 | 93.4% | 77.4% | 0.686 | 0.794 | 0.542 | 0.565 |
| Distinct | 20 | 95.1% | 74.5% | 0.291 | 0.296 | 0.213 | 0.212 |
| Lookups | 36 | 53.9% | 36.6% | 1.703 | 1.733 | 1.494 | 1.466 |
| Sets | 8 | 91.0% | 77.4% | 0.215 | 0.214 | 0.144 | 0.143 |
| Windows | 4 | 31.1% | 14.6% | 0.113 | 0.112 | 0.113 | 0.112 |
| TPC-H | 88 | 81.8% | 64.2% | 10.478 | 10.455 | 7.957 | 7.877 |
| **Outside TPC-H** | 356 | 87.4% | 71.7% | 18.532 | 18.642 | 13.127 | 13.103 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.5% | 69.0% | 5.030 | 3.615 | 17.003 | 24.947 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`ce40dcad6853561b4a0d9e11e5c9afbeb042a6d4`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-filtered-consumers/timings.md)
uses its own isolated run.
