# CPU use with shared membership probes

The [workflow trial](../shared-probe-partitions/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-windows/README.md), average CPU use
held at **82.9%** at four workers and fell from 65.8% to **65.5%**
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
| Parquet | 0.999 | 83.7% | 83.7% | 69.0% | 68.3% | 62 | 6 |
| Direct Vortex | 1.060 | 88.3% | 88.2% | 72.1% | 71.2% | 69 | 9 |
| ORC | 0.999 | 75.6% | 75.9% | 54.4% | 55.1% | 11 | 1 |
| Arrow IPC | 0.999 | 83.2% | 83.3% | 68.4% | 67.9% | 62 | 9 |
| **All inputs** | 1.016 | 82.9% | 82.9% | 65.8% | 65.5% | 204 | 25 |

Including setup once per session gave 81.7% and 63.9%. During
`collect()` the figures were 85.3% and 68.5%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 21.214 CPU
seconds over 20.005 elapsed seconds.

## Cost and scaling

Automatic finished 404 of 444 calls sooner than four workers.
Elapsed time fell by 25.1% and process CPU rose by 47.9%. All 40 slower
calls also used more CPU. They added 0.119 s and 31 of them were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 16.033 | 6.435 | 4.793 | 21.545 | 32.714 | 2.49× | 3.35× | 10 |
| Direct Vortex | 20.005 | 11.208 | 8.406 | 39.542 | 59.833 | 1.78× | 2.38× | 12 |
| ORC | 21.574 | 9.331 | 6.958 | 28.312 | 38.320 | 2.31× | 3.10× | 12 |
| Arrow IPC | 14.321 | 6.192 | 4.693 | 20.645 | 31.850 | 2.31× | 3.05× | 6 |
| **All inputs** | 71.932 | 33.166 | 24.850 | 110.043 | 162.717 | 2.17× | 2.89× | 40 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 403 | 4.136 | 331 | 5.233 |
| Collection, intermediate count | 4 | 0.110 | 76 | 1.560 |
| Collection, one worker | 37 | 0.450 | 37 | 0.635 |
| Declaration and export | 444 | 0.960 | 444 | 1.151 |
| **Whole calls** | **444** | **5.655** | **444** | **8.579** |

Across all four inputs, the Q16 collection interval at four workers
fell from 308.7 to 289.8 ms. Average active cores rose from 1.40
to 1.73. At automatic the interval fell from 316.0 to 286.6 ms
and average cores rose from 1.74 to 2.32. Process CPU on those
automatic calls rose from 551.1 to 665.1 ms.

Across the whole workload, the 331 calls that reached ten operator
workers averaged 7.31 cores during collection. TPC-H accounted for
3.308 s of the unused capacity in that group. Of the 1.560 s on calls
using two to nine operator workers, 0.596 s came from joins and
0.441 s from grouping. The observed probe gain did not raise overall
utilization.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 90.4% | 76.3% | 7.775 | 7.683 | 5.073 | 5.120 |
| Top-K | 36 | 92.0% | 78.8% | 3.345 | 3.394 | 2.521 | 2.524 |
| Grouping | 100 | 87.8% | 73.3% | 5.296 | 5.263 | 3.930 | 3.917 |
| Wide scans | 16 | 88.2% | 75.2% | 2.027 | 2.086 | 1.293 | 1.307 |
| Filters | 40 | 90.2% | 60.4% | 0.680 | 0.682 | 0.539 | 0.556 |
| Distinct | 20 | 75.2% | 50.9% | 0.725 | 0.725 | 0.594 | 0.594 |
| Lookups | 36 | 50.6% | 31.6% | 1.684 | 1.693 | 1.486 | 1.497 |
| Sets | 8 | 89.2% | 74.3% | 0.218 | 0.215 | 0.148 | 0.149 |
| Windows | 4 | 31.2% | 14.5% | 0.111 | 0.114 | 0.112 | 0.113 |
| TPC-H | 88 | 77.2% | 58.2% | 11.247 | 11.312 | 8.820 | 9.073 |
| **Outside TPC-H** | 356 | 85.9% | 69.6% | 21.862 | 21.854 | 15.697 | 15.778 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 83.4% | 67.8% | 5.581 | 4.167 | 18.608 | 28.263 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`edefa0eafb65c0d9450655f0b99a338fb56a6410`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-probe-partitions/timings.md)
uses its own isolated run.
