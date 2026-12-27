# CPU use with shared reductions from live readers

The [workflow trial](../shared-live-reductions/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-cutoff/README.md), average CPU use
changed from 83.8% to **83.8%** at four workers and from
65.7% to **66.4%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.5% | 84.7% | 69.7% | 69.6% | 61 | 2 |
| Direct Vortex | 1.053 | 88.9% | 89.0% | 71.5% | 71.3% | 70 | 2 |
| ORC | 0.999 | 76.8% | 78.9% | 56.2% | 58.4% | 16 | 1 |
| Arrow IPC | 0.998 | 84.1% | 80.6% | 65.2% | 65.9% | 56 | 7 |
| **All inputs** | 1.014 | 83.8% | 83.8% | 65.7% | 66.4% | 203 | 12 |

Including setup once per session gave 82.5% and 64.8%. During
`collect()` the figures were 86.2% and 69.6%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 20.926 CPU
seconds over 19.880 elapsed seconds.

## Cost and scaling

Automatic finished 400 of 444 calls sooner than four workers.
Elapsed time fell by 26.5% and process CPU rose by 45.6%. Of the 44 slower
calls, 43 also used more CPU and added 0.098 s. Of those 43, 36 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 16.031 | 6.343 | 4.647 | 21.477 | 32.343 | 2.53× | 3.45× | 8 |
| Direct Vortex | 19.880 | 11.006 | 8.073 | 39.186 | 57.535 | 1.81× | 2.46× | 15 |
| ORC | 21.480 | 8.852 | 6.496 | 27.933 | 37.941 | 2.43× | 3.31× | 11 |
| Arrow IPC | 14.228 | 6.286 | 4.667 | 20.272 | 30.733 | 2.26× | 3.05× | 9 |
| **All inputs** | 71.619 | 32.487 | 23.883 | 108.868 | 158.553 | 2.20× | 3.00× | 43 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 404 | 3.802 | 356 | 5.108 |
| Collection, intermediate count | 6 | 0.154 | 54 | 1.262 |
| Collection, one worker | 34 | 0.355 | 34 | 0.516 |
| Declaration and export | 444 | 0.960 | 444 | 1.141 |
| **Whole calls** | **444** | **5.270** | **444** | **8.028** |

Compared with the prior build, automatic ORC use went from 56.2% to
58.4%. IPC at four went from 84.1% to 80.6%. Each build ran once.
The helper requires a fixed-size exact summary and independent
physical ranges. A change on another path does not establish an
effect of the helper.

The only changes in peak operator count were on 25 automatic ORC
calls, comprising 17 joins and eight filters. Across those same calls,
engine time fell from 841.184 to 745.405 ms and SQL through Arrow
fell from 858.7 to 762.9 ms. Process CPU rose from 4.815 to 5.336 s.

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
| Joins | 93.3% / 79.9% | 99.2% / 88.2% | 81.2% / 61.6% | 92.8% / 83.9% | 0.563 |
| Filters | 92.8% / 76.6% | 99.1% / 49.4% | 78.2% / 58.7% | 89.7% / 75.6% | 0.179 |
| Top-K | 85.6% / 69.7% | 98.0% / 80.6% | 84.4% / 69.2% | 90.9% / 78.4% | 0.350 |
| Grouping | 92.6% / 79.9% | 93.7% / 79.1% | 77.2% / 55.2% | 90.4% / 76.3% | 0.804 |
| Sets | 91.6% / 80.4% | 94.6% / 77.5% | 73.9% / 62.8% | 88.0% / 56.3% | 0.034 |
| Wide scans | 91.9% / 81.7% | 24.6% / 9.5% | 89.6% / 82.2% | 75.0% / 70.2% | 0.215 |
| TPC-H | 78.3% / 63.9% | 82.2% / 64.7% | 79.3% / 56.6% | 74.2% / 59.9% | 2.715 |
| Distinct | 81.1% / 55.3% | 77.1% / 60.1% | 68.6% / 41.6% | 75.9% / 48.1% | 0.260 |
| Lookups | 42.8% / 22.8% | 55.6% / 35.7% | 49.4% / 28.8% | 45.0% / 25.0% | 1.054 |
| Windows | 30.5% / 13.2% | 30.2% / 14.0% | 29.8% / 12.8% | 41.4% / 20.7% | 0.094 |

Joins, filters and Top-K exceed 90% in the four-worker family totals.
None reaches it at ten. The automatic shortfall totals 6.266 s.
TPC-H includes a mix of operators. Its 2.715 s is the largest share.
Lookups follow at 1.054 s. Windows use the smallest fraction of the
grant but have one request per input.

For grouping, all 25 ORC statements reported peaks of five to seven
operator workers. The other 75 reported ten. ORC contributes 0.442 s
of the 0.804 s automatic grouping difference. On the other inputs
a full peak still leaves work to do. High-cardinality, text with
integer keys and two-key groups together account for 0.546 s across
the four inputs. Compare reader progress, partial-state ownership and
the ordered merge before attributing a difference to the format.

The [earlier trace](../worker-entire-study/README.md) distinguishes
inactive workers within a stage from work outside it. These clocks
alone cannot separate those causes.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.2% | 79.8% | 7.859 | 7.571 | 5.121 | 4.964 |
| Top-K | 36 | 90.6% | 75.1% | 3.117 | 3.083 | 2.133 | 2.110 |
| Grouping | 100 | 88.0% | 71.8% | 5.316 | 5.268 | 3.976 | 3.969 |
| Wide scans | 16 | 84.4% | 75.2% | 2.052 | 2.116 | 1.386 | 1.306 |
| Filters | 40 | 90.9% | 60.2% | 0.692 | 0.678 | 0.545 | 0.540 |
| Distinct | 20 | 75.3% | 50.8% | 0.726 | 0.725 | 0.599 | 0.597 |
| Lookups | 36 | 49.7% | 29.4% | 1.690 | 1.697 | 1.522 | 1.566 |
| Sets | 8 | 87.6% | 70.7% | 0.216 | 0.223 | 0.150 | 0.157 |
| Windows | 4 | 31.8% | 14.7% | 0.111 | 0.112 | 0.111 | 0.112 |
| TPC-H | 88 | 79.0% | 61.5% | 11.023 | 11.015 | 8.683 | 8.561 |
| **Outside TPC-H** | 356 | 86.2% | 69.1% | 21.779 | 21.473 | 15.544 | 15.322 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.4% | 69.3% | 5.494 | 4.037 | 18.555 | 27.957 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`551f4a626e3567679f3a30ae412be90cdb5775ba`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-live-reductions/timings.md)
uses its own isolated run.
