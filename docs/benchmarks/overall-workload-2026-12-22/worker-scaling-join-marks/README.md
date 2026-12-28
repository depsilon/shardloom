# Shared membership and duplicate boundaries

The [workflow trial](../shared-join-marks/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-ranked-payloads/README.md), average CPU use
changed from 84.3% to **84.7%** at four workers and from
68.3% to **68.5%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.5% | 85.1% | 69.6% | 70.4% | 64 | 6 |
| Direct Vortex | 1.060 | 87.6% | 87.9% | 73.1% | 72.8% | 65 | 17 |
| ORC | 0.999 | 80.2% | 80.5% | 60.3% | 60.6% | 18 | 3 |
| Arrow IPC | 0.999 | 84.8% | 85.0% | 70.6% | 71.0% | 64 | 6 |
| **All inputs** | 1.016 | 84.3% | 84.7% | 68.3% | 68.5% | 211 | 32 |

Including setup once per session gave 83.3% and 66.6%. During
`collect()` the figures were 87.6% and 72.5%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 19.192 CPU
seconds over 18.103 elapsed seconds.

## Cost and scaling

Automatic finished 415 of 444 calls sooner than four workers.
Elapsed time fell by 28.0% and process CPU rose by 45.6%. Of the 29 slower
calls, 28 also used more CPU and added 0.016 s. Of those 28, 22 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.818 | 5.761 | 4.163 | 19.617 | 29.324 | 2.57× | 3.56× | 7 |
| Direct Vortex | 18.103 | 9.174 | 6.532 | 32.267 | 47.567 | 1.97× | 2.77× | 3 |
| ORC | 20.272 | 7.983 | 5.748 | 25.702 | 34.852 | 2.54× | 3.53× | 11 |
| Arrow IPC | 12.981 | 5.393 | 3.930 | 18.342 | 27.902 | 2.41× | 3.30× | 7 |
| **All inputs** | 66.174 | 28.311 | 20.372 | 95.928 | 139.645 | 2.34× | 3.25× | 28 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 416 | 2.969 | 401 | 4.444 |
| Collection, intermediate count | 4 | 0.101 | 19 | 0.517 |
| Collection, one worker | 24 | 0.289 | 24 | 0.294 |
| Declaration and export | 444 | 0.970 | 444 | 1.153 |
| **Whole calls** | **444** | **4.329** | **444** | **6.407** |

The four join shapes whose ordered index shrank in the independent
controls were Q03, Q05, Q10 and Q18. Across all 16 automatic calls for
these shapes, SQL through Arrow fell from 1,760.7 to 1,588.4 ms, process
CPU from 8,892.8 to 8,732.0 ms and caller CPU from 1,086.2 to 932.9 ms.
Each of the four improved when pooled across inputs. With four
workers these calls took 2,125.6 ms against 2,279.4 ms. The one-worker
control rose from 5,380.5 to 5,414.3 ms. These are subsets of the worker
check. The separate scored workflow includes every statement and
retains the ORC and direct Vortex losses.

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
| Joins | 93.0% / 80.9% | 99.5% / 89.5% | 81.7% / 60.3% | 94.1% / 87.3% | 0.478 |
| Sets | 93.2% / 80.1% | 97.8% / 82.6% | 82.8% / 71.2% | 87.7% / 71.6% | 0.019 |
| Distinct | 90.3% / 75.9% | 88.1% / 80.1% | 85.6% / 61.0% | 85.7% / 65.8% | 0.039 |
| Grouping | 91.3% / 77.5% | 90.2% / 79.5% | 79.7% / 58.6% | 90.9% / 76.3% | 0.626 |
| Filters | 93.0% / 77.6% | 88.5% / 81.4% | 78.6% / 57.4% | 90.1% / 75.2% | 0.095 |
| Top-K | 85.6% / 71.9% | 87.0% / 68.0% | 84.5% / 69.5% | 92.5% / 79.4% | 0.342 |
| Wide scans | 91.7% / 81.1% | 24.6% / 9.8% | 87.9% / 80.6% | 86.1% / 72.8% | 0.191 |
| TPC-H | 80.7% / 65.7% | 85.6% / 68.3% | 82.4% / 61.2% | 82.4% / 66.5% | 2.108 |
| Lookups | 42.2% / 22.7% | 65.6% / 51.0% | 49.1% / 28.8% | 46.8% / 33.6% | 0.864 |
| Windows | 30.5% / 13.0% | 29.9% / 14.0% | 29.8% / 12.7% | 39.3% / 20.1% | 0.094 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.0% | 79.8% | 6.365 | 6.449 | 4.171 | 4.206 |
| Top-K | 36 | 86.9% | 71.3% | 2.366 | 2.370 | 1.647 | 1.649 |
| Grouping | 100 | 87.4% | 72.4% | 4.181 | 4.170 | 3.190 | 3.198 |
| Wide scans | 16 | 86.3% | 74.9% | 1.784 | 1.783 | 1.120 | 1.135 |
| Filters | 40 | 87.2% | 73.5% | 0.714 | 0.716 | 0.518 | 0.519 |
| Distinct | 20 | 87.6% | 71.9% | 0.261 | 0.262 | 0.193 | 0.192 |
| Lookups | 36 | 53.9% | 37.0% | 1.738 | 1.743 | 1.470 | 1.467 |
| Sets | 8 | 91.0% | 77.1% | 0.193 | 0.195 | 0.133 | 0.133 |
| Windows | 4 | 31.2% | 14.6% | 0.112 | 0.111 | 0.112 | 0.112 |
| TPC-H | 88 | 83.1% | 65.6% | 10.567 | 10.511 | 7.998 | 7.761 |
| **Outside TPC-H** | 356 | 85.7% | 70.4% | 17.714 | 17.800 | 12.554 | 12.610 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 85.1% | 70.5% | 4.986 | 3.612 | 16.966 | 25.446 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`2b28fd766c433d181c1a53549341f30a4b79add6`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-join-marks/timings.md)
uses its own isolated run.
