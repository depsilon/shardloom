# CPU use with shared readers

The [workflow trial](../shared-range-pipeline/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-windows/README.md), average CPU use
changed from 82.9% to **83.3%** at four workers and from
65.8% to **66.4%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 83.7% | 83.7% | 69.0% | 68.9% | 61 | 7 |
| Direct Vortex | 1.056 | 88.3% | 88.5% | 72.1% | 71.8% | 69 | 9 |
| ORC | 0.999 | 75.6% | 76.7% | 54.4% | 56.9% | 12 | 2 |
| Arrow IPC | 0.999 | 83.2% | 83.2% | 68.4% | 68.1% | 62 | 6 |
| **All inputs** | 1.015 | 82.9% | 83.3% | 65.8% | 66.4% | 204 | 24 |

Including setup once per session gave 82.1% and 64.8%. During
`collect()` the figures were 85.7% and 69.5%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 21.005 CPU
seconds over 19.888 elapsed seconds.

## Cost and scaling

Automatic finished 397 of 444 calls sooner than four workers.
Elapsed time fell by 26.4% and process CPU rose by 46.6%. Of the 47 slower
calls, 47 also used more CPU and added 0.106 s. Of those 47, 37 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 16.004 | 6.352 | 4.660 | 21.273 | 32.116 | 2.52× | 3.43× | 13 |
| Direct Vortex | 19.888 | 11.238 | 8.257 | 39.775 | 59.286 | 1.77× | 2.41× | 15 |
| ORC | 21.410 | 9.143 | 6.693 | 28.062 | 38.056 | 2.34× | 3.20× | 11 |
| Arrow IPC | 14.182 | 6.123 | 4.563 | 20.377 | 31.087 | 2.32× | 3.11× | 8 |
| **All inputs** | 71.484 | 32.856 | 24.172 | 109.486 | 160.546 | 2.18× | 2.96× | 47 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 403 | 3.966 | 331 | 4.870 |
| Collection, intermediate count | 4 | 0.128 | 76 | 1.487 |
| Collection, one worker | 37 | 0.432 | 37 | 0.622 |
| Declaration and export | 444 | 0.957 | 444 | 1.138 |
| **Whole calls** | **444** | **5.485** | **444** | **8.118** |

ORC moved from 54.4% to 56.9% on automatic. The 111 ORC calls
took 6.693 s, down from 6.970 s, while process CPU time rose
from 37.925 to 38.056 s. The other three automatic percentages
each changed by less than half a point. The separate 111-call
Parquet workflow decision dropped the change.

The number of automatic calls that reached the full operator
grant stayed at 331. Those calls averaged 7.42 cores during
collection and accounted for 4.870 s of unused capacity in that
interval. The 76 calls that used two to nine operator workers
accounted for another 1.487 s, down from 1.612 s. A reader
can occupy a worker without creating another operator state.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 91.1% | 78.0% | 7.775 | 7.667 | 5.073 | 4.993 |
| Top-K | 36 | 92.1% | 79.2% | 3.345 | 3.357 | 2.521 | 2.494 |
| Grouping | 100 | 88.8% | 73.9% | 5.296 | 5.210 | 3.930 | 3.873 |
| Wide scans | 16 | 88.0% | 77.0% | 2.027 | 2.026 | 1.293 | 1.272 |
| Filters | 40 | 90.2% | 60.7% | 0.680 | 0.682 | 0.539 | 0.538 |
| Distinct | 20 | 76.2% | 50.9% | 0.725 | 0.714 | 0.594 | 0.595 |
| Lookups | 36 | 50.4% | 31.9% | 1.684 | 1.678 | 1.486 | 1.482 |
| Sets | 8 | 89.3% | 75.5% | 0.218 | 0.210 | 0.148 | 0.149 |
| Windows | 4 | 31.3% | 14.6% | 0.111 | 0.111 | 0.112 | 0.112 |
| TPC-H | 88 | 77.3% | 59.0% | 11.247 | 11.200 | 8.820 | 8.664 |
| **Outside TPC-H** | 356 | 86.4% | 70.6% | 21.862 | 21.656 | 15.697 | 15.508 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 83.3% | 68.5% | 5.503 | 4.051 | 18.342 | 27.768 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`f71a427bf5e62a45a82487bf4a0d51c7c8a14699`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-range-pipeline/timings.md)
uses its own isolated run.
