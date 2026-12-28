# Worker eligibility for filtered membership builds

The [workflow trial](../shared-witness-inputs/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-ranked-payloads/README.md), average CPU use
changed from 84.3% to **84.6%** at four workers and from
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
| Parquet | 0.999 | 84.5% | 84.5% | 69.6% | 69.1% | 64 | 5 |
| Direct Vortex | 1.057 | 87.6% | 88.5% | 73.1% | 73.8% | 64 | 22 |
| ORC | 0.999 | 80.2% | 80.2% | 60.3% | 60.7% | 19 | 3 |
| Arrow IPC | 0.999 | 84.8% | 84.8% | 70.6% | 70.5% | 64 | 8 |
| **All inputs** | 1.015 | 84.3% | 84.6% | 68.3% | 68.5% | 211 | 38 |

Including setup once per session gave 83.1% and 66.6%. During
`collect()` the figures were 87.4% and 72.4%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 19.040 CPU
seconds over 18.009 elapsed seconds.

## Cost and scaling

Automatic finished 420 of 444 calls sooner than four workers.
Elapsed time fell by 27.2% and process CPU rose by 47.4%. Of the 24 slower
calls, 24 also used more CPU and added 0.025 s. Of those 24, 20 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.681 | 5.777 | 4.129 | 19.528 | 28.534 | 2.54× | 3.56× | 5 |
| Direct Vortex | 18.009 | 8.892 | 6.585 | 31.468 | 48.583 | 2.03× | 2.73× | 3 |
| ORC | 20.337 | 8.052 | 5.773 | 25.832 | 35.036 | 2.53× | 3.52× | 9 |
| Arrow IPC | 13.016 | 5.413 | 3.990 | 18.361 | 28.127 | 2.40× | 3.26× | 7 |
| **All inputs** | 66.042 | 28.134 | 20.477 | 95.189 | 140.281 | 2.35× | 3.23× | 24 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 416 | 2.980 | 401 | 4.488 |
| Collection, intermediate count | 4 | 0.101 | 19 | 0.519 |
| Collection, one worker | 24 | 0.291 | 24 | 0.296 |
| Declaration and export | 444 | 0.964 | 444 | 1.147 |
| **Whole calls** | **444** | **4.337** | **444** | **6.449** |

Direct Vortex Q04 is the clearest example of a faster call needing
more work. At four workers it fell from 142.34 to 71.55 ms while
process CPU rose from 209.86 to 294.21 ms. At automatic ten it fell
from 144.29 to 49.92 ms and CPU rose from 256.03 to 407.50 ms.
One worker took 169.19 and 170.76 ms respectively. The other 110
automatic calls on that input took 6.430 and 6.536 s in total. This
does not establish a general improvement from admitting these builds.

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
| Joins | 92.7% / 79.9% | 99.7% / 89.2% | 81.5% / 61.2% | 94.5% / 86.8% | 0.479 |
| Sets | 93.1% / 82.1% | 97.2% / 82.9% | 83.2% / 68.1% | 88.4% / 71.4% | 0.019 |
| Grouping | 90.9% / 77.6% | 90.4% / 79.5% | 80.1% / 58.4% | 91.0% / 76.7% | 0.624 |
| Filters | 93.2% / 78.2% | 88.4% / 81.2% | 78.8% / 58.6% | 90.1% / 78.9% | 0.089 |
| Distinct | 89.9% / 76.9% | 87.5% / 78.6% | 85.3% / 61.0% | 85.2% / 67.2% | 0.039 |
| Top-K | 85.7% / 71.1% | 86.9% / 67.3% | 84.5% / 69.6% | 92.5% / 78.6% | 0.354 |
| Wide scans | 91.6% / 81.7% | 24.6% / 9.8% | 88.4% / 81.8% | 87.2% / 74.7% | 0.175 |
| TPC-H | 79.5% / 62.6% | 86.8% / 71.1% | 81.2% / 60.7% | 81.0% / 65.3% | 2.149 |
| Lookups | 42.0% / 22.7% | 65.6% / 50.4% | 49.2% / 28.8% | 47.2% / 33.2% | 0.869 |
| Windows | 30.4% / 13.0% | 29.9% / 14.1% | 29.9% / 12.7% | 39.5% / 21.1% | 0.094 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.0% | 79.7% | 6.365 | 6.407 | 4.171 | 4.194 |
| Top-K | 36 | 86.9% | 70.9% | 2.366 | 2.419 | 1.647 | 1.668 |
| Grouping | 100 | 87.6% | 72.4% | 4.181 | 4.163 | 3.190 | 3.193 |
| Wide scans | 16 | 86.7% | 75.9% | 1.784 | 1.765 | 1.120 | 1.123 |
| Filters | 40 | 87.2% | 74.4% | 0.714 | 0.713 | 0.518 | 0.514 |
| Distinct | 20 | 87.2% | 71.8% | 0.261 | 0.263 | 0.193 | 0.192 |
| Lookups | 36 | 54.0% | 36.8% | 1.738 | 1.734 | 1.470 | 1.471 |
| Sets | 8 | 91.0% | 76.8% | 0.193 | 0.193 | 0.133 | 0.131 |
| Windows | 4 | 31.2% | 14.8% | 0.112 | 0.112 | 0.112 | 0.112 |
| TPC-H | 88 | 82.6% | 65.5% | 10.567 | 10.366 | 7.998 | 7.880 |
| **Outside TPC-H** | 356 | 85.7% | 70.4% | 17.714 | 17.768 | 12.554 | 12.598 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.5% | 69.1% | 5.002 | 3.569 | 16.898 | 24.673 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`f2d556c2b0380991ea0a7f93ce90369cc4916fc0`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-witness-inputs/timings.md)
uses its own isolated run.
