# CPU use with larger reduction inputs

The [workflow trial](../shared-reduction-input/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-pages/README.md), average CPU use
changed from 85.0% to **84.7%** at four workers and from
68.0% to **68.2%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.9% | 84.3% | 70.2% | 70.0% | 64 | 5 |
| Direct Vortex | 1.059 | 89.7% | 89.4% | 72.7% | 72.4% | 74 | 8 |
| ORC | 0.999 | 79.9% | 79.7% | 60.1% | 60.2% | 19 | 4 |
| Arrow IPC | 0.999 | 83.4% | 83.7% | 68.2% | 69.9% | 61 | 7 |
| **All inputs** | 1.016 | 85.0% | 84.7% | 68.0% | 68.2% | 218 | 24 |

Including setup once per session gave 83.4% and 66.4%. During
`collect()` the figures were 87.4% and 71.7%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 20.153 CPU
seconds over 19.038 elapsed seconds.

## Cost and scaling

Automatic finished 412 of 444 calls sooner than four workers.
Elapsed time fell by 26.9% and process CPU rose by 47.0%. Of the 32 slower
calls, 32 also used more CPU and added 0.050 s. Of those 32, 26 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.976 | 5.834 | 4.264 | 19.676 | 29.850 | 2.57× | 3.51× | 6 |
| Direct Vortex | 19.038 | 10.624 | 7.717 | 37.974 | 55.902 | 1.79× | 2.47× | 8 |
| ORC | 20.383 | 8.155 | 5.971 | 26.000 | 35.942 | 2.50× | 3.41× | 11 |
| Arrow IPC | 13.114 | 5.506 | 4.062 | 18.435 | 28.392 | 2.38× | 3.23× | 7 |
| **All inputs** | 67.511 | 30.119 | 22.014 | 102.084 | 150.086 | 2.24× | 3.07× | 32 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 404 | 3.139 | 389 | 4.772 |
| Collection, intermediate count | 6 | 0.148 | 21 | 0.590 |
| Collection, one worker | 34 | 0.346 | 34 | 0.501 |
| Declaration and export | 444 | 0.966 | 444 | 1.143 |
| **Whole calls** | **444** | **4.598** | **444** | **7.006** |

Larger admitted input pages reduced elapsed time for grouping, DISTINCT
and wide scans at both worker settings. Automatic grouping finished in
3.381 s, down from 3.781 s. These are fixed-workload observations.
The grant still leaves productive capacity unused. At four workers
five families reached 90% across the four formats. At ten none did.
For direct Vortex the process can also spend CPU outside the request's
operator workers. Preserve readings above 100% and investigate the provider
threads separately.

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
| Distinct | 89.7% / 75.9% | 104.9% / 82.3% | 85.6% / 61.6% | 83.2% / 63.0% | 0.040 |
| Joins | 93.1% / 80.0% | 99.0% / 88.9% | 81.7% / 60.8% | 93.5% / 86.6% | 0.500 |
| Top-K | 85.8% / 72.1% | 98.7% / 82.3% | 85.0% / 70.9% | 92.4% / 81.8% | 0.289 |
| Filters | 92.8% / 78.4% | 99.9% / 50.2% | 78.5% / 58.6% | 89.6% / 78.4% | 0.173 |
| Sets | 92.7% / 80.2% | 94.4% / 81.5% | 82.7% / 67.8% | 87.3% / 70.8% | 0.023 |
| Grouping | 91.0% / 78.7% | 93.0% / 79.7% | 79.0% / 57.5% | 88.8% / 75.7% | 0.660 |
| Wide scans | 91.3% / 81.0% | 24.6% / 9.8% | 89.1% / 82.4% | 87.2% / 73.6% | 0.179 |
| TPC-H | 78.9% / 64.7% | 82.8% / 66.2% | 79.7% / 59.1% | 79.5% / 63.9% | 2.425 |
| Lookups | 42.6% / 23.1% | 55.9% / 36.3% | 49.4% / 28.9% | 47.0% / 33.2% | 0.956 |
| Windows | 30.2% / 13.0% | 30.1% / 13.9% | 29.9% / 12.7% | 39.2% / 20.7% | 0.094 |

TPC-H and lookups account for 3.381 s of the automatic shortfall.
Check both the work waiting outside the ranges and the extra CPU
spent inside them before offering more concurrent tasks.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.4% | 80.5% | 7.276 | 7.234 | 4.760 | 4.725 |
| Top-K | 36 | 91.4% | 77.2% | 3.113 | 3.017 | 2.100 | 2.029 |
| Grouping | 100 | 87.9% | 72.4% | 5.046 | 4.423 | 3.781 | 3.381 |
| Wide scans | 16 | 87.0% | 75.8% | 2.070 | 1.762 | 1.277 | 1.132 |
| Filters | 40 | 91.3% | 61.1% | 0.680 | 0.679 | 0.540 | 0.538 |
| Distinct | 20 | 94.6% | 73.5% | 0.338 | 0.294 | 0.244 | 0.217 |
| Lookups | 36 | 50.3% | 31.8% | 1.716 | 1.696 | 1.550 | 1.477 |
| Sets | 8 | 90.1% | 76.1% | 0.216 | 0.216 | 0.148 | 0.147 |
| Windows | 4 | 31.3% | 14.6% | 0.112 | 0.112 | 0.111 | 0.112 |
| TPC-H | 88 | 80.5% | 63.6% | 10.702 | 10.685 | 8.272 | 8.255 |
| **Outside TPC-H** | 356 | 87.1% | 70.9% | 20.566 | 19.435 | 14.511 | 13.759 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.1% | 69.8% | 5.055 | 3.711 | 17.014 | 25.891 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`630dca9aa56484672176fcf5c673809db1e18c2f`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-reduction-input/timings.md)
uses its own isolated run.
