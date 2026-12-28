# Shared ranking and winning positions

The [workflow trial](../shared-ranked-payloads/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-physical-groups/README.md), average CPU use
changed from 84.9% to **84.3%** at four workers and from
68.9% to **68.3%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.5% | 84.5% | 69.6% | 69.6% | 65 | 7 |
| Direct Vortex | 1.062 | 89.1% | 87.6% | 74.4% | 73.1% | 65 | 27 |
| ORC | 0.999 | 80.2% | 80.2% | 60.7% | 60.3% | 16 | 4 |
| Arrow IPC | 0.999 | 84.9% | 84.8% | 70.5% | 70.6% | 64 | 7 |
| **All inputs** | 1.016 | 84.9% | 84.3% | 68.9% | 68.3% | 210 | 45 |

Including setup once per session gave 82.9% and 66.3%. During
`collect()` the figures were 87.2% and 72.1%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 19.123 CPU
seconds over 18.012 elapsed seconds.

## Cost and scaling

Automatic finished 418 of 444 calls sooner than four workers.
Elapsed time fell by 27.3% and process CPU rose by 47.1%. Of the 26 slower
calls, 26 also used more CPU and added 0.035 s. Of those 26, 19 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.773 | 5.786 | 4.171 | 19.562 | 29.030 | 2.55× | 3.54× | 5 |
| Direct Vortex | 18.012 | 9.121 | 6.574 | 31.949 | 48.030 | 1.97× | 2.74× | 5 |
| ORC | 20.219 | 7.986 | 5.804 | 25.620 | 35.002 | 2.53× | 3.48× | 9 |
| Arrow IPC | 13.002 | 5.389 | 4.002 | 18.276 | 28.250 | 2.41× | 3.25× | 7 |
| **All inputs** | 66.005 | 28.282 | 20.551 | 95.406 | 140.313 | 2.33× | 3.21× | 26 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 416 | 3.071 | 401 | 4.555 |
| Collection, intermediate count | 4 | 0.102 | 19 | 0.523 |
| Collection, one worker | 24 | 0.289 | 24 | 0.294 |
| Declaration and export | 444 | 0.969 | 444 | 1.148 |
| **Whole calls** | **444** | **4.430** | **444** | **6.520** |

The nine direct Vortex Top-K calls used fewer CPU seconds at each
setting. At four workers their elapsed time fell from 1.065 to 0.610 s
and process CPU from 4.280 to 2.122 s. Automatic elapsed fell from
0.716 to 0.469 s and CPU from 6.149 to 3.170 s. With one worker,
elapsed fell from 1.316 to 0.824 s and CPU from 1.445 to 0.930 s.
Process CPU includes provider and runtime threads.

Across the 111 direct Vortex calls, four-worker CPU fell from 34.357
to 31.949 s and automatic from 51.057 to 48.030 s. CPU fell faster
than elapsed time. The lower utilization leaves work to do on scaling.
The 230 ms TPC-H difference in the scored Vortex trial shrank to 62 ms
in this four-worker check. Do not credit that family to ranking.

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
| Joins | 92.9% / 80.3% | 99.7% / 90.3% | 81.7% / 61.0% | 95.0% / 86.4% | 0.466 |
| Sets | 92.4% / 79.8% | 97.3% / 83.0% | 82.2% / 71.0% | 88.1% / 69.5% | 0.020 |
| Distinct | 90.4% / 73.1% | 88.5% / 79.7% | 86.0% / 60.3% | 85.1% / 65.7% | 0.041 |
| Grouping | 91.2% / 77.9% | 90.3% / 79.6% | 79.6% / 58.4% | 91.1% / 76.7% | 0.621 |
| Filters | 92.3% / 73.2% | 88.5% / 81.5% | 78.8% / 58.5% | 90.5% / 80.1% | 0.094 |
| Top-K | 85.6% / 71.4% | 87.0% / 67.6% | 84.7% / 69.4% | 92.3% / 80.1% | 0.344 |
| Wide scans | 90.9% / 81.9% | 24.6% / 9.8% | 87.6% / 82.4% | 85.9% / 74.1% | 0.173 |
| TPC-H | 79.5% / 64.2% | 84.7% / 68.8% | 81.6% / 59.7% | 81.1% / 65.6% | 2.237 |
| Lookups | 41.9% / 22.1% | 65.7% / 50.5% | 49.2% / 28.9% | 46.8% / 33.2% | 0.871 |
| Windows | 30.4% / 13.0% | 29.9% / 14.1% | 29.9% / 12.7% | 39.1% / 20.1% | 0.093 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.2% | 79.9% | 6.389 | 6.365 | 4.183 | 4.171 |
| Top-K | 36 | 86.9% | 71.2% | 2.810 | 2.366 | 1.889 | 1.647 |
| Grouping | 100 | 87.5% | 72.5% | 4.158 | 4.181 | 3.182 | 3.190 |
| Wide scans | 16 | 86.0% | 76.1% | 1.784 | 1.784 | 1.132 | 1.120 |
| Filters | 40 | 87.1% | 73.7% | 0.711 | 0.714 | 0.514 | 0.518 |
| Distinct | 20 | 87.8% | 70.9% | 0.262 | 0.261 | 0.191 | 0.193 |
| Lookups | 36 | 53.9% | 36.7% | 1.719 | 1.738 | 1.461 | 1.470 |
| Sets | 8 | 90.6% | 76.7% | 0.192 | 0.193 | 0.134 | 0.133 |
| Windows | 4 | 31.2% | 14.7% | 0.112 | 0.112 | 0.112 | 0.112 |
| TPC-H | 88 | 82.1% | 64.8% | 10.655 | 10.567 | 8.037 | 7.998 |
| **Outside TPC-H** | 356 | 85.7% | 70.5% | 18.137 | 17.714 | 12.799 | 12.554 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.4% | 69.5% | 5.011 | 3.622 | 16.918 | 25.183 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`4c236503f49317e8c55d673d65afeb85b1975d85`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-ranked-payloads/timings.md)
uses its own isolated run.
