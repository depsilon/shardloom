# CPU use with parallel window ordering

The [workflow trial](../shared-window-ranges/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-batches/README.md), average CPU use
changed from 83.0% to **82.9%** at four workers and from
65.7% to **65.8%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 83.4% | 83.7% | 68.9% | 69.0% | 62 | 9 |
| Direct Vortex | 1.054 | 88.4% | 88.3% | 71.5% | 72.1% | 69 | 9 |
| ORC | 0.999 | 75.9% | 75.6% | 54.8% | 54.4% | 12 | 0 |
| Arrow IPC | 0.999 | 83.2% | 83.2% | 68.3% | 68.4% | 63 | 7 |
| **All inputs** | 1.015 | 83.0% | 82.9% | 65.7% | 65.8% | 206 | 25 |

Including setup once per session gave 81.7% and 64.2%. During
`collect()` the figures were 85.3% and 68.8%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 20.980 CPU
seconds over 19.896 elapsed seconds.

## Cost and scaling

Automatic finished 392 of 444 calls sooner than four workers.
Elapsed time fell by 25.9% and process CPU rose by 46.8%. Of the 52 slower
calls, 51 also used more CPU and added 0.095 s. Of those 51, 40 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.901 | 6.378 | 4.671 | 21.364 | 32.209 | 2.49× | 3.40× | 14 |
| Direct Vortex | 19.896 | 11.322 | 8.250 | 40.010 | 59.469 | 1.76× | 2.41× | 12 |
| ORC | 21.457 | 9.270 | 6.970 | 28.048 | 37.925 | 2.31× | 3.08× | 16 |
| Arrow IPC | 14.148 | 6.138 | 4.628 | 20.428 | 31.640 | 2.30× | 3.06× | 9 |
| **All inputs** | 71.402 | 33.108 | 24.518 | 109.850 | 161.243 | 2.16× | 2.91× | 51 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 399 | 4.052 | 327 | 4.868 |
| Collection, intermediate count | 4 | 0.128 | 76 | 1.595 |
| Collection, one worker | 41 | 0.598 | 41 | 0.823 |
| Declaration and export | 444 | 0.957 | 444 | 1.139 |
| **Whole calls** | **444** | **5.736** | **444** | **8.424** |

The four window calls took 111 ms at four workers and 112 ms on
automatic, down from 219 ms at each setting. All four inputs reached
their operator grants. The automatic calls still used only 1.48 cores
during collection. Three of the four inputs reported one source
worker. Increasing the operator grant alone cannot keep workers busy
during every stage.

The 331 calls that reached ten operator workers averaged 7.37 active
cores during collection. TPC-H contributed 3.172 s to their unused
capacity. The 76 calls that used between two and nine operator workers
accounted for another 1.612 s. Join and grouping requests made up
1.073 s of that figure.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 90.6% | 77.3% | 7.752 | 7.775 | 5.045 | 5.073 |
| Top-K | 36 | 91.8% | 78.2% | 3.364 | 3.345 | 2.489 | 2.521 |
| Grouping | 100 | 87.3% | 72.7% | 5.263 | 5.296 | 3.906 | 3.930 |
| Wide scans | 16 | 87.7% | 75.6% | 2.044 | 2.027 | 1.272 | 1.293 |
| Filters | 40 | 89.9% | 61.0% | 0.684 | 0.680 | 0.540 | 0.539 |
| Distinct | 20 | 75.3% | 50.9% | 0.723 | 0.725 | 0.592 | 0.594 |
| Lookups | 36 | 50.7% | 32.0% | 1.687 | 1.684 | 1.484 | 1.486 |
| Sets | 8 | 87.6% | 75.6% | 0.218 | 0.218 | 0.148 | 0.148 |
| Windows | 4 | 31.2% | 14.8% | 0.219 | 0.111 | 0.219 | 0.112 |
| TPC-H | 88 | 77.5% | 58.5% | 11.210 | 11.247 | 8.793 | 8.820 |
| **Outside TPC-H** | 356 | 85.8% | 69.8% | 21.954 | 21.862 | 15.695 | 15.697 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 83.3% | 68.5% | 5.529 | 4.064 | 18.421 | 27.834 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`09ac587e2a4ade4431065e7041f05879be1bff5b`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-window-ranges/timings.md)
uses its own isolated run.
