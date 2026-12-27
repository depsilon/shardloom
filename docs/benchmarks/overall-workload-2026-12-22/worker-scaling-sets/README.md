# CPU use with shared set membership

The [one-pass set count](../shared-set-membership/README.md) verified
1,332 answers in 72 sessions. Against the
[previous check](../worker-scaling-balance/README.md), average CPU use
rose from 81.2% to **82.1%** at four workers and from 63.7% to
**64.5%** on automatic. The 90% target remains open.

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
| Parquet | 0.999 | 80.4% | 81.8% | 64.9% | 65.7% | 62 | 7 |
| Direct Vortex | 1.058 | 87.4% | 88.0% | 70.4% | 71.3% | 69 | 8 |
| ORC | 0.999 | 73.9% | 74.6% | 52.7% | 53.4% | 12 | 2 |
| Arrow IPC | 0.999 | 82.1% | 83.1% | 67.3% | 68.0% | 64 | 5 |
| **All inputs** | 1.015 | 81.2% | 82.1% | 63.7% | 64.5% | 207 | 22 |

Including setup once per session gave 80.9% and 63.0%. During
`collect()` the figures were 84.4% and 67.5%. All 444 single-worker
requests reported one source and one operator worker. Process CPU
includes auxiliary threads. At one worker direct Vortex consumed
21.002 CPU seconds over 19.849 elapsed seconds.

## Cost and scaling

Automatic finished 400 of 444 calls sooner than four workers. Elapsed
time fell by 25.3% overall and CPU cost rose by 46.8%. The 44 slower
calls also used more CPU and added 0.134 s. Of those, 34 were outside
TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 16.089 | 6.472 | 4.830 | 21.175 | 31.755 | 2.49× | 3.33× | 8 |
| Direct Vortex | 19.849 | 11.211 | 8.299 | 39.472 | 59.193 | 1.77× | 2.39× | 18 |
| ORC | 21.616 | 9.396 | 7.076 | 28.031 | 37.816 | 2.30× | 3.05× | 12 |
| Arrow IPC | 14.378 | 6.177 | 4.648 | 20.542 | 31.621 | 2.33× | 3.09× | 6 |
| **All inputs** | 71.932 | 33.256 | 24.853 | 109.220 | 160.386 | 2.16× | 2.89× | 44 |

## Where workers still go idle

Subtract process CPU seconds divided by the lane limit from elapsed
seconds in each interval. The result estimates unused capacity in
equivalent seconds. It cannot identify the cause or predict a speedup.
Worker counts show the peak number of readers or operators separately.
When decoding overlaps reduction, process CPU accounts for both.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 396 | 4.257 | 323 | 5.196 |
| Collection, intermediate count | 4 | 0.129 | 77 | 1.648 |
| Collection, one worker | 44 | 0.610 | 44 | 0.836 |
| Declaration and export | 444 | 0.955 | 444 | 1.133 |
| **Whole calls** | **444** | **5.951** | **444** | **8.814** |

All eight set calls used multiple operators at both limits. Previously
they all reported a single operator worker. Their combined CPU use
rose from 34.1% to 87.3% at four workers and from 16.5% to 73.2% on
automatic. The four-worker calls used 0.759 CPU seconds, up from 0.735.
On automatic they used 1.104 CPU seconds, up from 0.859. Elapsed
time fell by 60% and 71%, respectively.

The 323 calls reaching ten operators averaged 7.29 active cores
during collection. TPC-H contributed 3.473 s of their unused capacity.
A multi-source call can use ten workers for one source and one for
another. Check the number of independent units per source and which
operators can safely accept ordered batches from a single reader.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 90.3% | 76.9% | 7.727 | 7.643 | 5.035 | 5.029 |
| Top-K | 36 | 91.7% | 78.8% | 3.347 | 3.361 | 2.487 | 2.502 |
| Grouping | 100 | 88.0% | 73.4% | 5.253 | 5.249 | 3.892 | 3.894 |
| Wide scans | 16 | 87.6% | 75.6% | 2.039 | 2.030 | 1.273 | 1.300 |
| Filters | 40 | 90.5% | 59.7% | 0.677 | 0.681 | 0.540 | 0.546 |
| Distinct | 20 | 75.2% | 50.6% | 0.729 | 0.723 | 0.596 | 0.593 |
| Lookups | 36 | 50.6% | 32.1% | 1.686 | 1.687 | 1.481 | 1.484 |
| Sets | 8 | 87.3% | 73.2% | 0.538 | 0.217 | 0.521 | 0.151 |
| Windows | 4 | 26.9% | 11.7% | 0.222 | 0.222 | 0.220 | 0.219 |
| TPC-H | 88 | 75.7% | 56.1% | 11.330 | 11.443 | 9.028 | 9.134 |
| **Outside TPC-H** | 356 | 85.5% | 69.5% | 22.219 | 21.812 | 16.047 | 15.719 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 81.2% | 65.0% | 5.631 | 4.215 | 18.278 | 27.385 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`84a8eecb1e09ae7b0e733e60b835e115747702f8`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-set-membership/timings.md)
uses its own isolated run.
