# CPU use with physical range handoff

The [shared range build](../shared-range-balance/README.md) verified
1,332 answers in 72 sessions. Against the
[previous check](../worker-scaling-filters/README.md), average CPU use
rose from 80.9% to **81.2%** at four workers and from 63.0% to
**63.7%** on automatic. Fewer calls individually reached 90% at both
settings. The target remains open.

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
| Parquet | 0.999 | 80.5% | 80.4% | 64.8% | 64.9% | 59 | 7 |
| Direct Vortex | 1.057 | 87.8% | 87.4% | 70.7% | 70.4% | 68 | 6 |
| ORC | 0.999 | 72.1% | 73.9% | 50.0% | 52.7% | 12 | 2 |
| Arrow IPC | 0.999 | 82.1% | 82.1% | 67.3% | 67.3% | 60 | 7 |
| **All inputs** | 1.015 | 80.9% | 81.2% | 63.0% | 63.7% | 199 | 22 |

Including setup once per session gave 80.1% and 62.2%. During
`collect()` the figures were 83.5% and 66.5%. All 444 single-worker
requests reported one source worker and one operator worker. Direct
Vortex used 21.082 process CPU seconds in 19.951 elapsed seconds at
one worker. Process CPU includes auxiliary threads.

## Cost and scaling

Automatic finished 393 of 444 calls sooner than four workers. Elapsed
time fell by 25.3% overall and CPU cost rose by 46.5%. The 51 slower
calls also used more CPU and added 0.119 s. Of those 51, 43 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.940 | 6.603 | 4.940 | 21.246 | 32.045 | 2.41× | 3.23× | 12 |
| Direct Vortex | 19.951 | 11.260 | 8.287 | 39.370 | 58.370 | 1.77× | 2.41× | 16 |
| ORC | 21.525 | 9.481 | 7.140 | 28.017 | 37.611 | 2.27× | 3.01× | 15 |
| Arrow IPC | 14.174 | 6.205 | 4.707 | 20.373 | 31.687 | 2.28× | 3.01× | 8 |
| **All inputs** | 71.591 | 33.549 | 25.075 | 109.006 | 159.712 | 2.13× | 2.86× | 51 |

## Where workers still go idle

Subtract process CPU seconds divided by the lane limit from elapsed
seconds in each interval. The result estimates unused capacity in
equivalent seconds. It cannot identify the cause or predict a speedup.
Worker counts show the peak number of readers or operators separately.
When decoding overlaps reduction, process CPU accounts for both.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 388 | 4.240 | 317 | 5.062 |
| Collection, intermediate count | 4 | 0.128 | 75 | 1.637 |
| Collection, one worker | 52 | 0.973 | 52 | 1.270 |
| Declaration and export | 444 | 0.956 | 444 | 1.136 |
| **Whole calls** | **444** | **6.297** | **444** | **9.104** |

The 317 calls reaching ten operators averaged 7.32 cores during
collection. TPC-H contributed 3.400 s of their unused capacity.
Calls reaching two through nine operator workers left 1.637 s unused,
down from 1.874 s. All eight set calls and all four window calls
reported one operator worker. Each family needs independent checks
on membership, order and partition ownership.

ORC showed the clearest change. Its grouped text and integer requests
and star joins together took 0.701 s on automatic, down from 0.729 s.
Their average rose from 5.05 to 5.63 cores. At four workers the same
requests rose from 1.032 to 1.050 s despite higher utilization. The
shared decoder handoff leaves one aggregate state per physical unit.
For example the clustered ORC text and integer grouping reported five
readers and five operators yet averaged 7.77 cores during collection.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 90.4% | 77.1% | 7.754 | 7.727 | 5.073 | 5.035 |
| Top-K | 36 | 92.4% | 79.1% | 3.353 | 3.347 | 2.515 | 2.487 |
| Grouping | 100 | 87.7% | 73.0% | 5.255 | 5.253 | 3.956 | 3.892 |
| Wide scans | 16 | 87.8% | 77.3% | 2.029 | 2.039 | 1.267 | 1.273 |
| Filters | 40 | 89.1% | 59.6% | 0.686 | 0.677 | 0.552 | 0.540 |
| Distinct | 20 | 74.6% | 50.6% | 0.726 | 0.729 | 0.606 | 0.596 |
| Lookups | 36 | 50.8% | 31.9% | 1.673 | 1.686 | 1.473 | 1.481 |
| Sets | 8 | 34.1% | 16.5% | 0.539 | 0.538 | 0.527 | 0.521 |
| Windows | 4 | 26.9% | 11.6% | 0.222 | 0.222 | 0.224 | 0.220 |
| TPC-H | 88 | 75.3% | 56.4% | 11.501 | 11.330 | 9.144 | 9.028 |
| **Outside TPC-H** | 356 | 84.3% | 67.8% | 22.236 | 22.219 | 16.193 | 16.047 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 79.8% | 63.8% | 5.750 | 4.339 | 18.342 | 27.680 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`83942f5a4cd0b13a94ef83209795d37c7747bbd2`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-range-balance/timings.md)
uses its own isolated run.
