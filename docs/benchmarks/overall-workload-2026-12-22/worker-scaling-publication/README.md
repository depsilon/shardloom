# CPU use with shared ordered publication

The [workflow trial](../shared-ordered-publication/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-ownership/README.md), average CPU use
changed from 84.5% to **84.6%** at four workers and from
67.8% to **68.0%** on automatic. The 90% goal remains open.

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
| Parquet | 0.998 | 84.3% | 84.5% | 69.8% | 69.4% | 62 | 6 |
| Direct Vortex | 1.054 | 89.0% | 89.0% | 71.9% | 72.1% | 71 | 4 |
| ORC | 0.999 | 79.4% | 79.3% | 59.7% | 59.8% | 18 | 5 |
| Arrow IPC | 0.998 | 83.8% | 84.0% | 69.8% | 70.6% | 65 | 13 |
| **All inputs** | 1.014 | 84.5% | 84.6% | 67.8% | 68.0% | 216 | 28 |

Including setup once per session gave 83.2% and 66.2%. During
`collect()` the figures were 87.1% and 71.4%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 20.609 CPU
seconds over 19.553 elapsed seconds.

## Cost and scaling

Automatic finished 399 of 444 calls sooner than four workers.
Elapsed time fell by 26.6% and process CPU rose by 47.6%. Of the 45 slower
calls, 45 also used more CPU and added 0.060 s. Of those 45, 39 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.418 | 6.151 | 4.525 | 20.793 | 31.404 | 2.51× | 3.41× | 12 |
| Direct Vortex | 19.553 | 10.787 | 7.932 | 38.406 | 57.215 | 1.81× | 2.47× | 13 |
| ORC | 20.831 | 8.514 | 6.246 | 27.020 | 37.359 | 2.45× | 3.34× | 12 |
| Arrow IPC | 13.562 | 5.832 | 4.271 | 19.594 | 30.170 | 2.33× | 3.18× | 8 |
| **All inputs** | 69.364 | 31.285 | 22.974 | 105.813 | 156.148 | 2.22× | 3.02× | 45 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 404 | 3.385 | 389 | 5.104 |
| Collection, intermediate count | 6 | 0.150 | 21 | 0.619 |
| Collection, one worker | 34 | 0.334 | 34 | 0.497 |
| Declaration and export | 444 | 0.963 | 444 | 1.139 |
| **Whole calls** | **444** | **4.831** | **444** | **7.360** |

The dispatcher now has one ordered completion window for a single
cursor, pre-framed units and independent ranges. The change protects
intake and publication after errors. The measurements do not establish
a scaling improvement. With all inputs included, 216 calls reached 90%
at four workers and 28 reached it on automatic.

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
| Joins | 93.0% / 79.9% | 99.1% / 88.5% | 81.0% / 60.9% | 93.7% / 87.8% | 0.509 |
| Filters | 92.4% / 77.0% | 100.5% / 51.0% | 78.7% / 58.5% | 89.6% / 77.8% | 0.172 |
| Top-K | 85.6% / 71.1% | 98.8% / 82.9% | 84.7% / 69.2% | 92.3% / 80.5% | 0.314 |
| Sets | 93.0% / 83.1% | 94.1% / 82.3% | 84.5% / 69.1% | 88.1% / 71.0% | 0.021 |
| Grouping | 92.4% / 80.6% | 93.7% / 81.1% | 79.2% / 58.1% | 90.5% / 78.2% | 0.670 |
| Wide scans | 92.2% / 83.0% | 24.6% / 9.8% | 89.9% / 82.4% | 88.9% / 78.2% | 0.170 |
| TPC-H | 78.3% / 62.5% | 82.1% / 65.5% | 79.0% / 58.7% | 78.8% / 63.8% | 2.523 |
| Distinct | 80.7% / 55.7% | 77.0% / 52.7% | 70.8% / 43.7% | 74.4% / 48.8% | 0.193 |
| Lookups | 42.7% / 22.8% | 56.1% / 36.3% | 49.4% / 29.0% | 47.1% / 33.3% | 0.957 |
| Windows | 30.5% / 13.1% | 30.0% / 14.1% | 29.8% / 12.7% | 39.4% / 21.1% | 0.094 |

Automatic DISTINCT averaged 50.3% across all four inputs. Even the
highest input averaged 55.7%. Joins averaged 80.4%, with a wider
spread between direct Vortex and ORC. Inspect how much concurrency
the physical reader supplies and how much work waits for ordered
merge in the shared operator. Family totals alone cannot tell them apart.

The single-worker direct Vortex control spent 18.967 s on the caller
and 1.641 s on other threads across 111 calls. Process CPU includes
auxiliary work. The counters do not attribute all off-caller CPU to
a reader, an operator or a specific runtime.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.3% | 80.4% | 7.275 | 7.222 | 4.717 | 4.785 |
| Top-K | 36 | 91.2% | 76.5% | 3.089 | 3.058 | 2.097 | 2.089 |
| Grouping | 100 | 88.9% | 74.1% | 5.075 | 5.013 | 3.763 | 3.789 |
| Wide scans | 16 | 88.3% | 77.9% | 2.039 | 2.029 | 1.270 | 1.262 |
| Filters | 40 | 91.5% | 61.2% | 0.673 | 0.674 | 0.537 | 0.538 |
| Distinct | 20 | 75.7% | 50.3% | 0.476 | 0.478 | 0.437 | 0.438 |
| Lookups | 36 | 50.4% | 31.7% | 1.695 | 1.676 | 1.478 | 1.478 |
| Sets | 8 | 90.6% | 77.4% | 0.212 | 0.212 | 0.147 | 0.147 |
| Windows | 4 | 31.3% | 14.8% | 0.112 | 0.111 | 0.112 | 0.112 |
| TPC-H | 88 | 79.8% | 62.8% | 10.773 | 10.812 | 8.386 | 8.336 |
| **Outside TPC-H** | 356 | 87.1% | 70.9% | 20.644 | 20.472 | 14.557 | 14.638 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.3% | 69.2% | 5.336 | 3.925 | 17.987 | 27.162 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`a72e7e23c80a96440b03f87efb2f87b15d1170b2`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-ordered-publication/timings.md)
uses its own isolated run.
