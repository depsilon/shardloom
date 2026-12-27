# CPU use after moving repeated progress checks to batch boundaries

The [workflow trial](../shared-batch-progress/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-live/README.md), average CPU use
changed from 83.8% to **84.3%** at four workers and from
66.4% to **66.9%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.7% | 84.5% | 69.6% | 68.9% | 62 | 2 |
| Direct Vortex | 1.056 | 89.0% | 89.0% | 71.3% | 70.8% | 71 | 3 |
| ORC | 0.999 | 78.9% | 78.4% | 58.4% | 59.0% | 13 | 1 |
| Arrow IPC | 0.998 | 80.6% | 84.0% | 65.9% | 69.2% | 67 | 7 |
| **All inputs** | 1.015 | 83.8% | 84.3% | 66.4% | 66.9% | 213 | 13 |

Including setup once per session gave 83.0% and 65.2%. During
`collect()` the figures were 86.7% and 70.2%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 20.536 CPU
seconds over 19.441 elapsed seconds.

## Cost and scaling

Automatic finished 407 of 444 calls sooner than four workers.
Elapsed time fell by 27.0% and process CPU rose by 45.0%. Of the 37 slower
calls, 36 also used more CPU and added 0.046 s. Of those 36, 30 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.301 | 6.224 | 4.566 | 21.036 | 31.459 | 2.46× | 3.35× | 8 |
| Direct Vortex | 19.441 | 10.801 | 7.982 | 38.457 | 56.477 | 1.80× | 2.44× | 11 |
| ORC | 20.821 | 8.816 | 6.277 | 27.664 | 37.018 | 2.36× | 3.32× | 7 |
| Arrow IPC | 13.584 | 5.846 | 4.315 | 19.639 | 29.864 | 2.32× | 3.15× | 10 |
| **All inputs** | 69.147 | 31.687 | 23.140 | 106.796 | 154.818 | 2.18× | 2.99× | 36 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 404 | 3.544 | 356 | 4.863 |
| Collection, intermediate count | 6 | 0.151 | 54 | 1.160 |
| Collection, one worker | 34 | 0.339 | 34 | 0.499 |
| Declaration and export | 444 | 0.954 | 444 | 1.137 |
| **Whole calls** | **444** | **4.988** | **444** | **7.658** |

The [earlier stack sample](../worker-entire-study/README.md) showed
repeated deadline checks inside already bounded row loops. Across
the 444 statements, four-worker CPU cost fell by 2.073 s and automatic
CPU cost fell by 3.734 s. Automatic elapsed time fell for 407 calls
relative to four workers on this build.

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
| Joins | 92.8% / 78.7% | 99.6% / 87.2% | 81.3% / 62.2% | 93.6% / 86.2% | 0.539 |
| Filters | 92.8% / 74.6% | 99.6% / 50.8% | 78.3% / 58.1% | 89.9% / 78.6% | 0.176 |
| Top-K | 85.7% / 68.7% | 97.9% / 80.4% | 84.6% / 69.9% | 92.4% / 80.0% | 0.342 |
| Sets | 92.6% / 80.5% | 94.2% / 81.3% | 78.9% / 63.2% | 87.8% / 71.6% | 0.025 |
| Wide scans | 92.3% / 82.2% | 24.5% / 9.9% | 89.1% / 81.1% | 89.2% / 76.3% | 0.189 |
| Grouping | 92.0% / 78.6% | 93.6% / 80.0% | 76.1% / 56.1% | 90.5% / 77.4% | 0.748 |
| TPC-H | 78.3% / 62.8% | 82.0% / 63.7% | 78.2% / 56.8% | 78.8% / 61.9% | 2.679 |
| Distinct | 80.4% / 57.0% | 77.2% / 52.8% | 70.4% / 45.6% | 74.0% / 50.3% | 0.183 |
| Lookups | 43.2% / 24.2% | 55.3% / 36.0% | 49.7% / 28.7% | 47.3% / 32.6% | 0.964 |
| Windows | 30.6% / 13.1% | 30.1% / 14.3% | 30.0% / 12.8% | 39.4% / 21.3% | 0.093 |

At four workers, joins, filters and Top-K remain above 90%. No pooled
family exceeds 90% on automatic. Grouping reaches 90% on three inputs
at four workers. ORC grouping accounts for 0.408 s of the 0.748 s
automatic difference across all inputs. Across the 100 grouping
calls, collection accounts for 0.557 s, declaration 0.028 s and Arrow
export 0.163 s of that difference.

At ten workers the lookup results average 31.6% over the whole call
and 45.5% in collection. Wide scans average 76.7% overall and 88.5%
in collection. Retain the full denominator. A family can include a
session's first result. The one-time conversion cost and very short
metadata answers can affect these percentages.

Check whether the same worker can accept either an independent
partial or a live group table. Require one owner at a time, one
reader per range and the same error and cancellation behavior.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.5% | 79.8% | 7.571 | 7.238 | 4.964 | 4.765 |
| Top-K | 36 | 90.9% | 75.4% | 3.083 | 3.078 | 2.110 | 2.113 |
| Grouping | 100 | 87.6% | 72.5% | 5.268 | 5.152 | 3.969 | 3.847 |
| Wide scans | 16 | 88.2% | 76.7% | 2.116 | 2.095 | 1.306 | 1.286 |
| Filters | 40 | 91.2% | 60.7% | 0.678 | 0.677 | 0.540 | 0.540 |
| Distinct | 20 | 75.4% | 51.4% | 0.725 | 0.482 | 0.597 | 0.427 |
| Lookups | 36 | 50.3% | 31.6% | 1.697 | 1.675 | 1.566 | 1.486 |
| Sets | 8 | 89.0% | 74.9% | 0.223 | 0.212 | 0.157 | 0.149 |
| Windows | 4 | 31.4% | 14.9% | 0.112 | 0.111 | 0.112 | 0.111 |
| TPC-H | 88 | 79.5% | 61.3% | 11.015 | 10.967 | 8.561 | 8.416 |
| **Outside TPC-H** | 356 | 86.8% | 70.1% | 21.473 | 20.720 | 15.322 | 14.724 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.3% | 68.7% | 5.405 | 3.971 | 18.232 | 27.282 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`fb962db69baa1bc8ddf08d8a52072e64ba3ebd38`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-batch-progress/timings.md)
uses its own isolated run.
