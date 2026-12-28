# CPU use with one owner for each growing reduction

The [workflow trial](../shared-reduction-ownership/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-progress/README.md), average CPU use
changed from 84.3% to **84.5%** at four workers and from
66.9% to **67.8%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.5% | 84.3% | 68.9% | 69.8% | 60 | 6 |
| Direct Vortex | 1.058 | 89.0% | 89.0% | 70.8% | 71.9% | 69 | 5 |
| ORC | 0.999 | 78.4% | 79.4% | 59.0% | 59.7% | 16 | 5 |
| Arrow IPC | 0.998 | 84.0% | 83.8% | 69.2% | 69.8% | 63 | 9 |
| **All inputs** | 1.016 | 84.3% | 84.5% | 66.9% | 67.8% | 208 | 25 |

Including setup once per session gave 83.2% and 66.1%. During
`collect()` the figures were 87.1% and 71.2%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 20.669 CPU
seconds over 19.535 elapsed seconds.

## Cost and scaling

Automatic finished 398 of 444 calls sooner than four workers.
Elapsed time fell by 27.0% and process CPU rose by 46.5%. Of the 46 slower
calls, 46 also used more CPU and added 0.071 s. Of those 46, 35 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.490 | 6.137 | 4.479 | 20.699 | 31.259 | 2.52× | 3.46× | 12 |
| Direct Vortex | 19.535 | 10.946 | 7.958 | 38.948 | 57.256 | 1.78× | 2.45× | 13 |
| ORC | 20.873 | 8.458 | 6.196 | 26.853 | 36.966 | 2.47× | 3.37× | 12 |
| Arrow IPC | 13.701 | 5.876 | 4.309 | 19.700 | 30.092 | 2.33× | 3.18× | 9 |
| **All inputs** | 69.599 | 31.417 | 22.943 | 106.200 | 155.574 | 2.22× | 3.03× | 46 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 404 | 3.410 | 389 | 5.124 |
| Collection, intermediate count | 6 | 0.150 | 21 | 0.623 |
| Collection, one worker | 34 | 0.340 | 34 | 0.500 |
| Declaration and export | 444 | 0.967 | 444 | 1.138 |
| **Whole calls** | **444** | **4.867** | **444** | **7.385** |

Across 100 grouping calls, four-worker CPU use rose from 87.6% to
88.4% and automatic rose from 72.5% to 74.0%. The grouping calls
finished 77 ms sooner at four and 84 ms sooner on automatic. ORC
grouping rose from 76.1% to 78.8% at four and from 56.1% to 57.8%
on automatic. Readers can share an open state without duplicating
the table or reopening the source. The measurements include other
operators and single-worker calls.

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
| Joins | 92.9% / 80.6% | 99.0% / 88.3% | 81.3% / 60.5% | 93.7% / 85.9% | 0.518 |
| Top-K | 85.5% / 69.3% | 98.7% / 82.3% | 84.6% / 69.3% | 92.4% / 79.7% | 0.328 |
| Filters | 92.9% / 77.0% | 99.4% / 50.6% | 78.3% / 58.0% | 89.3% / 80.8% | 0.172 |
| Sets | 91.7% / 78.5% | 94.2% / 82.1% | 84.3% / 67.5% | 87.1% / 72.1% | 0.023 |
| Grouping | 91.6% / 79.9% | 93.5% / 81.5% | 78.8% / 57.8% | 89.7% / 78.4% | 0.668 |
| Wide scans | 92.7% / 84.0% | 24.6% / 9.8% | 89.9% / 83.0% | 88.6% / 79.1% | 0.160 |
| TPC-H | 78.0% / 63.5% | 82.3% / 65.4% | 79.2% / 58.4% | 78.7% / 62.6% | 2.546 |
| Distinct | 80.7% / 55.1% | 76.7% / 53.2% | 71.3% / 43.1% | 73.3% / 48.7% | 0.194 |
| Lookups | 42.6% / 23.0% | 55.1% / 36.6% | 49.3% / 28.8% | 47.0% / 33.6% | 0.954 |
| Windows | 30.5% / 13.1% | 30.0% / 14.2% | 29.9% / 12.7% | 39.3% / 21.1% | 0.094 |

Four families averaged at least 90% at four workers. None did on
automatic. Lookups and TPC-H still account for the largest distances
to 90% at constant CPU cost. That estimate includes the first use
of the public interface. It does not isolate a join or a reader.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.3% | 80.1% | 7.238 | 7.275 | 4.765 | 4.717 |
| Top-K | 36 | 91.2% | 75.9% | 3.078 | 3.089 | 2.113 | 2.097 |
| Grouping | 100 | 88.4% | 74.0% | 5.152 | 5.075 | 3.847 | 3.763 |
| Wide scans | 16 | 88.4% | 78.6% | 2.095 | 2.039 | 1.286 | 1.270 |
| Filters | 40 | 91.1% | 61.1% | 0.677 | 0.673 | 0.540 | 0.537 |
| Distinct | 20 | 75.5% | 50.0% | 0.482 | 0.476 | 0.427 | 0.437 |
| Lookups | 36 | 50.0% | 31.9% | 1.675 | 1.695 | 1.486 | 1.478 |
| Sets | 8 | 90.1% | 76.1% | 0.212 | 0.212 | 0.149 | 0.147 |
| Windows | 4 | 31.3% | 14.8% | 0.111 | 0.112 | 0.111 | 0.112 |
| TPC-H | 88 | 79.9% | 62.7% | 10.967 | 10.773 | 8.416 | 8.386 |
| **Outside TPC-H** | 356 | 86.9% | 70.8% | 20.720 | 20.644 | 14.724 | 14.557 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.1% | 69.5% | 5.317 | 3.888 | 17.879 | 27.031 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`1b45840df1168c294587aa16beaac6b1ee2c8a85`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-reduction-ownership/timings.md)
uses its own isolated run.
