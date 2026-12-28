# CPU use with bounded ordered output

The [workflow trial](../shared-page-credits/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-membership/README.md), average CPU use
changed from 84.6% to **85.0%** at four workers and from
64.3% to **68.0%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.4% | 84.9% | 69.8% | 70.2% | 65 | 6 |
| Direct Vortex | 1.058 | 89.2% | 89.7% | 63.5% | 72.7% | 74 | 4 |
| ORC | 0.999 | 79.5% | 79.9% | 58.8% | 60.1% | 15 | 2 |
| Arrow IPC | 0.999 | 83.9% | 83.4% | 68.2% | 68.2% | 64 | 5 |
| **All inputs** | 1.016 | 84.6% | 85.0% | 64.3% | 68.0% | 218 | 17 |

Including setup once per session gave 83.6% and 66.3%. During
`collect()` the figures were 87.6% and 71.4%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 20.573 CPU
seconds over 19.442 elapsed seconds.

## Cost and scaling

Automatic finished 407 of 444 calls sooner than four workers.
Elapsed time fell by 27.1% and process CPU rose by 45.8%. Of the 37 slower
calls, 37 also used more CPU and added 0.074 s. Of those 37, 27 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.327 | 6.083 | 4.450 | 20.663 | 31.253 | 2.52× | 3.44× | 9 |
| Direct Vortex | 19.442 | 10.952 | 7.884 | 39.304 | 57.329 | 1.78× | 2.47× | 7 |
| ORC | 20.673 | 8.433 | 6.115 | 26.954 | 36.760 | 2.45× | 3.38× | 9 |
| Arrow IPC | 13.647 | 5.801 | 4.334 | 19.356 | 29.571 | 2.35× | 3.15× | 12 |
| **All inputs** | 69.090 | 31.268 | 22.783 | 106.278 | 154.912 | 2.21× | 3.03× | 37 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 404 | 3.243 | 389 | 5.039 |
| Collection, intermediate count | 6 | 0.147 | 21 | 0.601 |
| Collection, one worker | 34 | 0.341 | 34 | 0.501 |
| Declaration and export | 444 | 0.968 | 444 | 1.151 |
| **Whole calls** | **444** | **4.699** | **444** | **7.291** |

The shared grouped-output change applies when a reduction has an ordered
group directory, a filter to evaluate and at least two pages of output
work. Across the four Q18 calls at four workers, elapsed time fell from
732.75 to 643.52 ms while CPU time rose from 1,492.79 to 1,498.09 ms.
On automatic the same calls fell from 620.18 to 534.51 ms and CPU rose
from 1,914.35 to 1,954.57 ms. These are whole calls. Neither clock
separates the producer, the ordered receiver and the consumer.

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
| Joins | 92.9% / 80.4% | 99.5% / 88.6% | 81.7% / 60.6% | 93.6% / 85.0% | 0.519 |
| Distinct | 90.6% / 75.8% | 103.2% / 83.7% | 81.6% / 58.9% | 85.6% / 66.9% | 0.044 |
| Filters | 92.4% / 77.6% | 100.5% / 50.9% | 78.2% / 56.2% | 89.3% / 78.2% | 0.176 |
| Top-K | 85.5% / 69.6% | 98.3% / 82.6% | 85.0% / 69.4% | 91.8% / 79.6% | 0.326 |
| Sets | 92.7% / 80.3% | 94.6% / 82.1% | 83.9% / 70.5% | 88.0% / 64.6% | 0.023 |
| Grouping | 92.5% / 79.7% | 93.6% / 81.2% | 79.2% / 58.2% | 90.0% / 76.5% | 0.686 |
| Wide scans | 92.6% / 81.5% | 24.6% / 9.8% | 89.3% / 83.1% | 88.4% / 76.5% | 0.181 |
| TPC-H | 78.9% / 64.0% | 82.7% / 65.7% | 79.8% / 58.8% | 78.5% / 62.3% | 2.492 |
| Lookups | 42.8% / 23.2% | 56.3% / 36.3% | 49.3% / 28.6% | 43.8% / 26.9% | 1.031 |
| Windows | 30.5% / 12.9% | 30.1% / 14.1% | 29.9% / 12.7% | 39.1% / 20.6% | 0.093 |

Process readings over 100% include auxiliary threads. Wide Vortex scans
can answer from metadata. The largest estimated automatic shortfalls are
in TPC-H and lookups. Inspect actual execution, useful reads and CPU cost
before deciding whether to increase concurrency.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.7% | 80.2% | 7.196 | 7.276 | 5.193 | 4.760 |
| Top-K | 36 | 91.1% | 76.0% | 3.108 | 3.113 | 2.271 | 2.100 |
| Grouping | 100 | 88.8% | 73.7% | 5.046 | 5.046 | 4.163 | 3.781 |
| Wide scans | 16 | 88.1% | 77.3% | 2.090 | 2.070 | 1.316 | 1.277 |
| Filters | 40 | 91.4% | 60.7% | 0.681 | 0.680 | 0.580 | 0.540 |
| Distinct | 20 | 93.4% | 73.8% | 0.341 | 0.338 | 0.256 | 0.244 |
| Lookups | 36 | 49.7% | 30.1% | 1.706 | 1.716 | 1.641 | 1.550 |
| Sets | 8 | 90.6% | 76.1% | 0.216 | 0.216 | 0.161 | 0.148 |
| Windows | 4 | 31.3% | 14.7% | 0.112 | 0.112 | 0.115 | 0.111 |
| TPC-H | 88 | 80.3% | 62.9% | 10.971 | 10.702 | 8.623 | 8.272 |
| **Outside TPC-H** | 356 | 87.4% | 70.9% | 20.496 | 20.566 | 15.695 | 14.511 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.8% | 69.9% | 5.278 | 3.878 | 17.894 | 27.090 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`828b34492fe97cac3de180b442a10f55697bedfe`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-page-credits/timings.md)
uses its own isolated run.
