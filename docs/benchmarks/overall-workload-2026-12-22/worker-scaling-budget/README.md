# CPU use with shared source budgets

The [workflow trial](../shared-source-grants/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-publication/README.md), average CPU use
changed from 84.6% to **84.7%** at four workers and from
68.0% to **67.9%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.5% | 84.4% | 69.4% | 69.6% | 61 | 7 |
| Direct Vortex | 1.058 | 89.0% | 89.3% | 72.1% | 72.2% | 71 | 8 |
| ORC | 0.999 | 79.3% | 79.5% | 59.8% | 59.9% | 17 | 3 |
| Arrow IPC | 0.999 | 84.0% | 83.8% | 70.6% | 69.7% | 63 | 12 |
| **All inputs** | 1.016 | 84.6% | 84.7% | 68.0% | 67.9% | 212 | 30 |

Including setup once per session gave 83.4% and 66.2%. During
`collect()` the figures were 87.2% and 71.3%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 20.549 CPU
seconds over 19.417 elapsed seconds.

## Cost and scaling

Automatic finished 403 of 444 calls sooner than four workers.
Elapsed time fell by 27.1% and process CPU rose by 46.1%. Of the 41 slower
calls, 41 also used more CPU and added 0.046 s. Of those 41, 34 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.379 | 6.169 | 4.452 | 20.838 | 31.001 | 2.49× | 3.45× | 4 |
| Direct Vortex | 19.417 | 10.896 | 7.873 | 38.914 | 56.873 | 1.78× | 2.47× | 15 |
| ORC | 20.849 | 8.453 | 6.215 | 26.870 | 37.254 | 2.47× | 3.35× | 10 |
| Arrow IPC | 13.466 | 5.806 | 4.283 | 19.468 | 29.837 | 2.32× | 3.14× | 12 |
| **All inputs** | 69.111 | 31.324 | 22.823 | 106.090 | 154.965 | 2.21× | 3.03× | 41 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 404 | 3.355 | 389 | 5.073 |
| Collection, intermediate count | 6 | 0.150 | 21 | 0.612 |
| Collection, one worker | 34 | 0.334 | 34 | 0.504 |
| Declaration and export | 444 | 0.962 | 444 | 1.137 |
| **Whole calls** | **444** | **4.801** | **444** | **7.327** |

Four and ten workers used 106.090 and 154.965 CPU seconds. TPC-H
accounted for 17.315 s of the increase, joins for 10.925 s and grouping
for 10.027 s. This accounts for 78.3% of the extra CPU. It includes
productive work as well as overhead. The measurements do not assign
that increase to specific functions.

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
| Joins | 93.0% / 79.7% | 99.5% / 89.4% | 81.1% / 61.7% | 93.6% / 85.7% | 0.492 |
| Filters | 92.9% / 78.2% | 100.8% / 49.3% | 78.6% / 58.8% | 89.3% / 78.0% | 0.177 |
| Top-K | 85.6% / 70.6% | 98.4% / 83.0% | 84.4% / 70.3% | 92.3% / 79.7% | 0.309 |
| Sets | 91.6% / 80.5% | 94.3% / 81.4% | 83.9% / 69.6% | 86.8% / 61.4% | 0.025 |
| Grouping | 91.9% / 79.8% | 93.5% / 81.1% | 79.4% / 57.9% | 90.2% / 77.4% | 0.689 |
| Wide scans | 92.7% / 83.3% | 24.6% / 9.8% | 89.8% / 81.3% | 89.1% / 76.9% | 0.180 |
| TPC-H | 78.3% / 63.3% | 82.5% / 65.6% | 79.3% / 58.4% | 78.6% / 63.2% | 2.500 |
| Distinct | 80.5% / 56.3% | 77.4% / 52.3% | 71.2% / 44.3% | 73.9% / 50.3% | 0.187 |
| Lookups | 42.8% / 23.3% | 56.6% / 36.5% | 49.5% / 29.1% | 46.8% / 32.7% | 0.952 |
| Windows | 30.4% / 13.1% | 30.1% / 14.3% | 29.8% / 12.7% | 39.0% / 20.4% | 0.093 |

Wide scans illustrate the limits of a single percentage. A worker
can complete a metadata answer without parallelizing a read. In a
one-worker Vortex session the caller drives the runtime, while the
provider can use a blocking pool for file operations. A process can
therefore exceed one active core despite a one-lane operator grant.
The process counter cannot attribute those cycles to particular
reads. Keep them in the cost of returning the answer.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.5% | 80.6% | 7.222 | 7.255 | 4.785 | 4.721 |
| Top-K | 36 | 91.0% | 76.6% | 3.058 | 3.077 | 2.089 | 2.079 |
| Grouping | 100 | 88.7% | 73.6% | 5.013 | 5.033 | 3.789 | 3.788 |
| Wide scans | 16 | 88.5% | 77.3% | 2.029 | 2.018 | 1.262 | 1.272 |
| Filters | 40 | 91.6% | 60.5% | 0.674 | 0.671 | 0.538 | 0.540 |
| Distinct | 20 | 75.8% | 50.7% | 0.478 | 0.476 | 0.438 | 0.429 |
| Lookups | 36 | 50.5% | 31.8% | 1.676 | 1.679 | 1.478 | 1.473 |
| Sets | 8 | 90.1% | 74.9% | 0.212 | 0.216 | 0.147 | 0.149 |
| Windows | 4 | 31.3% | 14.8% | 0.111 | 0.110 | 0.112 | 0.111 |
| TPC-H | 88 | 80.0% | 62.8% | 10.812 | 10.789 | 8.336 | 8.261 |
| **Outside TPC-H** | 356 | 87.1% | 70.8% | 20.472 | 20.535 | 14.638 | 14.562 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.3% | 69.4% | 5.349 | 3.865 | 18.037 | 26.814 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`ed47fe37530dea1abf34a434381b13de141dd30e`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-source-grants/timings.md)
uses its own isolated run.
