# Worker capacity under a shared memory budget

The [workflow trial](../shared-adaptive-grants/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-completion/README.md), average CPU use
changed from 83.4% to **83.6%** at four workers and from
64.3% to **66.9%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.7% | 84.6% | 66.8% | 69.9% | 62 | 8 |
| Direct Vortex | 1.060 | 87.9% | 88.6% | 69.4% | 72.0% | 72 | 10 |
| ORC | 0.999 | 76.6% | 76.6% | 54.6% | 56.7% | 10 | 3 |
| Arrow IPC | 0.999 | 83.6% | 83.9% | 67.1% | 69.7% | 62 | 3 |
| **All inputs** | 1.016 | 83.4% | 83.6% | 64.3% | 66.9% | 206 | 24 |

Including setup once per session gave 82.4% and 65.3%. During
`collect()` the figures were 86.0% and 70.1%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 21.192 CPU
seconds over 19.999 elapsed seconds.

## Cost and scaling

Automatic finished 396 of 444 calls sooner than four workers.
Elapsed time fell by 26.6% and process CPU rose by 46.9%. Of the 48 slower
calls, 46 also used more CPU and added 0.081 s. Of those 46, 40 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.964 | 6.291 | 4.653 | 21.289 | 32.504 | 2.54× | 3.43× | 11 |
| Direct Vortex | 19.999 | 11.276 | 8.178 | 39.945 | 58.921 | 1.77× | 2.45× | 18 |
| ORC | 21.460 | 9.175 | 6.713 | 28.110 | 38.087 | 2.34× | 3.20× | 11 |
| Arrow IPC | 14.220 | 6.128 | 4.586 | 20.572 | 31.965 | 2.32× | 3.10× | 6 |
| **All inputs** | 71.644 | 32.871 | 24.130 | 109.915 | 161.476 | 2.18× | 2.97× | 46 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 404 | 3.950 | 332 | 4.692 |
| Collection, intermediate count | 6 | 0.155 | 78 | 1.651 |
| Collection, one worker | 34 | 0.332 | 34 | 0.500 |
| Declaration and export | 444 | 0.956 | 444 | 1.139 |
| **Whole calls** | **444** | **5.392** | **444** | **7.982** |

In the [separate trace on the parent](../worker-stage-study/README.md)
the first ORC reduction of request 105 admitted four readers at four
workers. It admitted no parallel readers at ten. Retaining the
4,981,134 input rows left too little room for ten concurrent readers.
The controller now subtracts the shared replay once and admits the
affordable subset. Physical readers, reuse of complete resident batches
and window writers have independent grants inside the same CPU and
memory bounds.

The automatic call fell from 237.5 to 77.4 ms of engine time. Its
average cores during collection rose from 1.69 to 6.99, with the same
replayed rows. The four-worker call moved from 91.2 to 89.7 ms. The
ten-worker peak was unchanged because the later probe could already
use ten workers. The ordinary check does not record each stage. Keep
the full cohort as the measure of progress toward 90%.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 90.6% | 77.3% | 7.953 | 7.767 | 5.142 | 4.987 |
| Top-K | 36 | 92.0% | 78.7% | 3.436 | 3.361 | 2.573 | 2.510 |
| Grouping | 100 | 87.6% | 72.5% | 5.439 | 5.261 | 3.988 | 3.928 |
| Wide scans | 16 | 87.6% | 77.3% | 2.049 | 2.031 | 1.327 | 1.276 |
| Filters | 40 | 90.7% | 60.4% | 0.694 | 0.678 | 0.546 | 0.547 |
| Distinct | 20 | 75.3% | 50.3% | 0.732 | 0.723 | 0.611 | 0.596 |
| Lookups | 36 | 50.6% | 32.1% | 1.737 | 1.687 | 1.547 | 1.481 |
| Sets | 8 | 87.4% | 74.2% | 0.221 | 0.217 | 0.153 | 0.151 |
| Windows | 4 | 31.4% | 14.7% | 0.114 | 0.111 | 0.112 | 0.111 |
| TPC-H | 88 | 79.0% | 61.5% | 11.210 | 11.035 | 9.082 | 8.542 |
| **Outside TPC-H** | 356 | 85.9% | 69.9% | 22.375 | 21.835 | 15.999 | 15.588 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.4% | 69.7% | 5.438 | 4.030 | 18.351 | 28.108 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`093491703161b50a66e18fe9e59577bb4afc1eaa`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-adaptive-grants/timings.md)
uses its own isolated run.
