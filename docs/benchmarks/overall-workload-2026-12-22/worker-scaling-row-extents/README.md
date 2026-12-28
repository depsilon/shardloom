# Worker scaling by selected rows

The [workflow trial](../shared-row-extents/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-bound-readers/README.md), average CPU use
changed from 85.4% to **85.5%** at four workers and from
68.7% to **69.1%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.5% | 84.5% | 69.8% | 70.3% | 63 | 9 |
| Direct Vortex | 1.056 | 90.7% | 90.4% | 73.3% | 74.1% | 77 | 37 |
| ORC | 0.999 | 80.3% | 80.3% | 61.1% | 60.8% | 16 | 5 |
| Arrow IPC | 0.999 | 83.8% | 84.8% | 70.0% | 70.7% | 62 | 15 |
| **All inputs** | 1.015 | 85.4% | 85.5% | 68.7% | 69.1% | 218 | 66 |

Including setup once per session gave 84.1% and 67.3%. During
`collect()` the figures were 88.3% and 72.8%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 20.077 CPU
seconds over 19.018 elapsed seconds.

## Cost and scaling

Automatic finished 412 of 444 calls sooner than four workers.
Elapsed time fell by 27.4% and process CPU rose by 46.7%. Of the 32 slower
calls, 32 also used more CPU and added 0.040 s. Of those 32, 23 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.786 | 5.825 | 4.300 | 19.688 | 30.236 | 2.54× | 3.44× | 9 |
| Direct Vortex | 19.018 | 10.667 | 7.622 | 38.590 | 56.512 | 1.78× | 2.49× | 9 |
| ORC | 20.198 | 8.122 | 5.886 | 26.077 | 35.758 | 2.49× | 3.43× | 6 |
| Arrow IPC | 12.937 | 5.445 | 4.012 | 18.477 | 28.384 | 2.38× | 3.22× | 8 |
| **All inputs** | 66.939 | 30.059 | 21.821 | 102.831 | 150.890 | 2.23× | 3.07× | 32 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 406 | 2.936 | 391 | 4.562 |
| Collection, intermediate count | 4 | 0.103 | 19 | 0.519 |
| Collection, one worker | 34 | 0.341 | 34 | 0.499 |
| Declaration and export | 444 | 0.971 | 444 | 1.152 |
| **Whole calls** | **444** | **4.351** | **444** | **6.732** |

The full-workload increase on direct Vortex is concentrated in TPC-H.
For those 22 requests, worker counts were unchanged against the parent.
At four workers the diagnostic took 69.5 ms more and used 236.5 ms more
CPU inside `collect()`. At ten, those differences were 29.9 and 560.3 ms.
These observations cannot isolate a particular operator or reader.

On automatic, `collect()` accounts for 3.917 s of the 5.056 s shortfall
at constant CPU cost. Declaration accounts for 0.154 s and Arrow export
for 0.985 s. The boundary matters for lookups, where only 0.430 s of
0.952 s falls inside `collect()`. In TPC-H, 2.080 s of 2.288 s falls
inside it. Q18, Q10 and Q05 together contribute 0.638 s there. All
three construct ordered join indexes. Compare the work to certify
order, record duplicate offsets and seal the index separately before
attributing a gain to a higher worker count.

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
| Distinct | 89.6% / 76.5% | 107.0% / 86.7% | 84.9% / 61.5% | 84.1% / 62.3% | 0.035 |
| Joins | 92.4% / 80.3% | 100.3% / 90.6% | 81.4% / 60.7% | 94.5% / 87.5% | 0.457 |
| Top-K | 85.8% / 72.5% | 100.4% / 86.3% | 84.2% / 71.2% | 92.9% / 82.4% | 0.249 |
| Filters | 93.0% / 78.2% | 100.1% / 51.7% | 78.6% / 58.3% | 89.2% / 76.1% | 0.171 |
| Sets | 92.4% / 80.7% | 96.0% / 85.2% | 84.3% / 69.0% | 88.6% / 63.4% | 0.022 |
| Grouping | 91.2% / 77.8% | 93.7% / 81.9% | 79.6% / 58.5% | 90.7% / 76.2% | 0.610 |
| Wide scans | 91.5% / 82.4% | 24.6% / 9.8% | 88.7% / 81.5% | 87.4% / 73.7% | 0.176 |
| TPC-H | 79.7% / 65.3% | 84.0% / 67.8% | 81.6% / 60.3% | 81.0% / 65.2% | 2.288 |
| Lookups | 42.5% / 23.6% | 55.5% / 36.6% | 49.5% / 28.9% | 46.6% / 33.2% | 0.952 |
| Windows | 30.0% / 12.7% | 30.2% / 14.3% | 29.9% / 12.7% | 38.4% / 19.8% | 0.095 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 94.0% | 81.2% | 7.294 | 7.280 | 4.760 | 4.698 |
| Top-K | 36 | 91.7% | 78.8% | 3.031 | 3.017 | 2.021 | 2.004 |
| Grouping | 100 | 88.7% | 73.5% | 4.382 | 4.395 | 3.376 | 3.324 |
| Wide scans | 16 | 87.0% | 75.9% | 1.793 | 1.756 | 1.148 | 1.129 |
| Filters | 40 | 91.4% | 61.4% | 0.689 | 0.674 | 0.543 | 0.539 |
| Distinct | 20 | 95.6% | 75.2% | 0.293 | 0.290 | 0.217 | 0.215 |
| Lookups | 36 | 50.1% | 31.9% | 1.699 | 1.690 | 1.489 | 1.476 |
| Sets | 8 | 91.2% | 76.5% | 0.214 | 0.212 | 0.146 | 0.147 |
| Windows | 4 | 31.3% | 14.7% | 0.111 | 0.114 | 0.111 | 0.113 |
| TPC-H | 88 | 81.9% | 64.8% | 10.590 | 10.631 | 8.113 | 8.177 |
| **Outside TPC-H** | 356 | 87.5% | 71.7% | 19.506 | 19.428 | 13.811 | 13.644 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.5% | 70.3% | 5.042 | 3.746 | 17.038 | 26.315 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`c240f2261bca63580acc966a1bbbff667acd7861`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-row-extents/timings.md)
uses its own isolated run.
