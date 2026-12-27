# CPU use when workers can claim the rest of a reduction

The [workflow trial](../shared-reduction-claims/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-conditional/README.md), average CPU use
changed from 83.5% to **84.1%** at four workers and from
66.3% to **67.7%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.6% | 84.6% | 69.7% | 69.9% | 63 | 7 |
| Direct Vortex | 1.053 | 89.1% | 89.3% | 72.0% | 73.1% | 72 | 9 |
| ORC | 0.999 | 77.0% | 77.1% | 56.5% | 57.2% | 12 | 3 |
| Arrow IPC | 0.999 | 82.0% | 84.5% | 67.0% | 71.1% | 66 | 11 |
| **All inputs** | 1.014 | 83.5% | 84.1% | 66.3% | 67.7% | 213 | 30 |

Including setup once per session gave 82.9% and 66.1%. During
`collect()` the figures were 86.5% and 70.9%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 21.055 CPU
seconds over 19.988 elapsed seconds.

## Cost and scaling

Automatic finished 408 of 444 calls sooner than four workers.
Elapsed time fell by 27.2% and process CPU rose by 46.7%. Of the 36 slower
calls, 35 also used more CPU and added 0.063 s. Of those 35, 27 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 15.970 | 6.365 | 4.695 | 21.547 | 32.818 | 2.51× | 3.40× | 9 |
| Direct Vortex | 19.988 | 11.310 | 8.253 | 40.409 | 60.348 | 1.77× | 2.42× | 10 |
| ORC | 21.565 | 9.295 | 6.697 | 28.683 | 38.331 | 2.32× | 3.22× | 10 |
| Arrow IPC | 14.305 | 6.260 | 4.562 | 21.148 | 32.451 | 2.29× | 3.14× | 6 |
| **All inputs** | 71.827 | 33.230 | 24.207 | 111.787 | 163.948 | 2.16× | 2.97× | 35 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 404 | 3.829 | 332 | 4.530 |
| Collection, intermediate count | 6 | 0.154 | 78 | 1.649 |
| Collection, one worker | 34 | 0.341 | 34 | 0.499 |
| Declaration and export | 444 | 0.959 | 444 | 1.134 |
| **Whole calls** | **444** | **5.283** | **444** | **7.812** |

The largest change was on Arrow IPC. At ten workers it finished in
4.562 s and used 32.451 s of process CPU. Its weighted utilization
rose from 67.0% to 71.1%. The separate four-worker performance pass
was slower on every input. Keep the two observations distinct.

### Time to answer and cost of parallel work

Across the same requests, automatic used 2.25 times the process CPU of
one worker for a 2.97× speedup. More completed tasks can raise CPU use
even when time to answer increases. Compare the full queue of work and
the work performed for each input, including first calls.

For example, in `collect()` for the wide Top-K with 32 payload fields,
direct Vortex used 0.516 CPU seconds at one worker and 3.168 at ten.
Elapsed time fell from 0.491 to 0.351 s. In the repeated-input Q18 call
on ORC, the source and operator both reported a peak of ten workers.
The process averaged just 2.39 cores during collection. Inspect these
two effects separately. The [worker trace](../worker-stage-study/README.md)
identified ordered handoffs and gaps between active stages. The
process clock alone cannot identify a lock, copy or memory stall.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 90.8% | 77.9% | 7.746 | 7.799 | 5.050 | 5.043 |
| Top-K | 36 | 92.3% | 80.1% | 3.383 | 3.775 | 2.566 | 2.653 |
| Grouping | 100 | 87.6% | 73.1% | 5.297 | 5.299 | 3.953 | 3.913 |
| Wide scans | 16 | 88.5% | 78.4% | 2.043 | 2.033 | 1.331 | 1.258 |
| Filters | 40 | 89.9% | 61.4% | 0.687 | 0.689 | 0.542 | 0.542 |
| Distinct | 20 | 75.3% | 50.8% | 0.723 | 0.726 | 0.599 | 0.595 |
| Lookups | 36 | 50.5% | 32.1% | 1.797 | 1.695 | 1.570 | 1.477 |
| Sets | 8 | 89.4% | 74.8% | 0.223 | 0.217 | 0.149 | 0.149 |
| Windows | 4 | 31.4% | 14.8% | 0.112 | 0.111 | 0.112 | 0.112 |
| TPC-H | 88 | 79.8% | 62.2% | 10.967 | 10.887 | 8.584 | 8.464 |
| **Outside TPC-H** | 356 | 86.2% | 70.7% | 22.010 | 22.343 | 15.871 | 15.743 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.4% | 69.7% | 5.509 | 4.083 | 18.602 | 28.449 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`fbe4a4eb6c90b96470c3bf68d15ecaeed7d32b4e`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-reduction-claims/timings.md)
uses its own isolated run.
