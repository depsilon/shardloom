# CPU use with bounded ready ranges

The [workflow trial](../shared-ready-ranges/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-probes/README.md), average CPU use
changed from 82.9% to **82.8%** at four workers and from
65.5% to **65.1%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 83.7% | 84.0% | 68.3% | 68.7% | 62 | 8 |
| Direct Vortex | 1.059 | 88.2% | 88.5% | 71.2% | 72.1% | 71 | 9 |
| ORC | 0.999 | 75.9% | 75.9% | 55.1% | 55.2% | 12 | 2 |
| Arrow IPC | 0.989 | 83.3% | 81.3% | 67.9% | 63.7% | 50 | 0 |
| **All inputs** | 1.013 | 82.9% | 82.8% | 65.5% | 65.1% | 195 | 19 |

Including setup once per session gave 81.6% and 63.6%. During
`collect()` the figures were 85.0% and 68.1%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 21.112 CPU
seconds over 19.944 elapsed seconds.

## Cost and scaling

Automatic finished 405 of 444 calls sooner than four workers.
Elapsed time fell by 27.2% and process CPU rose by 43.1%. Of the 39 slower
calls, 38 also used more CPU and added 0.127 s. Of those 38, 32 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 16.002 | 6.428 | 4.652 | 21.595 | 31.945 | 2.49× | 3.44× | 7 |
| Direct Vortex | 19.944 | 11.699 | 8.375 | 41.421 | 60.368 | 1.70× | 2.38× | 11 |
| ORC | 21.445 | 9.473 | 6.921 | 28.743 | 38.224 | 2.26× | 3.10× | 13 |
| Arrow IPC | 14.794 | 6.762 | 5.056 | 21.983 | 32.217 | 2.19× | 2.93× | 7 |
| **All inputs** | 72.185 | 34.361 | 25.005 | 113.742 | 162.754 | 2.10× | 2.89× | 38 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 403 | 4.384 | 331 | 5.335 |
| Collection, intermediate count | 4 | 0.110 | 76 | 1.595 |
| Collection, one worker | 37 | 0.460 | 37 | 0.647 |
| Declaration and export | 444 | 0.972 | 444 | 1.153 |
| **Whole calls** | **444** | **5.926** | **444** | **8.730** |

On Parquet, 38 four-worker calls changed their physical range count,
from 176 tasks to 774 in total. Those calls took 2.206 s and 2.202 s
in collection, using 3.75 and 3.77 cores. At automatic, 37 calls moved
from 397 to 767 tasks. Their collection times were 1.443 s and 1.398 s
at 8.24 and 8.50 cores. The other 74 automatic calls also took less
time in this check, by 88 ms with unchanged task counts. The separate
scored pass gave a loss. Neither observation isolates causality.

The extra work reached calls that already used most lanes. On the
retained parent, the 36 calls involving repeated inputs and subqueries
accounted for 23% of unused lane time during automatic collection on
all four inputs. They averaged 4.06 cores. Check where the first reader
has to save a full input before a later consumer can apply another filter.
Keep the raw data and each consumer’s selection separate.

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 90.2% | 76.6% | 7.683 | 7.891 | 5.120 | 5.133 |
| Top-K | 36 | 92.2% | 78.6% | 3.394 | 4.011 | 2.524 | 2.678 |
| Grouping | 100 | 87.5% | 71.6% | 5.263 | 5.349 | 3.917 | 4.004 |
| Wide scans | 16 | 86.6% | 76.1% | 2.086 | 2.093 | 1.307 | 1.311 |
| Filters | 40 | 89.1% | 61.3% | 0.682 | 0.699 | 0.556 | 0.551 |
| Distinct | 20 | 75.1% | 50.6% | 0.725 | 0.730 | 0.594 | 0.604 |
| Lookups | 36 | 48.1% | 30.4% | 1.693 | 1.798 | 1.497 | 1.577 |
| Sets | 8 | 87.3% | 73.5% | 0.215 | 0.219 | 0.149 | 0.154 |
| Windows | 4 | 31.2% | 15.0% | 0.114 | 0.112 | 0.113 | 0.112 |
| TPC-H | 88 | 77.4% | 57.6% | 11.312 | 11.458 | 9.073 | 8.881 |
| **Outside TPC-H** | 356 | 85.4% | 69.2% | 21.854 | 22.903 | 15.778 | 16.124 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 83.6% | 68.2% | 5.577 | 4.044 | 18.657 | 27.585 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`bba1a81e7821c34b84223dc9a9c84c75c32cd180`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../shared-ready-ranges/timings.md)
uses its own isolated run.
