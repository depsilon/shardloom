# Worker scaling after the coordinated native update

The [workflow trial](../flat-provider-intake/README.md) and CPU check used the same
build. All 1,332 answers passed in 72 sessions. Compared with the
[retained parent](../worker-scaling-index-admission/README.md), average CPU use
changed from 85.6% to **85.2%** at four workers and from
69.0% to **68.4%** on automatic. The 90% goal remains open.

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
| Parquet | 0.999 | 84.6% | 84.5% | 70.0% | 69.4% | 64 | 5 |
| Direct Vortex | 1.056 | 90.5% | 89.7% | 74.1% | 73.3% | 77 | 34 |
| ORC | 0.999 | 80.4% | 80.3% | 61.0% | 60.4% | 19 | 2 |
| Arrow IPC | 0.999 | 85.0% | 84.7% | 70.1% | 70.4% | 64 | 9 |
| **All inputs** | 1.015 | 85.6% | 85.2% | 69.0% | 68.4% | 224 | 50 |

Including setup once per session gave 83.7% and 66.5%. During
`collect()` the figures were 88.0% and 72.2%. All 444 single-worker
calls reported one source and one operator worker. The process clock
includes auxiliary threads. At one worker direct Vortex used 19.628 CPU
seconds over 18.579 elapsed seconds.

## Cost and scaling

Automatic finished 419 of 444 calls sooner than four workers.
Elapsed time fell by 27.3% and process CPU rose by 46.0%. Of the 25 slower
calls, 25 also used more CPU and added 0.031 s. Of those 25, 23 were
outside TPC-H.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 14.708 | 5.789 | 4.136 | 19.570 | 28.683 | 2.54× | 3.56× | 6 |
| Direct Vortex | 18.579 | 9.853 | 7.172 | 35.346 | 52.545 | 1.89× | 2.59× | 9 |
| ORC | 20.307 | 7.975 | 5.792 | 25.617 | 34.984 | 2.55× | 3.51× | 5 |
| Arrow IPC | 12.996 | 5.394 | 3.984 | 18.281 | 28.035 | 2.41× | 3.26× | 5 |
| **All inputs** | 66.590 | 29.011 | 21.084 | 98.815 | 144.248 | 2.30× | 3.16× | 25 |

## Where workers still go idle

The difference between elapsed time and process CPU time divided by
the lane count estimates unused capacity in equivalent seconds. The
worker count is a peak. These figures cannot identify a cause or
predict time savings.

| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |
| --- | ---: | ---: | ---: | ---: |
| Collection, full worker count | 406 | 2.893 | 391 | 4.486 |
| Collection, intermediate count | 4 | 0.102 | 19 | 0.523 |
| Collection, one worker | 34 | 0.341 | 34 | 0.498 |
| Declaration and export | 444 | 0.970 | 444 | 1.153 |
| **Whole calls** | **444** | **4.307** | **444** | **6.659** |

At automatic ten, the new build used 144.248 CPU seconds, down from
149.677 across the same 444 calls. Elapsed time decreased from 21.695 s
to 21.084 s. A change in the amount of work affects both measures.
Track both alongside the percentage.

The [separate worker trace](../worker-handoffs/README.md) covers the
preceding build. Its measured waits describe that scheduler and provider
combination. Verify any proposed transfer on the current build.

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
| Distinct | 89.8% / 74.7% | 105.6% / 86.3% | 86.4% / 60.8% | 85.2% / 65.5% | 0.035 |
| Joins | 92.8% / 80.5% | 99.6% / 90.1% | 81.7% / 60.5% | 94.6% / 87.5% | 0.466 |
| Top-K | 85.8% / 69.4% | 100.3% / 85.8% | 84.3% / 68.8% | 92.2% / 80.7% | 0.271 |
| Sets | 92.7% / 81.1% | 95.4% / 85.5% | 84.5% / 67.9% | 87.8% / 67.8% | 0.020 |
| Filters | 93.1% / 78.4% | 98.6% / 53.3% | 78.8% / 58.6% | 90.1% / 80.6% | 0.165 |
| Grouping | 91.1% / 77.7% | 94.4% / 81.8% | 80.4% / 58.0% | 90.8% / 75.3% | 0.632 |
| Wide scans | 91.6% / 81.8% | 24.6% / 9.8% | 88.4% / 80.7% | 85.7% / 73.9% | 0.183 |
| TPC-H | 79.5% / 63.4% | 84.4% / 68.9% | 81.4% / 60.9% | 81.2% / 64.7% | 2.221 |
| Lookups | 42.0% / 22.1% | 55.7% / 36.3% | 49.2% / 28.8% | 46.4% / 33.4% | 0.969 |
| Windows | 29.7% / 13.0% | 30.0% / 14.2% | 29.9% / 12.7% | 38.8% / 20.0% | 0.095 |

## Workload families

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 93.2% | 80.0% | 7.268 | 6.524 | 4.722 | 4.208 |
| Top-K | 36 | 91.8% | 77.2% | 3.013 | 2.828 | 2.012 | 1.908 |
| Grouping | 100 | 89.2% | 73.2% | 4.375 | 4.401 | 3.338 | 3.376 |
| Wide scans | 16 | 86.5% | 75.4% | 1.781 | 1.772 | 1.124 | 1.129 |
| Filters | 40 | 91.0% | 62.5% | 0.674 | 0.686 | 0.536 | 0.542 |
| Distinct | 20 | 95.4% | 75.0% | 0.291 | 0.291 | 0.213 | 0.213 |
| Lookups | 36 | 50.0% | 31.7% | 1.691 | 1.703 | 1.469 | 1.494 |
| Sets | 8 | 91.1% | 77.4% | 0.212 | 0.215 | 0.143 | 0.144 |
| Windows | 4 | 31.2% | 14.7% | 0.113 | 0.113 | 0.113 | 0.113 |
| TPC-H | 88 | 81.9% | 64.9% | 10.525 | 10.478 | 8.025 | 7.957 |
| **Outside TPC-H** | 356 | 87.0% | 70.6% | 19.419 | 18.532 | 13.670 | 13.127 |

## Same 101 Parquet requests on four engines

The [saved rivals](../worker-occupancy/README.md) exclude the same
eight constrained calls, the truncating cast and the Q01 precision
difference. Every clock below runs from declaration to Arrow return.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 84.5% | 69.1% | 5.011 | 3.590 | 16.929 | 24.804 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

The unscored run used the Apple M5 and revision
`717cd4b6583c9e2c605c0dda79408fe600cfed8b`. Each input ran once
at one worker, four workers and automatic, in six fresh sessions per
setting. The one-worker control changes only the public limit from
the four-worker environment. Automatic removes thread overrides.
All answers, including the separately verified truncating cast, both
memory budgets, binary hashes and input identities passed the checks.
No guard reported interference. A single observation per case cannot
estimate repeatability. The [workflow decision](../flat-provider-intake/timings.md)
uses its own isolated run.
