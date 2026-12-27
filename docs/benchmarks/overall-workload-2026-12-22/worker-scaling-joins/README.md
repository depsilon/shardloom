# CPU use after shared worker changes

Across 444 SQL-to-Arrow calls, average CPU use rose from **70.4% to
79.5%** at four workers and from **49.9% to 61.1%** on automatic.
The same calls finished 12.3% and 16.8% sooner than on the
[previous measured build](../worker-scaling/README.md). Four workers
used 0.9% less total CPU time. Automatic used 1.9% more. The difference
covers four retained changes to join builds, group reduction, bounded
ordering with text payloads and membership counts.

[1,332 requests](requests.csv) · [72 sessions](sessions.csv) ·
[120 family comparisons](families.csv) · [Build and input records](identity.json) ·
[Reproduction](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/cpu/README.md)

## Utilization by input

Each row covers 111 calls per setting. The total sums process CPU time
and divides it by summed elapsed time and the available cores. The
one-worker column shows average cores under a one-lane execution limit.
The automatic setting had ten available cores.

| Input | One, cores | Prior four | Four | Prior auto | Auto | ≥90% at four | ≥90% at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 0.999 | 71.8% | 79.2% | 52.7% | 62.4% | 59 | 6 |
| Direct Vortex | 1.060 | 74.8% | 86.0% | 55.5% | 68.6% | 69 | 6 |
| ORC | 0.999 | 63.1% | 71.3% | 39.3% | 48.7% | 11 | 2 |
| Arrow IPC | 0.999 | 71.7% | 80.7% | 53.0% | 65.2% | 61 | 8 |
| **All inputs** | 1.016 | 70.4% | 79.5% | 49.9% | 61.1% | 200 | 22 |

With session setup included once per fresh session, the averages
were 78.5% and 59.8%. Within `collect()` they were 81.6% and 63.7%.
Context creation, declaration and Arrow return run near one core.
The process clocks include auxiliary threads. Only elapsed time is
available for the engine itself.

On direct Vortex, every one-worker request reported one source worker
and one operator worker. The process used 21.155 CPU seconds in 19.957
elapsed seconds. Of 1.761 CPU seconds off the calling thread, 1.759 were
inside `collect()`. The [resident reader](../../../../shardloom-vortex/src/resident_session.rs)
submits positional reads to the runtime's [blocking I/O pool](../../../../vendor/vortex-io/src/runtime/smol.rs).
The clocks do not identify individual threads. They cannot assign all of
that extra CPU time to reads or establish a violation of the execution
grant.

## Time and CPU cost

Automatic completed 381 calls sooner than four workers. It reduced
total elapsed time by 23.9% and used 46.1% more process CPU. Of the
63 calls that took longer and used more CPU, 45 were outside TPC-H.
They added 0.161 s in total. A busy process can still do excess work.

| Input | One, s | Four, s | Auto, s | Four CPU, s | Auto CPU, s | Speedup one to four | Speedup one to auto | Slower with more CPU at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 16.091 | 6.814 | 5.119 | 21.600 | 31.961 | 2.36× | 3.14× | 12 |
| Direct Vortex | 19.957 | 11.610 | 8.759 | 39.919 | 60.054 | 1.72× | 2.28× | 22 |
| ORC | 21.736 | 9.656 | 7.486 | 27.534 | 36.486 | 2.25× | 2.90× | 16 |
| Arrow IPC | 14.429 | 6.420 | 4.889 | 20.716 | 31.888 | 2.25× | 2.95× | 13 |
| **All inputs** | 72.213 | 34.501 | 26.254 | 109.769 | 160.390 | 2.09× | 2.75× | 63 |

## Whole requests by family

Each request belongs to one family. The last row summarizes the nine
families outside TPC-H. The percentages describe the whole call through
Arrow return. Several stages can contribute to one request.

| Family | Calls | Four | Auto | Prior four, s | Four, s | Prior auto, s | Auto, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 96 | 89.7% | 75.8% | 7.976 | 7.689 | 5.290 | 5.059 |
| Top-K | 36 | 91.9% | 78.5% | 3.879 | 3.360 | 3.088 | 2.509 |
| Grouping | 100 | 86.1% | 70.1% | 6.380 | 5.237 | 5.477 | 3.944 |
| Wide scans | 16 | 88.3% | 77.2% | 2.098 | 2.036 | 1.375 | 1.272 |
| Filters | 40 | 87.8% | 56.5% | 0.738 | 0.687 | 0.596 | 0.554 |
| Distinct | 20 | 74.1% | 49.0% | 0.740 | 0.721 | 0.620 | 0.599 |
| Lookups | 36 | 50.6% | 32.0% | 2.428 | 1.690 | 2.250 | 1.484 |
| Sets | 8 | 34.1% | 16.5% | 0.549 | 0.540 | 0.534 | 0.540 |
| Windows | 4 | 26.9% | 11.6% | 0.222 | 0.220 | 0.222 | 0.220 |
| TPC-H | 88 | 72.4% | 52.6% | 14.342 | 12.322 | 12.112 | 10.073 |
| **Outside TPC-H** | 356 | 83.5% | 66.4% | 25.009 | 22.179 | 19.452 | 16.180 |

- **Filtered join builds.** Across all four inputs, Q03, Q05 and Q10
  moved from 3.053 s to 1.953 s on automatic. CPU use rose from 18.1%
  to 37.8%. All twelve now report multiple operator workers. Check
  ownership of key insertion and the final ordered merge.
- **Repeated sources.** Q11 still reports one source worker and one
  operator worker on Parquet, ORC and IPC. Verify that a completed
  source can lend ranges under the same memory and cancellation limits.
  Direct Vortex already uses a different physical source capability.
- **Independent reads and reductions.** ORC has the lowest CPU use
  across inputs. Check stripe count, skew and coordinator work. All
  eight set calls and all four window calls reported just one operator
  worker. [The first set trial](../shared-set-counts/README.md)
  showed why additional parallel tasks must also reduce total work.

## Same 101 Parquet calls across four engines

The [local rival data](../worker-occupancy/README.md) are unchanged.
Exclude eight constrained calls, one cast difference and the DataFusion
Q01 precision difference on every engine. The same SQL-to-Arrow interval
covers all process threads. One worker was measured on ShardLoom only.

| Engine | Four | Auto | Four, s | Auto, s | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 78.3% | 61.3% | 5.966 | 4.510 | 18.682 | 27.631 |
| Polars | 91.5% | 69.3% | 2.453 | 1.833 | 8.977 | 12.698 |
| DuckDB | 87.2% | 63.8% | 3.026 | 2.280 | 10.557 | 14.555 |
| DataFusion | 90.2% | 68.4% | 2.716 | 2.108 | 9.804 | 14.425 |

## Measurement scope

This unscored December 26 run used the Apple M5 and the exact
[retained build](../shared-witness-partials/README.md)
`7e005e540ff0c49beb6b2476e0801b4622d16506`. The
driver and child hashes match the earlier three-setting study. Each
input ran once at one worker, then four, then automatic, in six new
sessions per setting. The one-worker control changes only the public
limit from the four-worker environment. Automatic removes explicit
thread overrides. The checks covered every answer, including the
verified truncating cast, both memory budgets, the reported worker
counts and input and binary identities. No guard reported interference.
A single run per setting cannot estimate run-to-run variation. The
[scored workflow results](../shared-witness-partials/timings.md)
remain separate.
