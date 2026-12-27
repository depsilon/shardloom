# Check and count a retained join build on shared workers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `b058fb84d` by maintainer decision.** All 444 answers passed.
The 111 Parquet workflows took 6.358557 s, up 36.330 ms from
`093491703`. Preserve the timing verdict of drop and keep the worker
change as part of the CPU work.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.924828 | 5.957628 | 6.322227 | 6.358557 |
| Direct Vortex | 10.712728 | 10.743395 | 11.221476 | 11.255905 |
| ORC | 8.771067 | 8.746039 | 9.155409 | 9.133481 |
| Arrow IPC | 5.737226 | 5.733978 | 6.124924 | 6.120092 |

Revision `b058fb84d9af35ecf91c65d43fe477e77b642118` compared with
[shared adaptive grants](../shared-adaptive-grants/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [worker trace](../worker-stage-study/README.md) found that the
conditional join checked and counted the retained build on the caller.
The same shared join can now assign disjoint batches to the resident
pool. Each worker proves its condition values and counts exact matches.
The directory budget covers simultaneous partials, merging and growth.
Narrow grants or insufficient headroom leave the same operation serial.

The original batches stay alive until every range succeeds. If any
proof fails, discard those counts and build the original position index.
Only matching probe rows evaluate the condition in their original order.
Fixtures check three count targets, duplicate and NULL keys, invalid text
in the last batch, a constrained grant, cancellation and cleanup.

With four workers, direct Vortex Q13 fell from 125.096 to 47.389 ms of
engine time. Direct Vortex as a whole was slower in this pass. See the
[separate CPU check](../worker-scaling-conditional/README.md) for all
1,332 comparisons at one worker, four workers and automatic.
