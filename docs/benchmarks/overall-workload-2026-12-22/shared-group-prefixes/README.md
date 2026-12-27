# Reduce fully ordered groups before the worker merge

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `9c45d7198`.** SQL through Arrow across 111 Parquet statements
fell by 158.944 ms (2.16%). All 444 answers passed. The engine and
SQL through Arrow totals fell on each of the four inputs.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 6.962321 | 6.791489 | 7.358045 | 7.199101 |
| Direct Vortex | 11.698929 | 11.249887 | 12.212360 | 11.759664 |
| ORC | 10.183716 | 9.961702 | 10.570460 | 10.352240 |
| Arrow IPC | 6.610524 | 6.320317 | 7.001912 | 6.708225 |

Revision `9c45d719807240d546e5b8c2bf6551fcdba2b7be` compared with
[shared build ranges](../shared-build-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

When the complete group key determines the order, a worker keeps the
first LIMIT plus OFFSET keys and all contributions to them. A key
displaced by that many distinct local keys cannot win globally. Later
batches still validate every relevant input. Ordering by the aggregate,
or by only part of a key, needs the complete group set.

On a mixed-key fixture with 65,536 input rows, four workers
each handed over 28 groups, including the five offset positions.
Controls cover late contributions, both directions, repeated keys,
invalid values, cancellation and released memory. Across the four
mixed text and integer cases the Parquet engine took 414.15 ms on
the parent and 208.83 ms here. Direct Vortex moved from 642.36 to
415.15 ms, ORC from 646.96 to 528.20 ms and Arrow IPC from 473.43
to 311.20 ms. These are statement totals. The separate
[worker scaling check](../worker-scaling/README.md) predates the
change and remains the last observation of process CPU.
