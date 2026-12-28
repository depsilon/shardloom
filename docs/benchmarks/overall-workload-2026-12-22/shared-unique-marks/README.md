# Reuse worker membership for strictly ordered join keys with gaps

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `f38bafcd7`.** All 444 answers passed. Parquet took
12.739 ms longer from SQL through Arrow. The four-input total fell
by 9.754 ms. Keep the [shared ordering build](../shared-order-ranges/README.md).

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.265977 | 5.279000 | 5.668800 | 5.681539 |
| Direct Vortex | 8.334435 | 8.340890 | 8.857795 | 8.865712 |
| ORC | 7.467555 | 7.469504 | 7.862577 | 7.864520 |
| Arrow IPC | 4.960082 | 4.926132 | 5.355324 | 5.322971 |

Revision `f38bafcd71e1791d600bab0c12df172a027ff3bc` compared with
[shared order ranges](../shared-order-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [worker trace](../worker-stage-costs/README.md) identified a final
pass through ordered keys on the caller. The trial extended the worker
marks used by duplicate runs to strictly increasing or decreasing
signed keys with gaps. Consecutive keys retained their existing index.
A duplicate beyond the sample, incompatible directions or a reversal
could invalidate the compact representation. Each worker still checked
all keys. No sample on its own could establish uniqueness.

Controls covered both directions across word boundaries, signed limits,
late duplicate runs, a null, reversed ranges, cancellation and credit
return. Q09 and Q12 together took 30.5 ms less on the four inputs.
The TPC-H group took 57.6 ms longer and the standalone join group
took 63.8 ms less. A single observation on each input cannot isolate
the cause of those differences. The full Parquet loss ended this
trial before the separate CPU check.
