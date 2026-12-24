# One exact decimal total for compatible sums and averages

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `3041e23bf`.** All 444 answers verified. Parquet SQL through
Arrow rose by 0.073160 s (0.53%). All three other inputs also took longer.
The [decimal precision build](../decimal-precision/README.md) remains the
reference. Reverting only this experiment restored its exact source tree.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 13.467865 | 13.540284 | 13.865002 | 13.938162 |
| Direct Vortex | 19.589090 | 19.813240 | 20.099199 | 20.325582 |
| ORC | 17.332577 | 17.636117 | 17.718795 | 18.021769 |
| Arrow IPC | 12.306622 | 12.407885 | 12.688295 | 12.793878 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## What the trial tested

An ordinary bound SUM and AVG over the same column, input precision,
scale and filter could share the exact sum and non-null count. Final
precision, rounding and overflow stayed separate per output. DISTINCT
continued to maintain its own set. No adapter or reader changed.

The pre-change assertion found two running totals. A separate fixture
verified one per group after the change, including empty range merges
and a scalar aggregate. Two-key groups with nullable filters, intervening
distinct measures, differing output scales and different source columns
used five running totals for nine declarations. Independent accumulators
and hand-computed coefficients agreed. The follower still failed on both
inexact rounding and precision overflow.

## Where time moved

| Input | Q01 prior engine, s | Q01 trial engine, s | Change |
| --- | ---: | ---: | ---: |
| Parquet | 0.578175 | 0.531115 | −8.14% |
| Direct Vortex | 0.703715 | 0.639213 | −9.17% |
| ORC | 0.665186 | 0.629573 | −5.35% |
| Arrow IPC | 0.586693 | 0.547378 | −6.70% |

Q01 includes compatible decimal reductions. It falls outside the
109 common answers because the saved DataFusion result differs.
Across those 109, Parquet SQL through Arrow rose from 13.195217 to
13.313309 s. Q06, Q07 and Q18 rose on every input. One pass cannot
attribute movements in unrelated queries to this state change. A future
trial should address column access and validation across reductions.
