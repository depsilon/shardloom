# Store compact grouped decimal totals

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers verified. The Parquet workflow
fell by 318.917 ms against the shared ownership control. The rejected
join reduction is absent.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10.737499 | 10.436613 | 11.157397 | 10.838481 |
| Direct Vortex | 19.334903 | 18.891400 | 19.873012 | 19.411354 |
| ORC | 15.043819 | 14.835162 | 15.443864 | 15.234296 |
| Arrow IPC | 11.000455 | 10.213658 | 11.487483 | 10.627219 |

Revision `a8c23b55d95612418d137540fc0ba3176de790f7` compared with
[shared ownership](../shared-ownership/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Grouped decimal sums and means use a smaller exact state. Counts,
null behavior, precision and final rounding still belong to the same
reducer. Ordered additions use their original semantics. The consumers
and input formats share the change.

| Independent Q18 peak reserved bytes | Before | After |
| --- | ---: | ---: |
| Parquet | 687,435,109 | 451,636,581 |
| Direct Vortex | 635,919,750 | 343,063,942 |
| ORC | 671,244,831 | 435,446,303 |
| Arrow IPC | 663,100,887 | 427,302,359 |

These are native allocation reservations on separately generated data.
They do not measure process memory. Q18 on the scored Parquet input went
from 460.18 to 417.92 engine ms.

The first validation script also required activation of the rejected
join strategy. That assertion failed after the result checks because
this revision excludes that strategy. The independent answer-only
comparison checked all 128 generated cases against the parent. The Q02
fixture still reported zero direct rows. The historical activation
assertion remains applicable to the rejected join experiment only.
