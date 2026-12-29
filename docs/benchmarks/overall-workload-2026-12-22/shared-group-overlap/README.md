# Overlap small exact group reductions on active worker lanes

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `5706451cd`.** All 444 answers passed. The 111 Parquet
workflows took 25.896 ms longer. ORC saved 178.19 ms. Vortex and
Arrow IPC also took longer, leaving a four-input gain of 109.12 ms.
Keep [the selected build](../shared-selected-build/README.md) as the reference.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.386224 | 5.402171 | 5.798531 | 5.824427 |
| Direct Vortex | 8.546819 | 8.563047 | 9.079512 | 9.092798 |
| ORC | 7.635832 | 7.465575 | 8.041251 | 7.863059 |
| Arrow IPC | 5.014653 | 5.040719 | 5.426885 | 5.456771 |

Revision `5706451cde8308441f8205f20912e9638d4cb7d5` compared with
[shared selected build](../shared-selected-build/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The reader sometimes has another portion ready while a helper still
owns the preceding group table. Previously it had to wait for the same
owner. If the table has already arrived, reuse it. Otherwise allow one
new partial when a live state has few keys and the budget allows
both owners. Merge in input order and publish one range.

Unlike [opening more ranges](../shared-group-windows/README.md),
this keeps the same range count and reader leases. The estimate is
a scheduling hint. Both states, late keys and merge scratch still
need live credit. Decline growing or incompatible groups, completed
prefixes, distinct counts and join probes that can multiply the input.

Tests hold a reply until the reader starts the next contribution.
They also cover an already returned owner, earlier failure, late keys,
small grants, cancellation and released memory. The installed wheel
ran independent operator controls as well as the workload checks.

The four-input join total fell by 120.97 ms. ORC accounted for
107.59 ms of that difference. The grouped queries saved 9.60 ms
overall, but took 18.51 ms longer on Parquet. These changes are
from one pass. There was no separate CPU run for this drop.
