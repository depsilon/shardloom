# Balance admitted ranges by selected rows

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `c240f2261`.** All 444 answers passed. The 111 Parquet
workflows took 5.815 s, down 48.608 ms from `6eea710fb`. ORC took
100.611 ms less and Arrow IPC took 86.996 ms less. Direct Vortex
took 78.643 ms more. Across inputs the workflow took 30.075 s,
down 157.572 ms. The CPU objective remains open.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.457343 | 5.413257 | 5.863162 | 5.814554 |
| Direct Vortex | 10.070695 | 10.157588 | 10.587215 | 10.665859 |
| ORC | 7.837352 | 7.743811 | 8.231805 | 8.131194 |
| Arrow IPC | 5.152220 | 5.076443 | 5.550390 | 5.463394 |

Revision `c240f2261bca63580acc966a1bbbff667acd7861` compared with
[shared bound readers](../shared-bound-readers/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

For exact reductions, the shared scheduler can divide a range at a
scan page already read independently. For indivisible groups, it can
use the selected row counts after pruning to move boundaries between
workers. Use the new boundaries only if the largest assignment shrinks.
Keep the same grant, source order, result count and memory ownership.
Preserve the existing cursor, yielding, work claiming, zone map and
order-sensitive paths. No second read or per-row index is required.

At two lanes the 20,480-row native fixture reduced the largest range
from 16,384 to 10,240 rows. On a 36,000-row IPC fixture it fell from
32,000 to 18,000 with identical bytes read. These tests measure the
assigned work. They cannot predict how long a page takes. Other tests
cover empty and pruned groups, skew, a short tail, an indivisible
outlier, mismatched counts, cancellation and ordered publication.

Across the four inputs the standalone joins took 103 ms less and
grouping took 75 ms less. TPC-H took 32 ms more, including a 115 ms
increase on direct Vortex. These are single observations.

The [worker check](../worker-scaling-row-extents/README.md) verified
1,332 answers. CPU use averaged 85.5% at four workers and 69.1% on
automatic ten. Compare ordered join construction next.
