# Share sealed probes and membership state with grouped and ordered consumers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `626f1481d`.** All 444 answers passed. The 111 Parquet
workflows saved 104.126 ms. All four totals fell, from 28.346 s
combined to 27.804 s. The [CPU check](../worker-scaling-probe-consumers/README.md)
verified another 1,332 answers.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.386224 | 5.294290 | 5.798531 | 5.694406 |
| Direct Vortex | 8.546819 | 8.288696 | 9.079512 | 8.809223 |
| ORC | 7.635832 | 7.540739 | 8.041251 | 7.929663 |
| Arrow IPC | 5.014653 | 4.977150 | 5.426885 | 5.370456 |

Revision `626f1481d8938d14190bac8ea39f8c96dc643827` compared with
[Selected builds](../shared-selected-build/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The join seals its lookup once. A worker can now feed a grouped
consumer even when it must assemble a page of values. A bounded
ordered prefix can reuse the same lookup and worker grant. Each
worker ranks its own candidates when that is safe. Rich comparisons
preserve input order. A single completion step emits unmatched rows.
If the available credit rules out parallel pages, the original owner
finishes the same build.

The membership index keeps the first exact coordinate of a repeated
key when one occurrence proves the answer. A scalar `IN` miss needs
only one NULL witness. Correlated comparisons retain every candidate
they can still distinguish. The input walk checks the remaining fields
even after finding a NULL. A separate repeated-read test confirmed
that overlapping projections reused a held segment while each
consumer saw its own field order. This establishes reuse within one
execution. It does not establish that every repeated scan can share
a physical read or that unlike predicates can share an index.

| SQL through Arrow on all inputs | Parent, ms | Trial, ms |
| --- | ---: | ---: |
| Standalone joins | 6,457.505 | 6,358.158 |
| TPC-H | 10,446.257 | 10,186.186 |
| Q03 | 607.784 | 618.271 |
| Q04 | 315.154 | 304.400 |
| Q13 | 198.006 | 199.148 |
| Q18 | 520.153 | 461.037 |
| Q21 | 450.509 | 439.192 |

The individual queries are part of TPC-H. Q03 and Q13 took longer.
Q18 on direct Vortex accounted for 48.37 ms of the 59.12 ms Q18
difference. The experiment combines several changes and cannot
attribute the gain to any single one.

Controls covered duplicate ties, a single unmatched tail, a late
invalid field, empty sets, NULL witnesses, cancellation and independent
projection order. The installed build passed 67 public checks and
84 independent operator results. Numeric ordering, text ordering
and set operations passed 48 additional controls each.
