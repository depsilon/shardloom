# Batch shared join evidence and gather retained values from their original segments

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `e4dbac1c0`.** All 444 answers passed. The Parquet
workflows took 40.580 ms longer. Direct Vortex, ORC and Arrow IPC
together saved 320.202 ms. The four-input total improved by 279.621 ms.
Keep [the selected join build](../shared-selected-build/README.md)
as the reference.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.386224 | 5.431443 | 5.798531 | 5.839112 |
| Direct Vortex | 8.546819 | 8.399901 | 9.079512 | 8.923948 |
| ORC | 7.635832 | 7.539717 | 8.041251 | 7.933422 |
| Arrow IPC | 5.014653 | 4.971213 | 5.426885 | 5.370076 |

Revision `e4dbac1c09caada35336bdad9d2c0f74f13d97d3` compared with
[shared selected build](../shared-selected-build/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A join or set operator accumulated probe and rejection counts while it
held the index. Its final update covered all visits, including partial
iteration over duplicate keys. For sparse integer and date payloads,
the gather followed selected positions through nested dictionary codes
and slices. It retained bounds, validity and exception handling for
each selected value.

On 84 independent controls, the parent and trial each recorded
1,895,967 membership probes, 719,863 rejections and 664,000 hot-key
rows in 8,300 visits. These checks verify reporting through the change.
The unit tests also covered early exits, cancellation, overflow, invalid
selected codes and payloads outside the selection.

Direct Vortex Q03 and Q05 saved 98.01 and 73.18 ms. The two Parquet
calls together took 1.77 ms longer. Across the standalone join family
Parquet took 26.77 ms longer. The two changes ran together, so neither
has an independent timing or CPU result here.
