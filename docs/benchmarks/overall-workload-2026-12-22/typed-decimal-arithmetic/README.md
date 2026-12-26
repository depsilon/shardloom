# Bind decimal arithmetic once for the batch

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers verified. Parquet SQL through Arrow
fell by 184.297 ms. Across the 22 TPC-H statements the Parquet engine
total moved from 5.302 to 5.142 s. The largest change in those statements
came from Q1, down from 486.355 to 370.943 ms. On direct Vortex Q1 fell
from 585.407 to 483.924 ms, though Q6 rose from 135.497 to 163.351 ms.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 9.563081 | 9.383148 | 9.957873 | 9.773576 |
| Direct Vortex | 16.389007 | 16.313340 | 16.895964 | 16.820128 |
| ORC | 13.896840 | 13.637922 | 14.277740 | 14.017951 |
| Arrow IPC | 8.999549 | 8.874339 | 9.374270 | 9.248997 |

Revision `e8434066de43f55f86f5688433e6b2382c1e590a` compared with
[selected join output](../selected-join-output/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [shared expression evaluator](../../../../shardloom-vortex/src/local_primitives/native_relational_expression_decimal.rs)
borrows the physical integer or decimal storage and validity once per
operand. It reads both children in the original order, including a present
coefficient opposite a null. The same checked arithmetic determines the
result. The output is written into a reserved typed buffer. Shapes without
a supported representation still go through the existing checked evaluator.

The [expression controls](../../../../shardloom-vortex/src/local_primitives/native_relational_expression_decimal_tests.rs)
exercise sliced and mixed-width values, nulls, precision errors, memory
limits and cancellation. The separate public fixtures covered 16 cases
per input, including decimal reductions, conditional counts and grouped
distinct counts. No reader, benchmark or query identity participates in
operand selection.
