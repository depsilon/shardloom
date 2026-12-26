# Evaluate repeated text alternatives once

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers verified. The 111 Parquet
workflows fell by 221.567 ms from SQL through Arrow. Engine time on
the 22 Parquet TPC-H statements moved from 5.142335 to 4.909776 s.
Q22 accounted for 213.819 ms of this movement.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 9.383148 | 9.158833 | 9.773576 | 9.552010 |
| Direct Vortex | 16.313340 | 16.115739 | 16.820128 | 16.625305 |
| ORC | 13.637922 | 13.447043 | 14.017951 | 13.830697 |
| Arrow IPC | 8.874339 | 8.608225 | 9.248997 | 8.984253 |

Revision `524dfa8800af0ed162d5c2d954188fa29fb81f46` compared with
[typed decimal arithmetic](../typed-decimal-arithmetic/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [shared evaluator](../../../../shardloom-vortex/src/local_primitives/native_relational_expression_text_membership.rs)
checks identity and type across a bounded tree of equality alternatives.
It evaluates a common text column or supported text expression once for
the live batch. Comparison borrows each prepared value. A missing input
is NULL. An unmatched value with a NULL alternative is also NULL. A
match stays true. An expression with a reused child in a completed
projection, unequal arguments or more than 32 tests keeps its original
evaluation.

A [fixed character range](../../../../shardloom-vortex/src/local_primitives/native_relational_scalar_batch.rs)
borrows its Unicode slice through the independent output copy. The
dictionary owner can apply it once per referenced label. A variable
or invalid bound retains the ordered row checks.

| Q22 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 325.557 | 238.652 | 326.465 | 313.647 |
| Trial | 111.738 | 77.423 | 109.521 | 97.451 |

The [public check](../../../../python/tests/native_dictionary_text_cases.py)
compares explicit alternatives and SQL membership through five entry
points on dictionary, flat, all-null and empty input. Separate expression
tests cover reversed literals, multibyte text, cancellation, invalid
character bounds and reservation denial. The two changes ran together,
so their individual contributions are unknown.
