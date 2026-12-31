# Consume checked decimal coefficients without an intermediate column

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers matched. The 111-call Parquet workflow
rose by 79.791 ms. Across all inputs the ten statements containing
a nested price adjustment rose by 34.008 ms in the engine. All four
engine totals increased. Keep the carried group keys implementation.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.199605 | 4.267236 | 4.589339 | 4.669129 |
| Direct Vortex | 6.927321 | 6.983826 | 7.443483 | 7.505467 |
| ORC | 5.617440 | 5.681357 | 6.006161 | 6.065121 |
| Arrow IPC | 3.630572 | 3.661109 | 4.024708 | 4.049351 |

Revision `85cecb5dc12b9dd5b1ddab2b86030a8d669da968` compared with
[Carried group keys](../shared-carried-group-keys/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A checked decimal expression could pass its coefficient directly to
a second operation in the same row. The ordinary evaluator finishes
the right child before reporting any parent failure. On a parent
error the trial checked the remaining child rows in order. It kept
the existing arithmetic, precision and projection reuse rules.

- On 65,536 input rows the trial removed at least 1,048,576 bytes
  from peak reservations for the expression. Separate evaluator tests
  compared all 18 combinations of child operand order and arithmetic
  operations over shifted nullable slices. They also covered wide
  cancellation, projection reuse, cancellation of execution and a
  late invalid coefficient following an earlier parent overflow.
- An independent decimal reference verified 80 scalar and grouped
  queries per build on 65,579 rows. It covered both operand orders,
  nested products, conditional evaluation and a plain product. All
  answers and decimal types matched with one and four workers on all
  inputs. The largest observed native reservation was 12,106,436
  bytes on each build. The isolated saving did not reduce that peak.
- All 39 checks passed, including 69 focused Rust tests, 1,989 native
  tests with six ignored, 66 CLI tests, workspace tests and Clippy.
  The installed builds passed the five-interface pricing control.
  The candidate passed 50 public tests and 26 additional checks.
  No CPU profiling ran.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Nested price arithmetic | 40 | 4,617.001 | 4,651.009 |
| Other decimal products | 8 | 389.076 | 391.399 |
| Chained date and decimal grouping | 4 | 437.412 | 437.990 |
| Other grouped join chains | 12 | 1,523.924 | 1,527.593 |
| Two grouped star joins | 8 | 990.571 | 997.068 |
| Two fanout joins | 8 | 539.168 | 539.574 |
| Wide integer Top-K | 12 | 913.766 | 932.788 |
| Joins | 96 | 4,437.406 | 4,478.222 |
| TPC-H | 88 | 7,736.755 | 7,804.565 |
| Grouping | 100 | 3,561.469 | 3,606.021 |
| Top-K | 36 | 1,984.853 | 2,010.794 |
| Lookups | 36 | 1,078.651 | 1,100.572 |
| Wide scans | 16 | 426.113 | 438.076 |
| Filters | 40 | 637.823 | 640.426 |
| Distinct | 20 | 244.503 | 245.712 |
| Sets | 8 | 184.414 | 185.603 |
| Windows | 4 | 82.950 | 83.537 |
| All queries | 444 | 20,374.937 | 20,593.528 |

The pricing subset includes Q01, Q03, Q05, Q07, Q08, Q09, Q10, Q14,
Q15 and Q19. The other products are Q06 and Q11. Each row measures
whole requests. Subsets overlap, and SQL syntax alone cannot prove
a particular representation reached the combined operation.
