# Share ordered group boundaries across batches

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** The complete Parquet workflow fell by 281.139 ms.
All 444 answers verified. Direct Vortex took longer on this pass.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10.436613 | 10.155747 | 10.838481 | 10.557342 |
| Direct Vortex | 18.891400 | 23.068742 | 19.411354 | 23.645733 |
| ORC | 14.835162 | 14.432233 | 15.234296 | 14.833468 |
| Arrow IPC | 10.213658 | 10.033250 | 10.627219 | 10.453779 |

Revision `a1661a1b2e6cde5eee2f1305c69fdbef6bf452b6` compared with
[compact grouped totals](../compact-grouped-totals/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The shared grouping state checks a signed integer sequence before
publishing the batch's ordinals. Repeated keys at a worker boundary map
to the preceding group. A reversal, missing value or changed owner takes
the already published representatives into the exact index. All remaining
rows are processed once. The [design and counterexamples](../../../architecture/shared-work-elimination-2026-12-25.md#1-reconcile-the-only-group-shared-across-two-ordered-ranges)
describe the boundary rule.

In the two-part 16,384-row test, the parent used 8,200 index lookups and
the candidate used zero. On the independent Q18 data, 446 runs cross an
8,192-row boundary. Peak reservations fell by about 36 MiB on Parquet, ORC and
IPC and by 48,545,683 bytes on direct Vortex.

| Q18 engine, ms | Parent | Candidate |
| --- | ---: | ---: |
| Parquet | 417.92 | 224.76 |
| Direct Vortex | 2,271.49 | 2,939.63 |
| ORC | 493.85 | 296.32 |
| Arrow IPC | 398.66 | 215.54 |

Direct Vortex rose by 4.177 engine seconds across the entire cohort.
Q07, Q17 and Q18 accounted for 3.089 seconds of the increase. Preserve
that observation. The [next candidate](../decimal-block-totals/README.md)
also moved several unrelated statements. These individual runs cannot
identify how much of that movement the ordered grouping change caused.
