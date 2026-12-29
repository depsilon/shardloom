# Rank completed aggregate totals before copying grouped results

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `47450444d`.** All 444 answers passed. The 111 Parquet
workflows saved 71.731 ms from SQL declaration through Arrow return.
All four inputs improved. Together they saved 337.414 ms of engine
time and 357.622 ms across the full workflows. These are observations
from one pass.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.734484 | 4.670771 | 5.142991 | 5.071260 |
| Direct Vortex | 8.184762 | 7.984159 | 8.712083 | 8.510164 |
| ORC | 6.610392 | 6.550408 | 7.005877 | 6.943394 |
| Arrow IPC | 4.101840 | 4.088726 | 4.498722 | 4.477233 |

Revision `47450444d0bb0210b5c1e8945b36eb1c2585e94b` compared with
[Ranked order keys](../shared-ranked-order-keys/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Every worker contributes to the final totals. Only after all partial
groups merge can the owner rank a completed SUM or AVG alongside counts
and grouping keys. It uses the same final precision, rounding, empty
group rules and stable ordinal as ordinary publication. It retains at
most the requested limit plus offset under a live credit. When the
bound, domain or credit cannot be established, the original full
publication preserves error order. No partial sum can exclude a group.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Grouped joins with a final limit | 8 | 1,125.529 | 1,082.534 |
| Ranked account totals | 4 | 176.813 | 165.774 |
| All grouped reports | 100 | 3,620.671 | 3,577.662 |
| Ordering with limits | 36 | 2,022.152 | 1,994.416 |
| Joins | 96 | 4,998.148 | 4,937.670 |
| All TPC-H queries | 88 | 9,874.479 | 9,691.416 |

The first row covers Q03 and Q10, also counted in TPC-H. The account
totals appear in the ordering family. These are whole requests.
Unrelated changes within a family can reflect variation between passes.

For Q10 the final ordered prefix checked 20 rows instead of 31,019 and
copied 20 instead of 320. Q03 checked 10 instead of 9,544. The Q18
control still checked 48 rows. These counts agreed on Parquet, ORC and
IPC. Direct Vortex returned the same answers without this input counter.

The [grouped ordering tests](../../../../shardloom-vortex/src/local_primitive_relational_group_total_tests.rs)
check late updates, aliases, ties, offsets, NULLs and decimal overflow
in a losing group. Other tests check pressure, cancellation and credit
return. An independent SQL control used 84,167 rows, 11,093 groups,
nullable integers, Unicode and exact decimal sums. All 24 answers
matched the independently sorted totals at one and four workers across
the four inputs. Where reported, the final sorter received 82, 324 and
20 rows for the SUM, AVG and decimal cases, including their offsets.

A separate decimal test with 4,102 one-row Vortex slices failed a
4,168,600-byte reader allocation on the unbounded reference before
ranking. The same test passed with 257-row slices and the original
32 MiB limit. The [reader review](../../../architecture/phased-execution-plan.md#shared-reader-decisions)
tracks the original layout and reservation issue separately.

The [worker check](../worker-scaling-completed-total-ranking/README.md)
verified 1,332 answers. The CPU target is still open. The next test
addresses the cost of combining integer keys and typed partial states.
