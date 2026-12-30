# Reduce bounded integer products into grouped match state

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 results agreed. The two grouped star joins improved
on all four inputs. Their combined engine time fell from 636.208 to
580.687 ms. The 111 Parquet workflows rose by 96.744 ms. Keep
[inherited match checks](../shared-inherited-match-checks/README.md)
as the reference.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.008104 | 4.086706 | 4.406987 | 4.503731 |
| Direct Vortex | 6.922997 | 6.951132 | 7.446908 | 7.488275 |
| ORC | 5.465513 | 5.530934 | 5.852330 | 5.934601 |
| Arrow IPC | 3.479303 | 3.761030 | 3.866994 | 4.186796 |

Revision `bb759654bc59a3c7dc785e14762c7e739c06d396` compared with
[Inherited match checks](../shared-inherited-match-checks/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every call](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

The original scalar subtotal cannot supply several groups. The trial
kept the first projected page, then bound two signed integer operands
directly to established group state. It checked maximum magnitudes on
the physical owners before interning any groups. A failed bound,
multiple readers of the same calculation or an incompatible type kept
the original projection and its error order. No reader changed.

- The parent built 32,763 product values for 32,763 matches on a
  separate two-join fixture. The candidate sent proven products
  directly to the existing typed integer accumulator. The test accounts
  for every match and requires some direct contributions. It does not
  claim the entire column cost disappeared.
- Other checks covered nullable SUM and AVG, a null-only group, duplicates,
  an unselected signed minimum, a larger appended segment, cancellation
  and an overflow on the final page before any output.
- All 55 stages passed. The focused suite passed 450 tests. The native
  suite passed 2,036 with six ignored. The 192 join-chain controls
  and 48 grouped-join controls agreed on answers, matches, validated
  cells and aggregate rows at one and four workers. Workspace checks,
  packaging and the public entry points passed. No CPU or rival runs.

The eight target calls saved 55.521 ms in the engine. Other families
also moved, including a 281.727 ms increase across all IPC statements.
One pass cannot assign those changes to the product loop. A different
mechanism should reuse a bound already established by the source or
the join, avoiding the new traversal of the integer domain.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Date bounds and paired comparisons | 4 | 311.499 | 324.130 |
| Other selective joins | 16 | 1,721.657 | 1,784.700 |
| Selective key chain | 4 | 624.468 | 652.689 |
| Two grouped star joins | 8 | 636.208 | 580.687 |
| Two fanout joins | 8 | 501.418 | 512.409 |
| Other grouped dimension joins | 8 | 384.824 | 396.185 |
| Mixed range and membership joins | 4 | 441.910 | 463.982 |
| Paired text alternatives | 4 | 363.471 | 369.984 |
| Wide integer Top-K | 12 | 921.743 | 964.453 |
| Joins | 96 | 4,136.897 | 4,138.347 |
| TPC-H | 88 | 7,446.790 | 7,689.484 |
| Grouping | 100 | 3,611.786 | 3,673.196 |
| Top-K | 36 | 2,001.592 | 2,057.692 |
| Lookups | 36 | 1,091.395 | 1,130.977 |
| Wide scans | 16 | 431.092 | 462.692 |
| Filters | 40 | 639.346 | 652.531 |
| Distinct | 20 | 246.769 | 252.184 |
| Sets | 8 | 186.253 | 187.368 |
| Windows | 4 | 83.997 | 85.331 |
| All queries | 444 | 19,875.918 | 20,329.802 |
