# Keep exact decimal literals and proven partials in the shared evaluator

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain against the integrated parent.** All 444 answers matched.
The Parquet workflow fell by 53.297 ms and engine totals fell on
all four inputs. The new Parquet workflow remains 25.563 ms above
the [archived short-page result](../shared-short-page-cutoffs/README.md).
One pass does not establish a repeatable speedup.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.574243 | 4.527859 | 4.981257 | 4.927960 |
| Direct Vortex | 7.919735 | 7.872518 | 8.447281 | 8.391149 |
| ORC | 6.440057 | 6.393968 | 6.832061 | 6.781786 |
| Arrow IPC | 3.958365 | 3.880295 | 4.353088 | 4.268083 |

Revision `dd64fecc8163c5166f30faf119a60f0c1cbf1a41` compared with
[Integrated workload control](../shared-integrated-control/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The width control used 1, 4, 16 and 32 sums over 2,051 rows, with
different validity masks. The existing reducer already visited each
independent input once. There was no reason to add a cross-column loop.

The shared arithmetic path expanded a constant operand before a checked
decimal operation. Across 24 combinations of type, operand order and
operation, the old path prepared 49,224 such positions. The new path
keeps one checked literal per expression and visits only the variable
operand. Unsupported or null constants use the existing evaluator.
Tests compare values and failures with the scalar operation, including
empty selections, shifted validity, wide cancellation and precision.

The old reducer used declared precision as its only bound. For
4,096 small coefficients in a Decimal(38,6) column it made 4,096
sequential updates. The new reducer also accepts a block when the
live total has headroom and each consumed coefficient fits a bound
of 2^126 divided by 1,024. This fixture now merges four partials.
At the first outlier it commits the exact preceding prefix and resumes
the original checked updates at the outlier. The two algorithms agree
on sign cancellation, wide promotion and first invalid values.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Conditional groups | 8 | 419.634 | 418.269 |
| Pricing expressions | 36 | 5,647.406 | 5,454.493 |
| Wide scans | 16 | 887.715 | 879.071 |
| Grouping | 100 | 3,592.380 | 3,612.102 |
| Joins | 96 | 4,961.030 | 4,971.651 |
| Filters | 40 | 641.911 | 638.465 |
| Top-K | 36 | 2,017.843 | 2,005.113 |
| Lookups | 36 | 1,111.167 | 1,086.712 |
| Distinct | 20 | 246.530 | 247.734 |
| Windows | 4 | 83.643 | 84.514 |
| Sets | 8 | 186.418 | 186.116 |
| TPC-H | 88 | 9,163.764 | 8,963.162 |
| All queries | 444 | 22,892.401 | 22,674.641 |

The first two subsets overlap the family rows. Pricing expressions
cover Q01, Q03, Q05, Q07–10, Q14 and Q19. The conditional cases are
`conversion_proxy` and `compare_periods`. Family times include the
entire query. Grouping, joins, distinct and windows were slower in
this observation. These sums do not measure the cost of a kernel.
There were no new CPU observations.
