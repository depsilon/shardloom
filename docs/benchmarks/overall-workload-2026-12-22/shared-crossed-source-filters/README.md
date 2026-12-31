# Apply proven scan bounds across earlier row comparisons

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers matched. Q12 used 100.496 ms less
engine time across four inputs, but the complete 111 Parquet workflows
rose by 3.637 ms. All four engine totals together fell by 88.458 ms.
The same Parquet reference remains in effect.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.082498 | 4.089096 | 4.485699 | 4.489335 |
| Direct Vortex | 6.992678 | 6.930300 | 7.511340 | 7.460177 |
| ORC | 5.553704 | 5.550438 | 5.943718 | 5.938319 |
| Arrow IPC | 3.564545 | 3.535133 | 3.957521 | 3.932273 |

Revision `481606e258002bc17d3869222dd1448e3713bb3a` compared with
[Branch domains before joins](../shared-branch-join-domains/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

For a scan behind a row comparison the binder tested whether a
later bound could reach the existing scan predicate. It traversed
only direct column projections and infallible predicates over
unrestricted storage. The earlier comparison remained in the plan.
An observer, a limit, a source offset, a computed column, a fallible
expression or an unverified producer prevented the move. The ordinary
reader still had to accept the bound.

- On the parent, a two-column comparison prevented a later literal
  bound from reaching region exclusion. In the trial all five public
  interfaces checked the four Parquet regions, excluded two and
  returned the original pairs. All four inputs agreed on the answer.
  The native controls also covered swapped aliases, a strict floating
  error, overflow, observation and a limit with an offset.
- The two builds agreed on all 192 separate results under 64 MiB at
  one and four workers. They included 96 late bounds and the same 96
  requests with the bound first. Across the late bounds Parquet rows
  delivered fell from 2,429,716 to 758,870. For each of direct Vortex,
  ORC and IPC, 2,526,480 fell to 784,564. All 96 late cases delivered
  fewer rows. Both builds peaked at 21,401,263 native reserved bytes.
- On a separate Q12 control, scan rows delivered fell from 2,615,049
  to 1,431,218 on each input. All 1,220,000 build keys remained.
  Parquet decoded fewer rows. ORC and IPC decoded the original number
  of rows. Data bytes read were unchanged for those three inputs.
  The Vortex receipt did not supply an equivalent byte count.
- The 46 checks included workspace formatting, Clippy and tests, both
  feature selections, 1,968 native tests (six ignored), 66 CLI tests,
  50 installed package and surface checks, and 25 additional join
  checks. A reader-only lint caught a wildcard in the first draft.
  Naming the unsupported input variants resolved it before scoring.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Date range after row comparisons | 4 | 421.789 | 321.294 |
| Two fanout joins | 8 | 502.081 | 503.668 |
| Two grouped star joins | 8 | 771.557 | 779.544 |
| Other grouped dimension joins | 8 | 399.648 | 400.097 |
| Mixed range and membership joins | 4 | 446.195 | 436.189 |
| Other multi-input reductions | 28 | 3,154.325 | 3,143.810 |
| Paired text alternatives | 4 | 366.118 | 362.075 |
| Chained date and decimal grouping | 4 | 448.385 | 436.487 |
| Other grouped join chains | 12 | 1,534.949 | 1,540.589 |
| Wide integer Top-K | 12 | 924.483 | 922.382 |
| Joins | 96 | 4,295.717 | 4,313.504 |
| TPC-H | 88 | 7,624.380 | 7,489.743 |
| Grouping | 100 | 3,592.905 | 3,616.243 |
| Top-K | 36 | 2,000.765 | 2,000.037 |
| Lookups | 36 | 1,098.144 | 1,098.052 |
| Wide scans | 16 | 429.433 | 430.736 |
| Filters | 40 | 636.756 | 639.165 |
| Distinct | 20 | 245.790 | 247.782 |
| Sets | 8 | 186.920 | 185.652 |
| Windows | 4 | 82.614 | 84.052 |
| All queries | 444 | 20,193.425 | 20,104.967 |

Subsets overlap. Q12 engine time fell from 93.1 to 60.1 ms on
Parquet, 122.1 to 114.7 ms on Vortex, 117.5 to 89.8 ms on ORC and
89.1 to 56.8 ms on IPC. Across Parquet, grouping rose by 16.487 ms
and joins rose by 7.503 ms. A single observation cannot attribute
the changes outside the covered shape to the binder. An earlier
scan bound still leaves substantial build and decode work.
