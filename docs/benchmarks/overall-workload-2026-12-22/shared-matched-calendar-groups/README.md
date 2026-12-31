# Evaluate calendar grouping keys on matched positions

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers matched. Engine time for a five-join
calendar aggregation rose on every input, by 584.714 ms combined.
The 111 Parquet workflows took 102.866 ms more. Keep the previous
shared projection and its existing direct reductions.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.082475 | 4.186059 | 4.483146 | 4.586012 |
| Direct Vortex | 7.007396 | 7.104245 | 7.525951 | 7.627205 |
| ORC | 5.538974 | 5.670345 | 5.925806 | 6.059182 |
| Arrow IPC | 3.512300 | 3.639048 | 3.903620 | 4.030342 |

Revision `2bf386207ac722030af38acc233950640d641a90` compared with
[Bounded ordered index](../shared-bounded-ordered-index/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The existing join reducer can lend positions to grouped decimal
measures. A projected calendar field prevented it from doing so.
This trial binds that field to the original source and the destination
group slot. Only final matches reach the original calendar expression.
Computed slots and plain keys remain independent, even when several
slots refer to one date or the projection and grouping orders differ.

An intervening join can keep a selected date if the later probes do
not require it and the terminal frame validates it. Its physical
extent and unrestricted storage must match the bound owner. A decimal
can retain a widened integer coefficient under the existing decimal
reader. A different logical type or unknown descendant still fails
that admission check. The ordinary join handles declined shapes.

- The new calendar fixture on the parent returned the correct answer
  but sent zero of 32,763 matches to grouped reduction. The candidate
  sent all of them. It covered dates before 1970, NULLs, duplicates,
  reordered month and year slots, cancellation and the last lease.
- In a separate joined calendar and decimal control, the parent sent
  no matches directly to grouping. The release candidate sent 261,393
  on each input, in 601 Parquet, 596 Vortex, 597 ORC and 596 IPC
  batches, without a declined batch. All four returned 175 groups.
  The five joins still visited 1,306,965 matches per input. The
  frame checks covered 7,841,790 cells on Parquet, ORC and IPC
  and 8,103,183 cells on Vortex.
- All 218 focused tests, the workspace checks (3,453 tests), 2,026
  selected native tests (six ignored), 66 CLI tests and 75 installed
  and public checks passed. The first negative test used an invalid
  decimal precision for a 32-bit coefficient. The corrected test
  checks the original and widened forms of an unsupported inner array.
- At 64 MiB, all 96 separate date and decimal answers agreed with
  the independent reference and the parent. The 36 four-worker
  inner cases used the direct path. The 36 single-worker inner
  cases and 24 outer cases retained their existing execution.
  The first path assertion required a parallel reduction even
  with one worker. Checking the original receipts against the
  scheduler's actual condition resolved the test error. Both
  builds peaked at 6,817,355 reserved bytes on this fixture.
  No timed statement was repeated.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Calendar grouping over multiple joins | 4 | 660.917 | 1,245.631 |
| Other joins with dates | 16 | 1,712.543 | 1,701.184 |
| Two grouped star joins | 8 | 635.223 | 635.423 |
| Date range after row comparisons | 4 | 425.898 | 421.986 |
| Two fanout joins | 8 | 502.515 | 501.104 |
| Other grouped dimension joins | 8 | 411.034 | 400.788 |
| Mixed range and membership joins | 4 | 452.402 | 436.501 |
| Paired text alternatives | 4 | 365.546 | 366.034 |
| Wide integer Top-K | 12 | 926.621 | 925.852 |
| Joins | 96 | 4,176.448 | 4,144.236 |
| TPC-H | 88 | 7,661.828 | 8,187.903 |
| Grouping | 100 | 3,616.260 | 3,602.135 |
| Top-K | 36 | 2,002.215 | 1,998.001 |
| Lookups | 36 | 1,092.540 | 1,081.166 |
| Wide scans | 16 | 437.751 | 432.334 |
| Filters | 40 | 639.140 | 639.339 |
| Distinct | 20 | 247.658 | 246.944 |
| Sets | 8 | 183.744 | 185.289 |
| Windows | 4 | 83.561 | 82.349 |
| All queries | 444 | 20,141.145 | 20,599.696 |

Subsets overlap. Q09 rose from 143.206 to 261.445 ms on Parquet,
230.659 to 450.138 ms on direct Vortex, 177.524 to 304.935 ms on
ORC and 109.528 to 229.113 ms on IPC. The other 440 executions
together took 126.163 ms less. The direct group counter alone
does not measure the cost of repeatedly resolving column positions
and validating decimal inputs. A new trial needs evidence that it
reduces those operations before extending eligibility again.
