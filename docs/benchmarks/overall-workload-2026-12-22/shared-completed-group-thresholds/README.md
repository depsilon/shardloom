# Filter completed groups before gathering keys

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. Parquet SQL through Arrow increased
by 47.404 ms. The reader totals moved in opposite directions and the
four-input engine total increased by 98.228 ms. G223 remains the reference.
This is one observation per statement, without an estimate of noise.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 3.990242 | 4.341663 | 4.389067 |
| Direct Vortex | 6.920638 | 6.841663 | 7.437812 | 7.367025 |
| ORC | 5.356318 | 5.394503 | 5.742514 | 5.785984 |
| Arrow IPC | 3.400636 | 3.492453 | 3.787801 | 3.886417 |

Revision `50911e65cbdeff7bbaa877353b243d7890b7adc9` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every call](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

The trial applied a bound comparison to completed counts or totals
after merging the last contribution. A single owner supplied the key
positions. Only eligible integer keys and one checked measure with
optional counts could bypass ordinary output construction. Other
expressions and independently fallible measures kept their original
evaluation. A run needed only endpoints. Gaps used a credited page
of positions. Surviving totals still paid for output finalization.

On the renamed grouped fixture, all 98,319 groups reached the comparison
and just 124 reached output gathering at one, two and four workers.
A semi-join needed all 372 matching detail rows. It still replayed
294,957 rows after decoding them once. No, sparse and full selections,
reversed comparisons, NULL keys, all-NULL totals, signed zero, exact and
inexact decimal rescaling, independently failing sums, late reversal,
precision overflow, cancellation and consumer failure were checked.
These counters were test-only. The scored runs measure whole calls.

A separate generated input for Q18 still replayed 4,881,060 rows on
Parquet, ORC and IPC. Direct Vortex delivered 9,762,120 rows from that
relation. There was no opportunity here to remove either logical use.
Q18 saved 5.953 ms across the four scored inputs. Grouping as a family
added 32.222 ms. A separate reuse trial must prove population and
multiplicity before it can remove a scan. This threshold change and
its test instrumentation were removed together.

The 192 chain, 48 grouped and 48 weighted controls matched their
retained answers, match counts, validations and aggregate row counts.
Their largest native reservations stayed at 9,764,153, 21,667,041 and
16,939,481 bytes respectively. Formatting, Clippy, static checks,
2,056 feature-enabled native tests, 66 CLI tests, 3,453 workspace
tests and 53 installed checks passed. The native suite ignored six
diagnostic tests. CPU studies remain paused.

## Selected controls and family totals

The first thirteen rows are overlapping controls. The families starting
with Joins partition the workload. All totals include the verified cast.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Repeated grouped input | 4 | 458.595 | 452.642 |
| Subquery threshold (Q11) | 4 | 76.997 | 78.457 |
| Grouped line totals | 4 | 806.619 | 813.821 |
| Other TPC-H controls | 32 | 2,856.262 | 2,826.824 |
| Date bounds and paired comparisons | 4 | 311.660 | 311.251 |
| Other selective joins | 16 | 1,732.387 | 1,714.884 |
| Selective key chain | 4 | 612.040 | 603.474 |
| Two grouped star joins | 8 | 469.909 | 477.784 |
| Two fanout joins | 8 | 513.420 | 505.051 |
| Other grouped dimension joins | 8 | 382.824 | 379.988 |
| Mixed range and membership joins | 4 | 453.862 | 438.168 |
| Paired text alternatives | 4 | 359.495 | 363.426 |
| Wide integer Top-K | 12 | 918.025 | 932.029 |
| Joins | 96 | 3,970.637 | 3,980.278 |
| TPC-H | 88 | 7,420.179 | 7,400.695 |
| Grouping | 100 | 3,576.784 | 3,609.006 |
| Top-K | 36 | 1,995.550 | 2,008.684 |
| Lookups | 36 | 1,081.154 | 1,115.927 |
| Wide scans | 16 | 432.260 | 450.427 |
| Filters | 40 | 632.015 | 638.589 |
| Distinct | 20 | 245.647 | 246.986 |
| Sets | 8 | 184.040 | 184.538 |
| Windows | 4 | 82.367 | 83.731 |
| All queries | 444 | 19,620.632 | 19,718.861 |
