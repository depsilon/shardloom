# Reuse completed sums across membership and detail consumers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The repeated-input query improved
on each reader, but the full 111-call Parquet SQL-through-Arrow total
rose by 124.683 ms. The four-input engine total rose by 394.616 ms.
G223 remains the reference. This single pass measures whole requests
and cannot isolate noise or a causal slowdown in unaffected operators.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 4.051059 | 4.341663 | 4.466345 |
| Direct Vortex | 6.920638 | 6.936746 | 7.437812 | 7.474935 |
| ORC | 5.356318 | 5.461598 | 5.742514 | 5.868712 |
| Arrow IPC | 3.400636 | 3.565845 | 3.787801 | 3.978341 |

Revision `60fa30a1901cd00249081a2d0522477aaf94312f` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every call](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

The binder required the same complete input, key, extent, validation,
unfiltered decimal measure and scale in both branches. It retained the
qualifying key and sum together. One inner match replaced a membership
test followed by another detail join. The final reducer still received
every matching probe, including duplicates from an intervening join.
Different sources or selections, unknown extents, incompatible measures,
insufficient headroom and potential count or precision overflow kept
the original plan. The remaining scan owned both fields and the same
validation. It no longer needed a replay recording or a repeated file
lease. The trial added no alternate reader or execution engine.

## Independent controls

Twenty-four renamed cases varied key order, skew, cardinality and
NULLs at one and four workers on four inputs. Each matched an independent
coefficient calculation. Each delivered 98,651 fewer rows. All 24 peak
native reservations fell. The maximum across these controls fell from
21,907,579 to 13,501,263 bytes. The 16 MiB admission test kept replay
available. A late overflow on a key without a probe still failed. Tests
also covered NULL-only qualifying totals, unmatched keys, duplicate
dimensions, changed populations, cancellation, retry and credit release.

On eight independently generated tables, the 21 checked queries per
reader matched all 84 answers. The repeated-input query returned 48
rows. Each input eliminated 4,881,060 delivered rows. Parquet, ORC and
IPC recorded zero replay passes instead of one. Direct Vortex delivered
the detail population once. Counts below exclude scored inputs.

| Input | Prior delivered | Trial delivered | Prior peak native bytes | Trial peak native bytes |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10,982,168 | 6,101,108 | 368,752,888 | 256,427,766 |
| Direct Vortex | 11,106,620 | 6,225,560 | 203,803,664 | 170,994,272 |
| ORC | 11,106,620 | 6,225,560 | 342,438,277 | 216,377,953 |
| Arrow IPC | 11,106,620 | 6,225,560 | 335,591,565 | 205,514,051 |

The original ORC control checked all 48 values, then failed its
assertion that a replay must occur. That observation was preserved.
The revised control required zero replay, one population and identical
output. The scored run followed the checks and ran only once.

The 192 chain, 48 grouped and 48 weighted controls matched prior answers,
match counts, validations and aggregate row counts. Formatting, Clippy,
static checks, 2,049 feature-enabled native tests, 67 CLI tests, 3,453
workspace tests and 53 installed checks passed. Six native tests were
ignored. CPU studies remain paused.

## Selected controls and family totals

The first thirteen rows are overlapping controls. The families starting
with Joins partition the workload. All totals include the verified cast.
Q18 saved 39.303 ms across the four inputs. The remaining 440 calls added
433.919 ms. The runtime change and its tests were removed together.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Repeated grouped input | 4 | 458.595 | 419.292 |
| Subquery threshold (Q11) | 4 | 76.997 | 78.306 |
| Grouped line totals | 4 | 806.619 | 827.647 |
| Other TPC-H controls | 32 | 2,856.262 | 2,903.895 |
| Date bounds and paired comparisons | 4 | 311.660 | 316.777 |
| Other selective joins | 16 | 1,732.387 | 1,757.428 |
| Selective key chain | 4 | 612.040 | 622.252 |
| Two grouped star joins | 8 | 469.909 | 502.806 |
| Two fanout joins | 8 | 513.420 | 510.292 |
| Other grouped dimension joins | 8 | 382.824 | 388.785 |
| Mixed range and membership joins | 4 | 453.862 | 451.859 |
| Paired text alternatives | 4 | 359.495 | 364.462 |
| Wide integer Top-K | 12 | 918.025 | 951.308 |
| Joins | 96 | 3,970.637 | 4,050.495 |
| TPC-H | 88 | 7,420.179 | 7,502.983 |
| Grouping | 100 | 3,576.784 | 3,652.736 |
| Top-K | 36 | 1,995.550 | 2,048.578 |
| Lookups | 36 | 1,081.154 | 1,129.770 |
| Wide scans | 16 | 432.260 | 459.419 |
| Filters | 40 | 632.015 | 648.440 |
| Distinct | 20 | 245.647 | 251.370 |
| Sets | 8 | 184.040 | 187.142 |
| Windows | 4 | 82.367 | 84.316 |
| All queries | 444 | 19,620.632 | 20,015.249 |
