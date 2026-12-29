# Share temporal key owners and decimal checks across selected rows

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop the candidate.** All 444 answers passed. The 111 Parquet
calls cost 45.446 ms more from SQL declaration through Arrow return.
The four engine totals rose by 22.498 ms combined, although Q03 and
Q10 together saved 160.596 ms. Keep the earlier decision and its
integration hold.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.656423 | 4.702479 | 5.060688 | 5.106134 |
| Direct Vortex | 8.202648 | 8.198191 | 8.727225 | 8.723201 |
| ORC | 6.551252 | 6.582601 | 6.942995 | 6.971149 |
| Arrow IPC | 4.158842 | 4.108392 | 4.548418 | 4.497422 |

Revision `b239fd0003ede40d9cd8f93e14923fd797d00dd8` compared with
[Joined measure pages](../shared-joined-measure-pages/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The trial allowed exact resident temporal storage to supply keys
directly. Restricted temporal types, mismatched widths, unknown masks
and encoded leaves kept the selected provider. It also ran selected
precision checks on required 128-bit decimal coefficients without a
retained output buffer. Neither change touched file readers or SQL.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| All TPC-H queries | 88 | 9,865.658 | 9,876.859 |
| Q03 | 4 | 788.119 | 661.804 |
| Q10 | 4 | 549.447 | 515.166 |
| Q05, Q09 and Q18 | 12 | 1,648.648 | 1,662.931 |
| Star joins | 8 | 1,472.581 | 1,465.743 |
| All joins | 96 | 4,977.930 | 4,980.649 |
| All queries | 444 | 23,569.165 | 23,591.663 |

Q03 and Q10 improved on all four inputs, but together still used
94.436 ms more than before the joined measure trial. The other queries
outweighed the two gains in the full cohort. One pass cannot identify
the cause of each individual change.

The independent nullable fanout fixture passed 32 checks over two
worker limits, four projections and four inputs. It included missing
and duplicate join keys, a date, text, a decimal group and a
cross-input expression. The focused Rust checks covered cancellation,
memory pressure, selected errors and storage offsets.

### Separate sampling controls

The independent Parquet fixture ran Q03, Q10, Q04 and Q22 on the
earlier grouped ranking build, the joined measure parent and this
candidate. The direct Vortex fixture ran Q03 and Q10 on the same
builds. All 18 results matched. These observations are unscored.

| Selection validation on an active stack | Earlier | Parent | Trial |
| --- | ---: | ---: | ---: |
| Parquet Q03 | 0 / 287 | 82 / 379 | 0 / 298 |
| Parquet Q10 | 0 / 194 | 55 / 228 | 21 / 208 |
| Direct Vortex Q03 | 0 / 852 | 344 / 994 | 353 / 989 |

The stack counts include callees and exclude blocked samples. They
are directional evidence, not elapsed time. The Vortex stacks still
contain extension and chunked takes. A flat temporal view alone cannot
resolve repeated validation of encoded fields across join stages.
Test whether each carried group owner can actually lend positions
before committing to that representation.
