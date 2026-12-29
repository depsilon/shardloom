# Combine completed Boolean columns with shared native predicate words

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the shared Boolean change.** All 444 answers passed.
The 111 Parquet workflows saved 68.690 ms. The engine total fell
230.518 ms across four inputs. Q06 alone accounted for 201.688 ms
of that change and improved on every input.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.581885 | 4.514699 | 4.983006 | 4.914316 |
| Direct Vortex | 7.868755 | 7.861022 | 8.391304 | 8.382017 |
| ORC | 6.496327 | 6.407144 | 6.889520 | 6.798637 |
| Arrow IPC | 3.997446 | 3.931031 | 4.392104 | 4.324122 |

Revision `c0dad5ee0f8d1906df36cab7af63f052b0c89263` compared with
[Ordered witness marks](../shared-ordered-witness-marks/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

An expression with two independently checked decimal columns can
require complete evaluation of its left child before the right one
starts. The compiled predicate correctly refuses to interleave those
checks. The enclosing AND or OR then used to revisit both Boolean
values through scalar access on every row.

The shared evaluator now combines completed results in groups of
up to 64 values. Both the compiled predicate and this operation use
the same true and false bits, the same NULL rules and the same
reserved result buffers. No filter moves across an expression that
could fail. No reader or public entry point changed.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| TPC-H | 88 | 9,307.625 | 9,097.205 |
| Q06 | 4 | 505.789 | 304.101 |
| Q19 | 4 | 627.239 | 616.025 |
| Q01 and Q14 | 8 | 1,830.392 | 1,822.011 |
| All filters | 40 | 641.148 | 637.231 |
| All joins | 96 | 4,943.981 | 4,952.247 |
| All queries | 444 | 22,944.413 | 22,713.895 |

Q06 fell from 111.068 to 63.255 ms on Parquet, 137.325 to 88.567 ms
on direct Vortex, 151.313 to 100.265 ms on ORC and 106.084 to 52.014 ms
on IPC. Other results were mixed. The 96 standalone joins rose by
8.266 ms together. The operator applies to ordinary Boolean results,
independent of the source or statement.

The tests check all nine nullable truth-table entries at different
bit offsets and lengths, including zero, exact words and partial
tails. An invalid coefficient at the last row still fails when
the left child alone decides the Boolean value. A required result
still rejects live NULLs. All 296 focused tests, 1,917 selected
native tests, workspace checks, installed wheel checks and four
preflights passed. Separate CPU studies remain paused.
