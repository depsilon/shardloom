# Carry match positions into grouped decimal measures

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the measured parent.** Integration waited for the regression
check, now [resolved](../shared-bound-decimal-arithmetic/README.md).
All 444 answers passed. Parquet saved 10.572 ms across the 111 calls
from SQL declaration through Arrow return. Across all inputs the engine
used 275.101 ms more. Q03 and Q10 together account for 255.033 ms
of that increase. Neither this trial nor its [CPU check](../worker-scaling-joined-measure-pages/README.md)
establishes a general speedup.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.670771 | 4.656423 | 5.071260 | 5.060688 |
| Direct Vortex | 7.984159 | 8.202648 | 8.510164 | 8.727225 |
| ORC | 6.550408 | 6.551252 | 6.943394 | 6.942995 |
| Arrow IPC | 4.088726 | 4.158842 | 4.477233 | 4.548418 |

Revision `54d495f44140062c1be88d13314ed3df25b5da5a` compared with
[Completed totals](../shared-completed-total-ranking/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The join owner can lend positions to grouped decimal measures after
the ordinary scheduler has sealed the build and restrictions. Group
keys use the existing match views. The ordinary expression evaluator
receives the projected decimal inputs and the ordinary grouped update
consumes the result. Unsupported shapes keep their existing native
execution. No reader, worker limit or source predicate changed.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| All TPC-H queries | 88 | 9,691.416 | 9,865.658 |
| Q03 | 4 | 599.700 | 788.119 |
| Q10 | 4 | 482.834 | 549.447 |
| Q05, Q09 and Q18 | 12 | 1,633.221 | 1,648.648 |
| Star joins | 8 | 1,468.628 | 1,472.581 |
| All joins | 96 | 4,937.670 | 4,977.930 |
| All queries | 444 | 23,294.064 | 23,569.165 |

Separate answer checks covered 21 TPC-H shapes on each of the four
inputs. Scan row counts and detached-row counts matched the parent.
Q03 reduced 25,298 matches directly on each input. Q10 reduced 93,253
on Parquet, ORC and IPC. Direct Vortex kept the ordinary Q10 reduction.
Q05, Q09 and Q18 did not acquire this reduction. The counts come from
the fixture, not the timed files.

A second fixture joined 103,493 facts with duplicate keys, unmatched
rows and nullable amounts, dates and labels. It produced 143,245
matches and 399 groups. Exact independent counts and decimal sums
agreed on all 32 calls across four inputs and one or four workers.
Twelve of the sixteen four-worker calls used the new reduction. The
expression spanning two input owners kept ordinary execution.

A separate four-worker Parquet profile checked Q03, Q10, Q04 and Q22
on each build. All eight answers agreed. Excluding wait stacks, Q03
had 82 of 379 samples in selected-field validation, including 75 in a
chunked take. On Q10, 55 of 228 samples included validation, 26 of
those included decimal scalar access. Neither parent profile sampled
this validation call. Samples can overlap. These observations identify
the next code to test without assigning a duration to a stack frame.
