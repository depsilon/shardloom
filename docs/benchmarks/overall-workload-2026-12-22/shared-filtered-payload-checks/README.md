# Reuse checked column values across filtered selections and ranking

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `b5cd7c99c`.** All 444 answers passed. The 111 Parquet calls
saved 1.599 ms from SQL through Arrow return. The four inputs saved
291.635 ms in total. The [separate CPU check](../worker-scaling-filtered-payload-checks/README.md)
verified 1,332 answers. Average CPU use fell from 84.6% to 84.5% on four
workers and from 68.5% to 68.3% on automatic ten.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.744859 | 4.739865 | 5.148153 | 5.146554 |
| Direct Vortex | 8.127037 | 8.155713 | 8.647628 | 8.681109 |
| ORC | 6.779138 | 6.614432 | 7.167885 | 7.004904 |
| Arrow IPC | 4.291591 | 4.125995 | 4.680645 | 4.520109 |

Revision `b5cd7c99cc5e06fe71ed426350128ef526ef62d3` compared with
[Referenced labels](../shared-referenced-labels/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

If a native leaf proves every value readable, dropping positions cannot
introduce an invalid value. The validator checks the extents of the view,
mask and selection first. For a resident integer, boolean, binary or
validated text leaf, it can then reuse that proof. Keys still undergo the
ordinary ordering and NULL checks. A missing parent, an unresolved
dictionary, unchecked text, a float or an unproved multi-chunk span keeps
the existing ordered checks. The proof does not release the source owner.

Streaming and blocking controls each selected nine rows from 4,103
positions. Additional tests covered late invalid indices, cancellation,
ownership and release. A clustered and scattered selection fixture
used 32,771 rows, a hidden key and tied ranks at one and four workers.
Public SQL checked narrow and wide projections with and without a
filter at one, two and four workers on all four inputs. All 48 text
payload answers matched, including the 9,752 qualifying rows checked
before pagination on each filtered call. A further 48 checks covered
numeric payloads.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Filtered rankings | 16 | 796.738 | 782.326 |
| Top-K with one payload column | 4 | 140.907 | 128.174 |
| Top-K over four columns | 4 | 175.937 | 154.645 |
| Top-K with 16 payload columns | 4 | 377.087 | 294.572 |
| Top-K with 32 payload columns | 4 | 652.976 | 485.006 |
| Ranked grouped sums | 4 | 176.386 | 178.263 |
| All Top-K | 36 | 2,320.030 | 2,022.986 |
| Point, hot and drilldown lookups | 20 | 676.387 | 670.176 |
| Wide range lookups | 16 | 401.179 | 399.851 |
| All lookups | 36 | 1,077.566 | 1,070.027 |
| Filters | 40 | 640.381 | 642.670 |
| Joins | 96 | 4,985.886 | 4,973.633 |
| Grouping | 100 | 3,645.217 | 3,631.533 |

The two ordering keys stayed fixed as the wide cases added payload
columns. Their 16 calls saved 284.510 ms of engine time. The 32-column
case alone saved 167.970 ms (25.7%), including 85.881 ms on ORC and
83.204 ms on IPC. The filtered rankings saved 14.412 ms (1.8%).
The first six rows make up Top-K. The two lookup subsets total 36 calls.
Direct Vortex took 28.676 ms longer across all families. The small
Parquet gain decides retention under the existing rule. A single pass
does not establish that all of these differences will repeat.
