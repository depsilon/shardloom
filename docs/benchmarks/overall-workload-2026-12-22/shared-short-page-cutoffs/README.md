# Apply shared ordering bounds to short filtered pages before copying payloads

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers passed. The 111 Parquet
workflows improved by 11.919 ms. The four-input engine total fell
20.762 ms, with a 21.602 ms increase on IPC.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.514699 | 4.507986 | 4.914316 | 4.902397 |
| Direct Vortex | 7.861022 | 7.838324 | 8.382017 | 8.358767 |
| ORC | 6.407144 | 6.394191 | 6.798637 | 6.784705 |
| Arrow IPC | 3.931031 | 3.952632 | 4.324122 | 4.347306 |

Revision `6fe035e01f3bde23c9c4c48262100c7c45d049a1` compared with
[Boolean result words](../shared-boolean-result-words/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The shared bounded sort can now use the leading integer key of a
short page before copying its payload. This covers small filtered
batches that have not yet filled a worker's local prefix. Each new row
can contribute to the shared bound at most once. Every worker checks
the incoming payload and all ordering keys before excluding any row.
NULLs and ties stay eligible for the full stable comparison. If the
optional scratch space does not fit, the ordinary owned batch proceeds.

The separate ordered text fixture filtered 133,201 rows down to 9,752
and returned 115 after an offset of three. Each input validated all
9,752 selected rows. The table counts rows and bytes copied across
initial ownership and subsequent prefix compaction. A row can be
copied more than once.

| Input | Prior rows | Trial rows | Prior bytes | Trial bytes |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 852 | 704 | 47,444 | 39,139 |
| Direct Vortex | 840 | 693 | 46,861 | 38,259 |
| ORC | 10,980 | 781 | 605,779 | 44,567 |
| Arrow IPC | 6,525 | 504 | 359,101 | 27,999 |

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Point, hot and drilldown lookups | 20 | 672.753 | 685.943 |
| Wide lookups | 16 | 401.445 | 414.776 |
| All lookups | 36 | 1,074.197 | 1,100.719 |
| Filtered rankings | 16 | 789.502 | 790.232 |
| All Top-K | 36 | 2,003.150 | 2,012.099 |
| All filters | 40 | 637.231 | 636.318 |
| All queries | 444 | 22,713.895 | 22,693.133 |

Copy savings on the fixture did not establish a general ranking gain.
Filtered rankings took 0.730 ms longer across the four inputs and
lookups took 26.522 ms longer. The families above overlap.

All 102 focused tests, 1,770 selected native tests and 50 installed
surface checks passed. Six selected native tests were ignored. The
checks covered reverse completion order, stable ties, duplicate offers,
mandatory NULL ordering and a discarded decimal outside its precision.
The latter returned the same error as a full copy. The workspace and
per-input checks passed. CPU diagnostics remain paused.
