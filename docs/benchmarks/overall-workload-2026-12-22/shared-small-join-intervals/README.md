# Share proven integer intervals across small builds and later join probes

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `f8844cea2`.** All 444 answers passed. Across 111 Parquet
requests, SQL declaration through Arrow return fell by 96.906 ms.
The four-input total fell by 457.103 ms. Every input improved overall.
Larger joins regressed, so they remain a separate control for the
next change. The [CPU check](../worker-scaling-small-join-intervals/README.md)
verified all 1,332 answers. Both worker settings remain below 90%.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.959838 | 4.866686 | 5.368258 | 5.271353 |
| Direct Vortex | 8.275883 | 8.206519 | 8.803633 | 8.730538 |
| ORC | 7.140773 | 6.986564 | 7.534016 | 7.382570 |
| Arrow IPC | 4.598264 | 4.466985 | 4.997656 | 4.861999 |

Revision `f8844cea270769fd99519a5d559a5dce406f9f70` compared with
[Sampled group keys](../shared-sampled-group-keys/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A complete interval can identify a row without a per-key directory.
An ordered build proves the first value, last value, direction, row
count and every intervening step. When duplicate rows or NULLs require
the ordinary index, the engine can still prove an interval over first
occurrences. In that case a key maps to an entry, and the entry retains
all its original row positions. A gap or inversion defeats the proof.
The existing minimum size still applies to newly allocated filters,
runs and dense slot arrays.

A later probe can borrow a signed key from an earlier join. The source
checks the physical type as it accepts each segment. The probe shares
the selected positions and validity rules used by calculated measures.
A changed representation retains exact numeric comparisons.

The two-stage fixture kept two descending intervals without replay or
hashing. One and four workers agreed on the contributions of 16,382
final matches. A second fixture checked nine probes into an irregularly
segmented key, including one NULL and five matching probes. Every
duplicate appeared in order. Other fixtures cover one to 129 keys,
both signed endpoints, gaps, mixed physical types, cancellation and
release of memory reservations.

| Join subset across four inputs | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: |
| Two grouped star queries | 1,897.780 | 1,507.911 |
| Inner joins with 100 build rows | 416.028 | 269.817 |
| Five matches per key | 725.600 | 581.055 |
| 60 larger joins | 2,273.086 | 2,392.337 |
| All 96 standalone joins | 5,777.873 | 5,225.203 |

The larger controls cover `join_10k`, `inner_10000`, `inner_100000`,
`inner_1000000`, `inner_1m`, `left_10000` and `left_1000000`. They
took more engine time on all four inputs. These measurements cover
entire queries. They cannot attribute a regression to one instruction.
