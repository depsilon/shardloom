# Apply bound temporal comparisons at the shared scan

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain.** All 444 answers matched. Parquet SQL through Arrow fell
by 275.143 ms. Engine totals fell on all four inputs. The 88 TPC-H
executions accounted for a 1,246.154 ms reduction across inputs, more
than the net 1,208.567 ms reduction. One observation per call cannot
establish a stable percentage.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.506898 | 4.230018 | 4.905698 | 4.630555 |
| Direct Vortex | 7.580729 | 7.121563 | 8.103209 | 7.648125 |
| ORC | 6.375782 | 6.141984 | 6.765388 | 6.528301 |
| Arrow IPC | 3.890062 | 3.651340 | 4.285357 | 4.040052 |

Revision `118acf30f240fd1103205b7a3ac5a657d9e1f804` compared with
[Shared integer match domains](../shared-integer-match-domains/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Previously, binding a date literal proved its logical type but could
lose that proof before the shared scan. Every row then reached a
later filter. The scan now requires matching logical types, including
unit, timezone and the exact source field through projections. It
rebuilds a typed literal from signed storage only when every value of
that storage is admissible. Date64 and time of day retain their value
checks. An untyped request cannot supply this proof.

- A direct Vortex regression fixture delivered seven rows on the parent
  for a comparison selecting two. Tests cover six comparisons, NULLs,
  negative epoch days, both signed limits, aliases, a typed timestamp
  range, mixed conjunctions, and errors in the last row.
- On nine independent Vortex queries whose scan contracts changed,
  rows delivered across all scans fell from 47,499,870 to 24,111,089.
  On Q14 the corresponding counts were 5,047,060 and 227,938. These are
  counts at the consumer boundary. They do not measure bytes or decoding.
- On Parquet and ORC, correct answers survived damage to proven
  excluded groups. Missing bounds kept all three regions. With 8,201
  Parquet date keys and no statistics, payload rows were 5 for the
  sparse case and 8,201 for the dense case. No hidden validation was
  removed. IPC retains ordinary physical access.
- The ORC provider used default zeroes for absent date extrema.
  A failing control reproduced that ambiguity. It now requires a
  present ordered pair. The provider passed 211 tests and lint, with
  the vendor hashes and Python license inventory checked.
- The native profile passed 1,875 checks and skipped six ignored tests.
  The CLI profile passed 65. Independent signed joins preserved all 32
  outputs and their contribution counts. The release build and installed
  entry points passed alongside the workspace and static checks. CPU
  measurement remains paused.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Date comparison queries | 48 | 5,826.067 | 4,565.937 |
| Two grouped star joins | 8 | 999.856 | 994.868 |
| Two fanout joins | 8 | 543.441 | 541.445 |
| Wide integer Top-K | 12 | 920.227 | 925.415 |
| Joins | 96 | 4,468.684 | 4,477.531 |
| TPC-H | 88 | 9,170.686 | 7,924.532 |
| Grouping | 100 | 3,585.872 | 3,603.956 |
| Top-K | 36 | 1,993.172 | 2,004.038 |
| Lookups | 36 | 1,099.688 | 1,096.156 |
| Wide scans | 16 | 880.089 | 884.055 |
| Filters | 40 | 639.990 | 639.199 |
| Distinct | 20 | 246.275 | 246.701 |
| Sets | 8 | 185.112 | 186.492 |
| Windows | 4 | 83.903 | 82.245 |
| All queries | 444 | 22,353.472 | 21,144.905 |

The first four subsets overlap the family rows. The date subset contains
Q01, Q03–08, Q10, Q12, Q14, Q15 and Q20, including queries where no
date predicate moved. The largest individual increase on Vortex was
Q19, up 25.1 ms. ORC Q09 rose 11.9 ms and IPC wide Top-32 rose
5.3 ms. The complete per-call values remain in the linked CSV. No
new timing was collected to explain those changes.
