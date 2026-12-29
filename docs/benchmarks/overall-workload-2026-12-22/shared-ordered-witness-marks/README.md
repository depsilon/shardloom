# Share filtered join builds and combine ordered membership from worker bitmaps

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the shared join changes.** All 444 answers passed. The
111 Parquet workflows saved 42.446 ms. Across four inputs engine time
fell 247.356 ms, including 174.605 ms on TPC-H. The last
[worker study before the pause](../worker-scaling-ordered-witness-marks/README.md)
ran on the same build.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.615198 | 4.581885 | 5.025452 | 4.983006 |
| Direct Vortex | 8.058929 | 7.868755 | 8.584940 | 8.391304 |
| ORC | 6.509005 | 6.496327 | 6.900144 | 6.889520 |
| Arrow IPC | 4.008637 | 3.997446 | 4.401705 | 4.392104 |

Revision `6e9bdd5b681ce7c281183d0e0e93a000da18af7b` compared with
[Bound decimal arithmetic](../shared-bound-decimal-arithmetic/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A filtered semi or anti join needs to know which keys survived.
When signed keys and a safe filter column came from a native scan,
the engine could request full retained records for a build that
consumes only membership. The worker path declined those records.
It now uses the same safe storage rule as the other join stages
and admits partial builds where no retained payload is required.
A restricted time or unchecked payload still needs its own proof.

In a separate test, a five-row probe against 65,536 build rows with
repeated keys and nullable Date32 comparisons used a single worker
before this change with four requested. It now uses four. One and
four workers return identical results in the same order.

For ordered, gapped signed keys, each worker records positions in a
bitmap after local duplicate handling. The final index joins the
maps in range order. It checks the direction and every boundary,
including the same key on either side, before publishing the ranks.
Counts, first matches and extrema still come from the exact records.
A separate test with 65,536 rows verified 21,846 distinct keys.
Unordered, sparse or memory-constrained inputs keep the exact index.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| All TPC-H queries | 88 | 9,482.230 | 9,307.625 |
| Q04 | 4 | 308.037 | 220.363 |
| Q21 | 4 | 425.432 | 415.783 |
| Q13 | 4 | 187.941 | 187.872 |
| Q02, Q16 and Q22 | 12 | 523.291 | 523.213 |
| Lookups | 36 | 1,085.983 | 1,069.084 |
| All joins | 96 | 4,968.005 | 4,943.981 |
| All queries | 444 | 23,191.769 | 22,944.413 |

Q04 dropped from 144.302 to 65.876 ms on direct Vortex. Parquet,
ORC and IPC saved 3.231, 3.142 and 2.876 ms respectively. Q02, Q16
and Q22 together were almost unchanged. The trial combines admission
and merging. The measurements cannot separate their contributions.

The native tests cover ascending and descending ranges, empty and
all-NULL inputs, bit offsets, duplicates across workers, integer
limits, cancellation and insufficient memory. The 29 local checks
also include the workspace, the feature-gated suites, the installed
wheel, independent operator fixtures and all four preflights.
