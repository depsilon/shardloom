# Compose complete sealed dimensions across independent joins

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 367.062 ms against G223. Engine time across the four inputs
rose by 1674.654 ms. G223 remains the four-input reference.
One observation per request cannot establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 4.156943 | 4.341663 | 4.708725 |
| Direct Vortex | 6.920638 | 7.424378 | 7.437812 | 8.099503 |
| ORC | 5.356318 | 5.522530 | 5.742514 | 6.064389 |
| Arrow IPC | 3.400636 | 4.191436 | 3.787801 | 4.734400 |

Revision `6a2ad2497f73393ae74c4cd244c262907fb23859` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

An earlier sealed inner join can identify a later dimension without
repeating the lookup for each fact. The trial bound the intermediate
foreign key through the actual projections. It admitted only a unique
inner build with an exact, complete map to the destination. Small signed
keys used the original hash index with exact collision checks. An
independent intervening equality could use its existing integer directory.
The result used the ordinary join output builder once.

One worker could claim a map after earlier probe pages reached the
reuse threshold. Its credited positions stayed with those exact build
owners. Missing or NULL foreign keys, duplicate builds, changes of
type, residual predicates, retained foreign keys and insufficient
grants kept the ordinary operators. A miss in the independent join
returned the page to that operator before publishing any row. The
selected input checks still ran in declared order. A position-based
reduction kept its own coordinate system even on a late decline.

### What changed on independent controls

A separate diagnostic build counted probes and physically bypassed
projections on independent data. The first version required i64 throughout
and missed the i32 foreign keys. The revised version admitted exact
signed widths with the same checked equality. Removed counters were
absent from the timing build.

| Shape | First build rows | Ordinary later probes | Mapped matches | Prior projection cells avoided |
| --- | ---: | ---: | ---: | ---: |
| Q05 | 1,669 | 5,813 | 4,483 | 13,449 |
| Q07 | 669 | 9,589 | 0 | 0 |
| Q09 | 8,300 | 261,393 | 251,801 | 3,021,612 |

The two productive maps supplied 2.69 and 30.34 matches per constructed
entry. Q07 attempted preparation and produced no composed output.
Q08 and Q10 made no map. The sparse Q08 path kept the complete
denominator. The five answers matched. Cell counts use the actual
skipped projection widths of three and twelve. They do not measure
bytes read, elapsed cost or the cost of declined pages.

All 320 renamed calls matched an independent join enumeration and
the retained build. Eight layouts of 23,455 detail rows varied key
density, NULLs, repeated values, missing dimension and bridge keys,
skew and duplicates. Five shapes included a retained foreign key, an
outer join and a residual. Each ran with one and four workers on the
four inputs under 64 MiB. Peak native reservations decreased on 62
calls, increased on 85 and stayed equal on 173. Both maxima were
4,772,019 bytes and the largest increase was 132,338 bytes.
The prior 192 chain controls matched answers, validated cells,
match counts and aggregate rows with a peak of 9,764,153 bytes on
each build. These peaks cover all live grants observed during a call.
They do not isolate the map.

Checks covered cancellation, first-error parity for invalid hidden
floats, nonmatching invalid rows, out-of-order physical positions,
overlap of reservations, denial and release. Formatting, reader,
release and workspace Clippy, 2,054 native tests (six ignored), 66
focused CLI tests, 3,453 workspace tests, 37 repository checks,
94 harness tests and 59 installed public-surface tests passed.
CPU studies remain paused.

### Decision

Q09 fell from 132.054 to 129.628 ms of Parquet engine time. The other
four joined requests all rose. The five together rose by 12.169 ms.
The other 89 non-TPC-H requests rose by 120.606 ms, including wide
scans with no eligible join. One observation cannot attribute those
movements to composition. The full Parquet workflow rose by
367.062 ms. Remove this trial and keep G223.

### Parquet workflow by disjoint request set

| Requests | Prior engine, ms | Trial engine, ms | Prior SQL through Arrow, ms | Trial SQL through Arrow, ms |
| --- | ---: | ---: | ---: | ---: |
| Q05, Q07, Q08, Q09, Q10 | 467.983 | 480.152 | 474.880 | 497.142 |
| Other TPC-H | 1038.984 | 1120.112 | 1110.017 | 1233.733 |
| Other 89 | 2436.073 | 2556.679 | 2756.765 | 2977.850 |
| All 111 | 3943.040 | 4156.943 | 4341.663 | 4708.725 |

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Dimension joins | 20 | 2,229.694 | 2,313.151 |
| Direct positions | 4 | 445.195 | 454.028 |
| Independent bridge | 8 | 971.535 | 1,005.130 |
| Sparse controls | 8 | 812.963 | 853.993 |
| Two grouped star joins | 8 | 469.909 | 475.516 |
| Two fanout joins | 8 | 513.420 | 496.694 |
| Wide reads | 16 | 432.260 | 624.613 |
| Wide payloads | 12 | 918.025 | 981.631 |
| Joins | 96 | 3,970.637 | 4,052.692 |
| TPC-H | 88 | 7,420.179 | 8,227.937 |
| Grouping | 100 | 3,576.784 | 3,759.907 |
| Top-K | 36 | 1,995.550 | 2,112.250 |
| Lookups | 36 | 1,081.154 | 1,324.026 |
| Filters | 40 | 632.015 | 678.907 |
| Distinct | 20 | 245.647 | 246.961 |
| Sets | 8 | 184.040 | 185.081 |
| Windows | 4 | 82.367 | 82.913 |
| All queries | 444 | 19,620.632 | 21,295.286 |
