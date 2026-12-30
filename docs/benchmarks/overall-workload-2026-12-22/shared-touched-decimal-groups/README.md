# Accumulate exact decimal partials for touched groups

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 55.501 ms against G223. Engine time across all four inputs
rose by 146.871 ms. G223 remains the four-input reference. This is one
observation per request. It does not establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 3.994989 | 4.341663 | 4.397163 |
| Direct Vortex | 6.920638 | 6.881152 | 7.437812 | 7.410089 |
| ORC | 5.356318 | 5.408533 | 5.742514 | 5.802310 |
| Arrow IPC | 3.400636 | 3.482829 | 3.787801 | 3.880711 |

Revision `29c3a6129a29b5c189ed9a21c56ce962fd918241` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

The existing reducer processes inputs of at least 128 aligned rows
in blocks of up to 1,024. G226 kept the four-lane reducer for at most
eight accumulated groups. For larger domains, it tried 16 fixed stack
slots holding the full group ordinal, a count and an exact sum. Each
new occupant had to prove that all prefixes fit the current total.
A collision committed the old occupant before admitting the new one.
A declined coefficient resumed the checked reducer at that value.
No group table, range, worker or reader changed. The extra work was a
slot lookup and, for each new occupant, a bound check and final merge.

### Untimed controls

An already populated 4,096-group table received another 4,096 rows.
Each nonempty case had 3,855 live values. The reference made one
sequential addition per live value. The trial made no sequential
additions in these full blocks. Counts exclude the initial population.

| New rows | Reference additions | Trial partial merges |
| --- | ---: | ---: |
| Consecutive runs of four | 3,855 | 1,024 |
| Four returning ordinals | 3,855 | 16 |
| Nine fresh ordinals per block | 3,855 | 36 |
| Shuffled unique keys | 3,855 | 3,855 |
| All NULL | 0 | 0 |

Shuffled unique keys cannot save an update. On a separate ordered scan
of 294,957 rows, the one-worker observation changed from 268,140
checked additions to 89,541 merges and 39 checked tail additions.
The two- and four-worker answers agreed. Thread-local observations
do not count other workers. Tests also covered physical widths from
8 to 256 bits, invalid NULL payloads, repeated selected coordinates,
count overflow before a later precision violation, exact cancellation,
wide totals, a partial tail and cancellation before mutation.

Separate debug counters on independently generated data recorded the
rows reaching the reducer with more than eight groups. All four answers
matched. These counts establish reach on the generated inputs only.
No extra counters ran in the decision build.

| Query | Rows reaching the reducer | Largest group table observed |
| --- | ---: | ---: |
| Q03 | 25,298 | 684 |
| Q09 | 261,393 | 175 |
| Q10 | 93,253 | 2,103 |
| Q18 | 4,881,396 | 305,778 |

All 64 independent checks matched the exact integer oracle and the
reference across the four readers at one and four workers. The cases
varied order, clustering, NULL density and presence of qualifying
groups. The 16-group input was entirely NULL. The largest input used
2 GiB. All others used 64 MiB. Each column below is the maximum
observed native reservation for eight checks, in bytes. This is not
process RSS or a prediction of memory at other cardinalities.

| Groups | Reference peak | Trial peak |
| ---: | ---: | ---: |
| 1 | 3,197,772 | 3,197,772 |
| 8 | 3,190,314 | 3,190,314 |
| 9 | 3,809,712 | 3,809,712 |
| 16 | 2,021,630 | 2,021,630 |
| 175 | 2,099,859 | 2,099,859 |
| 1,000 | 2,300,872 | 2,300,872 |
| 31,000 | 28,238,533 | 28,442,898 |
| 1,200,000 | 795,506,870 | 795,506,870 |

Across Q03, Q09, Q10 and Q18 on all inputs, engine time fell by 70.396 ms.
Engine time for the remaining 428 observations rose by 217.267 ms. These are complete
requests. Neither difference isolates the contribution of the reducer.

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Grouped decimal probes | 16 | 1,961.469 | 1,891.073 |
| Grouped order values | 4 | 458.399 | 437.930 |
| Cross-table profit | 4 | 612.040 | 603.881 |
| Customer grouping | 4 | 432.434 | 435.324 |
| Repeated grouped input | 4 | 458.595 | 413.939 |
| Dense grouped totals | 4 | 806.619 | 820.338 |
| Seven bucket groups | 28 | 933.231 | 945.714 |
| Two-key controls | 32 | 1,449.929 | 1,470.134 |
| Joins | 96 | 3,970.637 | 4,018.032 |
| TPC-H | 88 | 7,420.179 | 7,395.984 |
| Grouping | 100 | 3,576.784 | 3,621.781 |
| Top-K | 36 | 1,995.550 | 2,021.806 |
| Lookups | 36 | 1,081.154 | 1,106.774 |
| Wide scans | 16 | 432.260 | 446.478 |
| Filters | 40 | 632.015 | 638.819 |
| Distinct | 20 | 245.647 | 249.165 |
| Sets | 8 | 184.040 | 185.557 |
| Windows | 4 | 82.367 | 83.106 |
| All queries | 444 | 19,620.632 | 19,767.503 |
