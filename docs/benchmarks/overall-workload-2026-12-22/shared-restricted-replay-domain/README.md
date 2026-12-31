# Restrict replay to a shared key domain before retaining native batches

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 304.461 ms against G223. Engine time across the four inputs
rose by 1105.607 ms. G223 remains the four-input reference.
One observation per request cannot establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 4.118229 | 4.341663 | 4.646124 |
| Direct Vortex | 6.920638 | 7.263545 | 7.437812 | 7.909716 |
| ORC | 5.356318 | 5.453706 | 5.742514 | 5.972260 |
| Arrow IPC | 3.400636 | 3.890759 | 3.787801 | 4.392648 |

Revision `0fbcb6657740275790db307d9f5f40568359bb25` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

A sealed inner join can already lend its exact signed membership to
the grouped input. The retained parent still recorded the entire detail
source for its second scan. This trial applies that same necessary key
domain before replay retention only when both consumers need it.
Both consumers keep their own predicates, multiplicity and rounding.
No reader or public request changes are involved.

The shared recorder checks original intake first. It retains candidates
in encounter order in credited batches, skips empty pages and keeps the
ordinary batch for dense selections, unsupported payloads and insufficient
headroom. Only complete exact membership can justify excluding rows.
An unrestricted third consumer, an independent input, a provider callback,
a prefilled read or an unresolved selection keeps ordinary replay.
The admission lasts only for the current execution. Parallel publication
reconciles selected and excluded rows against each physical range.

### Independent controls

A native fixture kept 32 of 32,768 rows and restored duplicate dimension
matches on replay. An unrestricted third scan restored both full replays.
The smaller fixture reduced six replayed rows to three. Invalid hidden
payloads, empty domains, aliasing, one and four workers, cancellation,
retry and final lease release remained covered.

The parent and trial each answered 320 renamed requests on eight
populations, five consumer shapes, four inputs and one or four workers
with a 64 MiB grant. All matched independent integer enumeration, the
original output types and no-fallback checks. Across both AVG shapes,
84 calls replayed fewer rows. No call replayed more. All dense chunks,
the separate minimum comparison and the unrestricted third consumer
kept their original work. Direct readers without a recorder kept the
same number of delivered rows.

| Work on the 320 controls | Parent | Trial |
| --- | ---: | ---: |
| Source batch rows | 5,704,816 | 5,704,816 |
| Rows replayed | 5,945,520 | 3,966,724 |
| Replay buffer bytes copied | 96,509,040 | 55,782,612 |
| Rows delivered across scans | 13,958,726 | 10,001,134 |
| Largest native reservation peak, bytes | 16,168,985 | 16,169,113 |

Peak grants decreased on 47 controls, increased on 125 and tied on
148. The largest decrease was 3,975,837 bytes and the largest increase
was 150,176. These peaks include overlapping operators and reader
allocations. The counters do not isolate recorder-only live bytes.
The recorder can copy more than the original on an individual sparse
page if the original lent its full payload.

### Repeated source control

The separate 21-request control matched on all four inputs. For Q17
the three recorded sources each replayed 4,823 rows instead of 4,881,060.
Across the complete plan this changed delivered rows from 9,762,287
to 9,813. It added 192,920 copied value bytes per recorded source in
place of lending the entire input. The physical decode remained.
Direct Vortex had no recorder and delivered the same 9,762,287 rows.
For Q18, Q20 and Q21 these counters remained unchanged on every input.

| Q17 input | Decoded rows, both | Data bytes read, both | Prior peak, bytes | Trial peak, bytes |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4,881,227 | 57,648,188 | 249,829,062 | 149,543,808 |
| Direct Vortex | Unavailable | Unavailable | 124,567,467 | 124,558,866 |
| ORC | 5,047,060 | 36,569,512 | 218,912,311 | 119,021,625 |
| Arrow IPC | 5,047,060 | 200,556,960 | 205,460,267 | 121,567,554 |

These are session high-water marks when the request returned, not
attributable peak reductions for a single operator. The separate check
used the same sequence on each build. It contributes no time to the gate.

On the scored Parquet workload Q17 engine time fell by 13.944 ms.
The other 21 TPC-H requests rose by 60.171 ms and the other 89
rose by 128.962 ms. These are whole-query movements from one observation
per request. The complete 111-request decision clock rose by 304.461 ms.
Remove the runtime change and keep G223.

The 55 focused native tests passed. The native feature checks passed
2,052 tests with six ignored, the workspace passed 3,453 tests and the
CLI passed 66 focused tests. All 37 repository checks and the 59
installed checks passed. Each of the four input preflights passed.
CPU studies remain paused.

### Parquet workflow by disjoint request set

| Requests | Prior engine, ms | Trial engine, ms | Prior SQL through Arrow, ms | Trial SQL through Arrow, ms |
| --- | ---: | ---: | ---: | ---: |
| Q17 | 64.819 | 50.876 | 65.868 | 51.982 |
| Other TPC-H | 1442.147 | 1502.319 | 1519.029 | 1618.547 |
| Other 89 | 2436.073 | 2565.035 | 2756.765 | 2975.595 |
| All 111 | 3943.040 | 4118.229 | 4341.663 | 4646.124 |

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Repeated grouped detail | 4 | 342.881 | 318.921 |
| Other repeated consumers | 12 | 1,067.037 | 1,127.164 |
| Joined pricing | 24 | 2,688.093 | 2,754.889 |
| Two grouped star joins | 8 | 469.909 | 477.611 |
| Two fanout joins | 8 | 513.420 | 503.426 |
| Wide reads | 16 | 432.260 | 635.606 |
| Wide payloads | 12 | 918.025 | 979.553 |
| Joins | 96 | 3,970.637 | 4,076.115 |
| TPC-H | 88 | 7,420.179 | 7,709.391 |
| Grouping | 100 | 3,576.784 | 3,732.455 |
| Top-K | 36 | 1,995.550 | 2,107.530 |
| Lookups | 36 | 1,081.154 | 1,281.951 |
| Filters | 40 | 632.015 | 668.094 |
| Distinct | 20 | 245.647 | 247.693 |
| Sets | 8 | 184.040 | 184.903 |
| Windows | 4 | 82.367 | 82.501 |
| All queries | 444 | 19,620.632 | 20,726.239 |
