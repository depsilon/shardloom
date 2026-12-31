# Share validated integer domains across native join frames

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain.** All 444 answers matched. Parquet SQL through Arrow fell by
22.262 ms. Direct Vortex engine time fell by 291.789 ms, including
482.403 ms on the two grouped star joins. Direct Vortex TPC-H rose by
226.518 ms. This is a single observation. The ORC ranked payload
experiment is absent from both builds.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.527859 | 4.506898 | 4.927960 | 4.905698 |
| Direct Vortex | 7.872518 | 7.580729 | 8.391149 | 8.103209 |
| ORC | 6.393968 | 6.375782 | 6.781786 | 6.765388 |
| Arrow IPC | 3.880295 | 3.890062 | 4.268083 | 4.285357 |

Revision `c70ae92174d04756b9bfa2e90464066113614805` compared with
[Checked decimal pages](../shared-checked-decimal-pages/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Two earlier costs shared the same source owner. Each join frame could
select hidden integer values merely to prove them valid. Repeated
visits to a small integer dictionary also rebuilt values after the
join already had exact positions. A retained historical sample showed
selected values and validation on the same grouped join path. No
new CPU sampling was used.

The shared validator can now prove an unpatched integer page, including
a single frame of reference, its masks, slices and bounded chunk extents.
A join still checks the matched row coordinates. A complete build may
lend an integer owner at its original width after the existing reuse
threshold and memory check. For small integer dictionaries, the first
publication checks every live code and the resident values. A failed
proof keeps selected validation and cannot turn an unobserved invalid
code into a query error.

- On the parent, one fixture needed two hidden selections and another
  could not share the integer dictionary. The new tests check both
  outcomes, invalid unused and selected codes, NULLs, physical widths,
  ordered positions and the final grant release.
- A separate 360,131-row input used renamed relations, signed measures,
  missing keys, two build stages and unequal duplicate buckets. A second
  ordering changed skew and NULLs. All 32 answers, match counts, validated
  cell counts and rows aggregated agreed at one and four workers on all
  inputs under 256 MiB. The largest observed native grant was 41,948,922
  bytes on both builds. This is not a measure of process memory.
- In the original ordering the two-stage fixture recorded 719,848 match
  positions, 2,879,392 validated cells and 359,924 contributions to 133
  groups per input. The four-worker Vortex run used 44 direct batches,
  Parquet and IPC used 177 each and ORC used 352. Distinct page sizes
  still reached the same reduction.
- The three largest Vortex increases in the frozen run were Q14, Q15
  and Q17. The separate correctness inputs retained identical logical
  scan and join-work reports for these statements. Physical request
  counts varied. Both Q14 and Q15 still delivered 4,881,060 line items
  before applying their date range. That is an independent opportunity
  and does not explain the change in elapsed time.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Two grouped star joins | 8 | 1,481.730 | 999.856 |
| Two fanout joins | 8 | 570.142 | 543.441 |
| Wide integer Top-K | 12 | 926.545 | 920.227 |
| Joins | 96 | 4,971.651 | 4,468.684 |
| TPC-H | 88 | 8,963.162 | 9,170.686 |
| Grouping | 100 | 3,612.102 | 3,585.872 |
| Top-K | 36 | 2,005.113 | 1,993.172 |
| Lookups | 36 | 1,086.712 | 1,099.688 |
| Wide scans | 16 | 879.071 | 880.089 |
| Filters | 40 | 638.465 | 639.990 |
| Distinct | 20 | 247.734 | 246.275 |
| Sets | 8 | 186.116 | 185.112 |
| Windows | 4 | 84.514 | 83.903 |
| All queries | 444 | 22,674.641 | 22,353.472 |

The first three subsets overlap their family rows. All times include
the whole query. IPC rose by 9.767 ms. Lookups, wide scans and filters
also rose in the four-input totals. Vortex grouped star queries are now
close to Parquet and IPC on this sample. The complete inputs still
differ substantially.
