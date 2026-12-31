# Share ordered payload positions and skip unneeded ORC integer runs

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop under the Parquet workflow rule.** All 444 answers matched.
ORC engine time fell by 248.342 ms. The four-input workflow fell by
156.696 ms, while the Parquet workflow rose by 18.738 ms. The prior
revision remains the reference. This single pass does not separate
run-to-run variation from small changes on the other readers.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.527859 | 4.548268 | 4.927960 | 4.946698 |
| Direct Vortex | 7.872518 | 7.870874 | 8.391149 | 8.391931 |
| ORC | 6.393968 | 6.145627 | 6.781786 | 6.532079 |
| Arrow IPC | 3.880295 | 3.953350 | 4.268083 | 4.341576 |

Revision `a3a9c72e51281557e1a58dd54cbd15e90b475343` compared with
[Checked decimal pages](../shared-checked-decimal-pages/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The existing ranking operator knows which payload rows won and their
source order. The trial kept one reserved list of positions through
the payload phase. The same selection and output checks served
Parquet and ORC. ORC accepted only disjoint integer projections on
bound physical roots with nullable fields and a sparse winning prefix.
A stripe total cannot justify reading an overlapping column again.
Required fields still need complete validation, including losing rows.

The ORC reader bound positions to one stripe at a time, skipped stripes
without winners and kept the full stripe grant. The provider consumed
whole unselected RLEv2 DIRECT runs through the same header and padded
length checks without unpacking each value. Partial runs still decoded
the retained suffix. This saves decode work. It does not imply that
the reader fetched fewer bytes within a projected stripe.

- On two files with 65,578 rows and ten stripes, the parent returned
  the expected answer without using ranked selection. The candidate
  read the keys and selected 14 payload rows in eight stripes. Repeated
  checks at one, four and eight workers covered late winners, ties,
  offset, NULLs and empty stripe selections. A missing required value
  outside the winners still failed.
- The provider test caught unpacking a wholly skipped run on the parent.
  Truncation, padding, partial runs and the following run were checked.
  The provider suite passed 212 tests. The licensed source inventory
  and packaged manifest were checked against the local patch.
- The public fixtures exercised both eligible readers and five entry
  points. The full run used the existing native resource limits and
  matched all answers. No new CPU measurements were taken.

| ORC projection | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: |
| 1 column | 28.3 | 28.0 |
| 4 columns | 51.3 | 35.3 |
| 16 columns | 145.5 | 74.9 |
| 32 columns | 269.4 | 125.8 |

The three wider rank queries accounted for 230.206 ms of the ORC
change. Filtered ranking did not show the same benefit. Parquet
join time rose by 41.167 ms and IPC engine time rose by 73.055 ms.
The first three subsets below overlap the Top-K family. Family totals
measure whole queries, including unrelated operators.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Wide integer Top-K | 12 | 926.545 | 700.328 |
| Narrow Top-K | 4 | 129.417 | 127.881 |
| Filtered Top-K | 16 | 786.699 | 787.949 |
| Top-K | 36 | 2,005.113 | 1,779.411 |
| Wide scans | 16 | 879.071 | 892.972 |
| Grouping | 100 | 3,612.102 | 3,600.319 |
| Joins | 96 | 4,971.651 | 5,050.848 |
| Filters | 40 | 638.465 | 638.647 |
| Lookups | 36 | 1,086.712 | 1,094.147 |
| Distinct | 20 | 247.734 | 247.929 |
| Windows | 4 | 84.514 | 83.910 |
| Sets | 8 | 186.116 | 185.758 |
| TPC-H | 88 | 8,963.162 | 8,944.177 |
| All queries | 444 | 22,674.641 | 22,518.118 |
