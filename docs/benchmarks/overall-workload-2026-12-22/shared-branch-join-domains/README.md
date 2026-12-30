# Narrow mixed join branches with complete equality domains

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain.** All 444 answers matched. The 111 Parquet workflows saved
96.021 ms. Across the four inputs the engine saved 250.248 ms.
A join with mixed membership and range conditions accounted for
196.000 ms of the engine difference.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.180687 | 4.082498 | 4.581720 | 4.485699 |
| Direct Vortex | 6.997642 | 6.992678 | 7.516557 | 7.511340 |
| ORC | 5.631907 | 5.553704 | 6.019604 | 5.943718 |
| Arrow IPC | 3.633436 | 3.564545 | 4.022518 | 3.957521 |

Revision `f8253324dadd8930e11dc2b0a985ce4742342757` compared with
[Exact duplicate join contributions](../shared-duplicate-join-contributions/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

An inner join can reject an input row when no branch of its
predicate accepts that row. The binder now derives a small set of
necessary values even if the other input has only range tests.
Every branch must constrain the same typed column. Nested alternatives
on that column contribute their complete set of literal values.
An incomplete set supplies no restriction. The full predicate still
decides each pair, including correlations between the two sides.

The rule uses existing source validation and projection proofs.
It admits up to four domains with at most sixteen values each.
It cannot cross an unsafe expression or remove unmatched outer rows.

- On a separate mixed-range join, indexed keys fell from 166,000 to
  5,880 and delivered rows from 340,578 to 180,458 on Parquet, ORC
  and Arrow IPC. Direct Vortex kept all 166,000 keys. Its text fields
  lacked the prerequisite validation proof. The largest reported
  native reservation across those executions fell from 369,176,502
  to 368,694,532 bytes. Individual reservations moved in both directions.
- The parent and candidate agreed on 192 independent joins each
  with one and four workers under 64 MiB. The inputs varied ordering,
  skew, duplicates, missing values and NULLs. Across 24 single-value
  cases, 523,512 indexed keys fell to 159,570. For lists the same
  total fell to 175,644. Incomplete and nullable controls and all 96
  left joins retained the original key counts. Peak native reservations
  were 7,455,433 bytes on both builds.
- The public regression covers branch correlation and region pruning.
  All 43 validation stages passed, including workspace tests and
  Clippy, 1,963 native tests with six ignored, 66 runtime tests,
  50 public tests across five interfaces and 25 additional checks.
  CPU studies stayed paused.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Mixed range and membership joins | 4 | 642.194 | 446.195 |
| Paired text alternatives | 4 | 364.897 | 366.118 |
| Other multi-input reductions | 32 | 3,585.768 | 3,576.114 |
| Two fanout joins | 8 | 506.965 | 502.081 |
| Two grouped star joins | 8 | 779.010 | 771.557 |
| Other grouped dimension joins | 8 | 407.185 | 399.648 |
| Chained date and decimal grouping | 4 | 442.153 | 448.385 |
| Other grouped join chains | 12 | 1,543.741 | 1,534.949 |
| Wide integer Top-K | 12 | 927.006 | 924.483 |
| Joins | 96 | 4,331.980 | 4,295.717 |
| TPC-H | 88 | 7,815.254 | 7,624.380 |
| Grouping | 100 | 3,601.813 | 3,592.905 |
| Top-K | 36 | 2,011.874 | 2,000.765 |
| Lookups | 36 | 1,093.488 | 1,098.144 |
| Wide scans | 16 | 435.069 | 429.433 |
| Filters | 40 | 637.739 | 636.756 |
| Distinct | 20 | 247.892 | 245.790 |
| Sets | 8 | 184.913 | 186.920 |
| Windows | 4 | 83.650 | 82.614 |
| All queries | 444 | 20,443.673 | 20,193.425 |

Subsets overlap. On the mixed-range join, Parquet fell from 133.1
to 58.6 ms, ORC from 190.7 to 138.5 ms and IPC from 123.0 to
57.5 ms. Direct Vortex moved from 195.4 to 191.6 ms with unchanged
key counts. The change does not explain timing differences where
the proof declined. One pass cannot establish repeatability.
