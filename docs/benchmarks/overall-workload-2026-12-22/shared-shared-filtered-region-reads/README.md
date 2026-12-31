# Share validated source selections across row groups and stripes

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers matched. ORC lookups saved 23.022 ms
in the engine, but total ORC engine time rose by 58.930 ms. The
Parquet workflow rose by 27.484 ms. Direct Vortex accounted for
174.344 ms of the combined engine increase. This single observation
does not establish why that change occurred. Keep the carried group
keys build.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.199605 | 4.217054 | 4.589339 | 4.616823 |
| Direct Vortex | 6.927321 | 7.101664 | 7.443483 | 7.621553 |
| ORC | 5.617440 | 5.676370 | 6.006161 | 6.065135 |
| Arrow IPC | 3.630572 | 3.637201 | 4.024708 | 4.030064 |

Revision `26b70b2505b43e1d714d222ef3bac389c8d74f21` compared with
[Carried group keys](../shared-carried-group-keys/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The shared planner let a reader with exact region boundaries supply
filter positions before reading the rest of a projection. Parquet
and ORC used the same filter plan, position cursor, validation rules
and accounting. Each reader mapped positions to its own storage.
A reader that could not afford the retained keys kept the ordinary
scan. Broad or fragmented selections could continue in batches.

| ORC control, 133,201 rows | Prior payload rows | Trial payload rows | Prior bytes | Trial bytes |
| --- | ---: | ---: | ---: | ---: |
| Clustered keys | 133,201 | 191 | 1,145,591 | 1,146,081 |
| Contiguous run | 133,201 | 1,029 | 2,056,855 | 2,057,345 |
| Scattered keys | 133,201 | 133,201 | 442,157 | 442,647 |

The trial read all 133,201 keys in each case. Fewer decoded payload
rows did not translate to fewer bytes on these stripes. The table
uses the first call with four workers. Both builds passed all 192
checks across four inputs, one and four workers, fresh and repeated
calls. The ordinary scan accounts for all rows in its single pass.

- All 128 independent decimal group results matched. The old input
  count check flagged 11 ORC cases. An independent membership check
  confirmed exactly 222 fewer nonmatching rows crossed the reader
  boundary. All other counts matched the original observations.
- Reader tests cover a late invalid value, empty and fragmented
  selections, stripe and batch boundaries, broad predicates and the
  return to a single reader under a smaller grant. The first 1 MiB
  fixture could not admit its ordinary reader. An 8 MiB control
  exercised the intended decline against 64 MiB on the same input.
  The decision budgets stayed fixed.
- The 39 checks included formatting, workspace tests and Clippy,
  1,988 native tests with six ignored, 67 CLI tests, 50 public
  checks and 25 further provider and join checks. A storage guard
  stopped an earlier CLI check. It passed after removing superseded
  build outputs. No CPU study ran.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Point and hot lookups | 20 | 682.116 | 678.609 |
| Wide lookups | 16 | 396.535 | 378.587 |
| Chained date and decimal grouping | 4 | 437.412 | 453.904 |
| Other grouped join chains | 12 | 1,523.924 | 1,535.044 |
| Two grouped star joins | 8 | 990.571 | 1,003.761 |
| Two fanout joins | 8 | 539.168 | 523.293 |
| Wide integer Top-K | 12 | 913.766 | 926.850 |
| Joins | 96 | 4,437.406 | 4,496.548 |
| TPC-H | 88 | 7,736.755 | 7,864.338 |
| Grouping | 100 | 3,561.469 | 3,613.090 |
| Top-K | 36 | 1,984.853 | 2,007.560 |
| Lookups | 36 | 1,078.651 | 1,057.196 |
| Wide scans | 16 | 426.113 | 428.339 |
| Filters | 40 | 637.823 | 645.871 |
| Distinct | 20 | 244.503 | 249.096 |
| Sets | 8 | 184.414 | 186.517 |
| Windows | 4 | 82.950 | 83.736 |
| All queries | 444 | 20,374.937 | 20,632.290 |

The query subsets overlap the family rows. The total counts each
of the 111 statements once per input.
