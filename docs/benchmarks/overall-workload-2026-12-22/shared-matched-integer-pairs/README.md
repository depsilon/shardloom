# Keep exact integer pair assignments across validated join frames

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain.** All 444 answers matched. The Parquet workflow improved by
2.555 ms on 111 calls. Across the four inputs, the two grouped star
joins saved 227.323 ms of engine time. All four formats improved on
those joins. Across all queries the engine saved 72.126 ms. Direct
Vortex took 29.435 ms longer overall. One pass cannot establish a
repeatable advantage at this margin.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.199605 | 4.191155 | 4.589339 | 4.586783 |
| Direct Vortex | 6.927321 | 6.956755 | 7.443483 | 7.477114 |
| ORC | 5.617440 | 5.576431 | 6.006161 | 5.969865 |
| Arrow IPC | 3.630572 | 3.578471 | 4.024708 | 3.971724 |

Revision `cfa63f0eb807b8578a9690f323c2e371e5c09054` compared with
[Carried group keys](../shared-carried-group-keys/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A validated match frame may lend the next frame two integer ranges
and the exact group ordinals already published by the group index.
Only the owning group state keeps those ordinals. Each new frame
binds its own values, validity and positions. NULL has a separate
slot. Missing keys still use the original index, which decides
first occurrence and creates groups. When a sample stops representing
the input, or the memory grant tightens, the group state relinquishes
the directory. The [earlier trial](../shared-matched-groups/README.md)
walked keys before the ordinary group update. This one learns from
the update itself.

- On 4,106 rows in two frames, exact index lookups fell from 40 to
  24 and directory hits rose from 4,066 to 4,082. New reservations
  covered 16 slots instead of 32. Tests used signed and unsigned
  endpoints, missing keys, late outliers and repeated NULLs. Changing
  both input owners and reordering the next 4,099 rows reused every
  assignment. A displaced range recovered with new groups. Pressure
  and cancellation returned the optional credit.
- Both builds passed 48 independent grouped joins on all four inputs
  with one and four workers under 64 MiB. The fixture had 131,069
  probe rows, duplicate build keys, misses, reordered inputs, NULLs
  and changes of key range. Answers, match counts, validation counts
  and aggregate row counts matched. The maximum reported native
  reservation was 21,667,041 bytes on each build.
- The 188 focused tests and all 39 validation stages passed, including
  1,944 native tests with six ignored, 66 runtime tests, workspace
  tests and Clippy, 50 public tests and 25 additional checks. The
  checks included all five interfaces. CPU studies stayed paused.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Two grouped star joins | 8 | 990.571 | 763.248 |
| Other grouped dimension joins | 8 | 394.357 | 405.523 |
| Two fanout joins | 8 | 539.168 | 542.798 |
| Grouped join chains | 16 | 1,961.336 | 1,958.757 |
| Chained date and decimal grouping | 4 | 437.412 | 434.403 |
| Other grouped join chains | 12 | 1,523.924 | 1,524.354 |
| Wide integer Top-K | 12 | 913.766 | 928.527 |
| Joins | 96 | 4,437.406 | 4,260.310 |
| TPC-H | 88 | 7,736.755 | 7,746.341 |
| Grouping | 100 | 3,561.469 | 3,596.889 |
| Top-K | 36 | 1,984.853 | 2,011.102 |
| Lookups | 36 | 1,078.651 | 1,090.248 |
| Wide scans | 16 | 426.113 | 446.565 |
| Filters | 40 | 637.823 | 636.857 |
| Distinct | 20 | 244.503 | 246.033 |
| Sets | 8 | 184.414 | 185.606 |
| Windows | 4 | 82.950 | 82.861 |
| All queries | 444 | 20,374.937 | 20,302.811 |

The rows above include overlapping subsets of whole queries. The two
star joins saved 48.767 ms on Parquet, 64.152 ms on direct Vortex,
65.036 ms on ORC and 49.368 ms on Arrow IPC. Other grouped dimension
joins and wide scans took longer in aggregate. The run does not
isolate the cause of unrelated changes.
