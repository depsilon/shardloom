# Combine bounded blocks of exact decimal additions

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** The complete Parquet workflow fell by 295.032 ms
against ordered group boundaries. All 444 answers verified.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10.155747 | 9.862277 | 10.557342 | 10.262310 |
| Direct Vortex | 23.068742 | 17.925641 | 23.645733 | 18.441542 |
| ORC | 14.432233 | 14.139872 | 14.833468 | 14.521008 |
| Arrow IPC | 10.033250 | 9.252788 | 10.453779 | 9.645154 |

Revision `cf8e3499ae378b193065b3fe3dd9c6f9773c6eb9` compared with
[ordered group ranges](../ordered-group-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [shared decimal reducer](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_decimal_blocks.rs)
can accumulate four independent lanes for up to eight groups over 1,024
rows. The input precision bound, count and prior state must leave room for
every intermediate. When the proof fails, the existing sequential updates
still handle the suffix. This preserves wider restored totals, overflow
order, precision checks and null counts. Floating-point updates keep
their original order.

The 4,096-row fixture replaced 3,084 sequential contributions with 16
merges. Tests included all six physical widths, nullable values, late
errors, mixed state and cancellation. On the scored Parquet input Q01
moved from 580.53 to 471.61 engine ms. Q18 went from 224.76 to 229.49 ms.

The drop in direct Vortex engine time includes Q07, Q17 and Q18, all
slower in the previous observation. Do not assign their combined
movement to this reducer. The [ranking](timings.md#where-to-investigate-first)
puts selective joins and repeated inputs at 57.6% of the net gap on
109 comparable calls. These are whole requests and can share work.
