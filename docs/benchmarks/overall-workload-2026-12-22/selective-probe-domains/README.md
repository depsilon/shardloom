# Reduce nested join work with exact probe membership

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers matched. The complete Parquet
workflow improved by 299.560 ms. All four engine totals fell.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 8.612176 | 8.318309 | 9.008318 | 8.708758 |
| Direct Vortex | 14.509971 | 13.910539 | 15.018376 | 14.412661 |
| ORC | 12.963737 | 12.744874 | 13.341637 | 13.127455 |
| Arrow IPC | 8.049915 | 7.809311 | 8.422512 | 8.186509 |

Revision `8f62a7feb0811310cad8d3b91a49246cf4c74dd8` compared with
[shared group domains](../shared-group-domains/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [shared join planner](../../../../shardloom-vortex/src/local_primitive_relational_probe_domain.rs)
can hold a small filtered input once and derive a set of signed keys.
When the next inner join exposes the same build column without changing
it, impossible matches can be removed before that join publishes rows.
The original join still decides multiplicity, order and NULL behavior.
An unproved payload keeps its selected-value checks.

| Q2 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 304.556 | 682.552 | 323.890 | 308.555 |
| Trial | 46.450 | 194.173 | 51.484 | 45.942 |

On the independent nested join, 616 selected keys restricted the next
join to 2,464 matches from 664,000. The Parquet build could take the
restriction earlier. The direct Vortex build still had to inspect all
664,000 rows. This demonstrates reduced join output, without implying
that all sources skipped the same reads. Separate controls cover unknown
bounds, nullable and duplicate keys, invalid hidden text, projected keys,
outer joins, cancellation and replay ownership. The scored build excluded
the diagnostic counters.
