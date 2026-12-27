# Combine signed existence checks while recording the shared input

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers matched. The complete Parquet
workflow improved by 68.236 ms. All four engine totals fell.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 7.580511 | 7.514381 | 7.976965 | 7.908729 |
| Direct Vortex | 13.094047 | 13.010394 | 13.602466 | 13.518414 |
| ORC | 11.523649 | 11.474111 | 11.908135 | 11.853620 |
| Arrow IPC | 7.086374 | 7.011963 | 7.467485 | 7.388293 |

Revision `6b8374c18c63d61216192deb989fc5f54d5ef2b8` compared with
[shared join reductions](../shared-join-reductions/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [ordinary join build](../../../../shardloom-vortex/src/local_primitive_relational_join_stage.rs)
can combine exact signed witnesses collected by the source workers.
A completed, unfiltered scan may publish the same immutable batches for
replay. Each worker holds the source buffers under reservation until
the caller checks completion and order. No partial read is published.
A proven ordered key sequence permits combining equality at its boundary.
An inversion uses the exact directory. A paired exclusion keeps its own
bounds and never removes a positive witness.

| Q21 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 169.733 | 330.939 | 162.350 | 156.798 |
| Trial | 127.169 | 268.933 | 135.494 | 118.112 |

The separate Parquet control recorded nine physical tasks, down from
thirteen. Both builds replayed 4,881,060 rows with zero replay buffer
bytes copied. Three ordered indexes covered 1,813,304 rows in both
runs. All 20 control answers matched for each input. The three-reference
fixture also exercised a reduced pool, cold and resident reads and an
uneven tail. Unit tests covered reversals, NULLs, signed endpoints and
duplicate keys straddling a boundary. Range counts do not measure CPU use.
