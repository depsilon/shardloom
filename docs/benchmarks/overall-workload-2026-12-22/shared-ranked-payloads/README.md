# Reuse shared bounded ranking and fetch only winning integer payloads from native scans

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `4c236503f`.** All 444 answers passed. The 111 Parquet
workflows fell by 22.537 ms. Direct Vortex fell by 705.318 ms.
The four inputs together took 28.164 s against 28.900 s for the parent.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.429024 | 5.407777 | 5.837340 | 5.814803 |
| Direct Vortex | 9.140384 | 8.438055 | 9.667719 | 8.962401 |
| ORC | 7.612712 | 7.592770 | 8.006584 | 7.983925 |
| Arrow IPC | 4.994501 | 5.007457 | 5.388029 | 5.402935 |

Revision `4c236503f49317e8c55d673d65afeb85b1975d85` compared with
[shared physical groups](../shared-physical-groups/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The shared ranked consumer carries absolute positions through the
bounded sort. A native file that can supply those positions reads the
integer order keys first and the remaining integer columns for the
winning positions, including any offset. It restores output order after
reading in file order. Restrict this to direct projections where the
reader can verify the generation, all fields and the memory grant.
Keep dense selections, unproved payload types and hidden checks on
the existing complete scan.

The [public-path controls](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_ranked_vortex_tests.rs)
check that ties, aliases, offsets and late null-order errors survive
selection. In a separate SQL control with 133,201 rows, the nine-field
input became two fields over all rows and seven over 118 positions.
At four workers the provider recorded 1,311,364 bytes against 1,980,420
and 168 segment requests against 153. Fewer delivered values do not
guarantee fewer requests.

The nine direct Vortex Top-K workflows saved 460 ms. The
[separate worker check](../worker-scaling-ranked-payloads/README.md)
verified all 1,332 answers and found lower CPU cost and elapsed time
for this family at all three settings. Changes on other inputs and
unrelated operators may reflect run variation.
