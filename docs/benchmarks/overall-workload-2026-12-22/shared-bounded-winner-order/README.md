# Carry bounded order through native payload delivery

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop this trial.** All 444 answers matched. The 111 Parquet
workflows took 26.973 ms longer. The
[short-page build](../shared-short-page-cutoffs/README.md)
remains the reference. Each input was measured once.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.507986 | 4.529308 | 4.902397 | 4.929371 |
| Direct Vortex | 7.838324 | 7.914111 | 8.358767 | 8.432677 |
| ORC | 6.394191 | 6.410062 | 6.784705 | 6.795852 |
| Arrow IPC | 3.952632 | 3.931380 | 4.347306 | 4.317824 |

Revision `00b36b2aa3b6ba2c1819511530196d47bcefb3f5` compared with
[Short page cutoffs](../shared-short-page-cutoffs/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The trial kept the original value of an all-valid integer leading key
beside each retained position in the shared heap. Ties used the remaining
keys and then the stable source ordinal. Nullable and floating keys kept
the ordinary comparator. The heap was optional under memory pressure.

When a source admitted a ranked read, the trial carried the absolute row
interval as a native Vortex sequence. It read the winning rows in source
order, then used the original ranks to deliver their payloads. A changed
order cost two 16-bit positions per winner. Identity order needed no map.
The reader still had to prove that both phases used the same generation.
Independent consumers retained their own bounds and shared the replay.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Filtered ordering | 16 | 790.232 | 763.554 |
| Largest groups | 4 | 162.114 | 162.750 |
| One payload | 4 | 127.320 | 114.308 |
| Four payloads | 4 | 154.965 | 142.452 |
| Sixteen payloads | 4 | 295.498 | 284.814 |
| Thirty-two payloads | 4 | 481.970 | 468.409 |
| All Top-K | 36 | 2,012.099 | 1,936.287 |
| All queries | 444 | 22,693.133 | 22,784.861 |

The first six rows sum to the Top-K row. Top-K saved 75.812 ms of
engine time across the four inputs, including 6.685 ms on Parquet.
Other requests absorbed that gain. This pass does not establish why
time moved outside ordering.

A separate 133,201-row fixture checked eight SQL statements on each
input at one and four workers, first and repeat calls. The 128 answers
on each build matched an independent sort. Both Parquet and IPC ranked
every row and selected the same four late winners in the narrow limit
control. Other controls cover aliases and wildcards, variable-width
fields, mixed directions, nulls, offsets, filters and an empty prefix.
Native tests exercised partial reads, malformed losing values, duplicate
positions, multiple consumers, cancellation and memory return.
