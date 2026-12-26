# Check a two-sided key before transferring join output

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop the change.** All 444 answers verified. Parquet improved across
the 22 TPC-H statements and worsened across all 111. SQL through Arrow
rose by 11.683 ms (0.12%) against the retained text build. Keep the
earlier build as the reference.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 9.158833 | 9.170433 | 9.552010 | 9.563692 |
| Direct Vortex | 16.115739 | 15.369173 | 16.625305 | 15.873986 |
| ORC | 13.447043 | 13.356127 | 13.830697 | 13.737662 |
| Arrow IPC | 8.608225 | 8.590065 | 8.984253 | 8.966478 |

Revision `2e0b0b89d8f63f98eb916e7909ec0731f7559802` compared with
[shared text alternatives](../shared-text-alternatives/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A later join can require an ordered pair of integer keys, one from
each side of an earlier inner join. The trial prepared the second
integer column from the sealed table and checked the ordinary composite
membership filter against the two row positions. Only negative tests
avoided the gather. Every surviving pair still went to exact equality.
A non-key payload needed safe storage, prior checked intake or a
complete decimal width proof. Only a sealed build with memory to spare
could take the selection.

| Q05 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 328.015 | 1,027.056 | 414.584 | 271.550 |
| Trial | 228.665 | 395.622 | 313.394 | 173.292 |

On the separate six-table fixture, both inputs produced 740,515 pairs.
The filter let 7,801 through on Parquet and 29,836 on direct Vortex.
The count of packed integer point reads on direct Vortex went from
740,508 to 29,834. These development counters are outside the timing
build. Tests covered both key orders, duplicates, matched NULLs, invalid
hidden decimals, memory denial, aliases and outer join refusal.

The full TPC-H engine total fell by 81.168 ms on Parquet and 639.450 ms
on direct Vortex. The five-way fanout case on the first Parquet profile
went from 150.75 to 201.10 ms, though its one join has no downstream
pair filter. Neither attribution nor repeatability follows from one
observation. Keep that case as a control on the next implementation.
