# Prepare retained join keys on shared workers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `b5f7ede9b`.** Across 111 Parquet statements, SQL through Arrow
fell by 225.803 ms (2.98%). The engine and SQL through Arrow totals
fell on all four inputs. All 444 answers passed.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 7.170469 | 6.962321 | 7.583848 | 7.358045 |
| Direct Vortex | 12.086752 | 11.698929 | 12.606677 | 12.212360 |
| ORC | 10.666986 | 10.183716 | 11.072793 | 10.570460 |
| Arrow IPC | 6.985565 | 6.610524 | 7.399493 | 7.001912 |

Revision `b5f7ede9bc7f0fb2c18131bc020e75a2b9359659` compared with
[shared worker grants](../shared-worker-grants/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The admitted workers prepare the retained side of an integer join and
check the order of each local range. The coordinator checks boundaries
in source order, including duplicates between ranges. A late NULL or
order reversal keeps all records available for exact hash lookup.
Both a join returning rows and a join feeding an aggregate use this
protocol. No parallel plan is selected by file extension or SQL text.

Independent Parquet controls for Q03, Q05 and Q10 moved from one
reported operator worker to four with unchanged runtime filter key
counts. The same three statements in the scored pass took a combined
718.8 ms in the Parquet engine on the parent and 551.7 ms here. In
direct Vortex the corresponding figures were 896.2 and 705.7 ms,
in ORC 975.7 and 639.9 ms, and in Arrow IPC 562.3 and 413.5 ms.
The operator count establishes participation. The
[prior scaling diagnostic](../worker-scaling/README.md) is a separate
measurement of CPU use and predates this build.

The installed regression fixture failed on the parent on all four
inputs and passed on the candidate across the five public surfaces.
Native tests also checked both key directions, repeated keys, late
NULLs, full outer unmatched rows, cancellation, retry and released
memory. An input that cannot lend independently owned batches still
uses its original ordered consumer.
