# Balance admitted worker claims by selected rows under the same grant

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop this trial.** All 444 answers matched. A skewed test file
had a smaller largest assignment, but the 111 Parquet workflows
took 61.041 ms longer. Keep the
[short-page build](../shared-short-page-cutoffs/README.md).

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.507986 | 4.563346 | 4.902397 | 4.963438 |
| Direct Vortex | 7.838324 | 7.884478 | 8.358767 | 8.409112 |
| ORC | 6.394191 | 6.471784 | 6.784705 | 6.863206 |
| Arrow IPC | 3.952632 | 3.934787 | 4.347306 | 4.325792 |

Revision `353fbf9aa64f2b64b69f803b75a73195b0dfc0fa` compared with
[Short page cutoffs](../shared-short-page-cutoffs/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

For an exact reduction with work left for idle lanes, the trial
used the physical lengths of the selected groups. It considered
the first assignments and the unstarted ranges separately. It
kept new boundaries only when the largest assignment shrank and
neither part grew. Equal lengths or unavailable evidence kept
the original plan. The number of summaries and the memory and
worker grants stayed fixed.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Wide scans | 16 | 881.621 | 887.417 |
| Filters | 40 | 636.318 | 638.695 |
| Grouping | 100 | 3,548.391 | 3,576.819 |
| Joins | 96 | 4,950.126 | 4,946.950 |
| Top-K | 36 | 2,012.099 | 2,004.778 |
| TPC-H | 88 | 9,052.932 | 9,207.840 |
| All queries | 444 | 22,693.133 | 22,854.394 |

TPC-H accounted for 154.908 ms of the 161.260 ms engine increase
across the four inputs. The table counts entire queries. It cannot
show how many queries chose different boundaries or assign their
elapsed differences to scheduling alone.

On a compressed IPC fixture with 154,001 rows, an empty group
and a final one-row group, two workers produced six partials.
The largest assignment fell from 60,000 to 40,000 rows. Each
group was read once and the result matched a serial scan.
A separate test held the first worker until a second worker
took the final unstarted range. Native checks covered ordering,
errors, cancellation and return of memory and worker credits.

Both builds matched 200 additional SQL results per build. Five
requests ran twice on all four inputs. The 437,936-row fixture
used one, two and four workers. The 1,313,806-row fixture used
two and four. For the full Parquet aggregate the first fixture
had one task per worker. The larger one produced six tasks at
two workers and nine at four. Each read all 11 nonempty groups
once. These checks establish that work could be claimed. They
do not measure worker utilization.
