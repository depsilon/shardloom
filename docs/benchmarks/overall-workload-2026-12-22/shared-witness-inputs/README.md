# Admit owned join summaries from validated physical fields to shared worker ranges

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `f2d556c2b`.** All 444 answers passed. Parquet took
17.902 ms longer across 111 statements. The four inputs together
took 28.294 s against 28.164 s for the retained parent.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.407777 | 5.422098 | 5.814803 | 5.832706 |
| Direct Vortex | 8.438055 | 8.447355 | 8.962401 | 8.973037 |
| ORC | 7.592770 | 7.663132 | 7.983925 | 8.060728 |
| Arrow IPC | 5.007457 | 5.028984 | 5.402935 | 5.427731 |

Revision `f2d556c2b0380991ea0a7f93ce90369cc4916fc0` compared with
[shared ranked payloads](../shared-ranked-payloads/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The trial tested whether a signed membership build could borrow
additional physical fields during its worker callback. It retained
only the keys, using the same validated owners and memory budget.
The separate control used a small probe and a 65,539-row build with
a date column. It went from one worker to four. The tests covered
duplicate and null keys, the last row, semi and anti joins, counts,
credit return on failure and rejection of unsupported computed inputs.

On the large filtered example the public control returned 42,702
matches from 1,118,766 keys. Direct Vortex Q04 improved, but each
input took longer over all 111 scored workflows. The
[separate worker check](../worker-scaling-witness-inputs/README.md)
verified all 1,332 answers and showed higher process CPU cost on that
example at four and ten workers. Preserve the result and the previous
shared engine. Any new attempt should address total work as well as
worker eligibility.
