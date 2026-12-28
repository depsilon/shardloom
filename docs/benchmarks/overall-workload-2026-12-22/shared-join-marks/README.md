# Build a shared join index from membership and offsets recorded during order checks

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `2b28fd766`.** All 444 answers passed. Parquet improved
by 5.745 ms over 111 requests. The four inputs together took 28.377 s
against 28.164 s. The maintainer confirmed the decision after reviewing
both totals.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.407777 | 5.401006 | 5.814803 | 5.809059 |
| Direct Vortex | 8.438055 | 8.640797 | 8.962401 | 9.171448 |
| ORC | 7.592770 | 7.616951 | 7.983925 | 8.011377 |
| Arrow IPC | 5.007457 | 4.984454 | 5.402935 | 5.385125 |

Revision `2b28fd766c433d181c1a53549341f30a4b79add6` compared with
[shared ranked payloads](../shared-ranked-payloads/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

During order checks a worker can mark which signed keys it saw,
record the start of each run of duplicates and count hot runs.
The existing ordered join directory accepts the marks only after
checking the entire order, including the boundaries between workers.
Combining the bitmaps and offsets avoids a serial pass over every
build key. Keep the ordinary index when the budget, density or order
cannot support the proof. The reader supplies values through the same
interface for all four inputs.

In separate fixtures the same four shapes used smaller ordered indexes
with every input. For Q05 and Q18 the reported index fell from
10,980,000 to 6,100,000 bytes for 4,881,060 rows. Q03 and Q10 also used
fewer bytes. The other 17 fixtures per input preserved their reported
ordered index sizes. Tests covered all bit alignments, ascending and
descending inputs, cross-worker duplicates, hot keys, sparse and
nullable inputs, pressure, cancellation and memory release.

In the scored run Q18 improved on every input, saving 52.2 ms in total.
Direct Vortex took 209.0 ms longer overall and ORC took 27.5 ms longer.
Arrow IPC improved by 17.8 ms. The [separate worker check](../worker-scaling-join-marks/README.md)
verified 1,332 answers and found less caller work on the four affected
shapes at four and ten workers. The whole workload still falls short
of the CPU target.
