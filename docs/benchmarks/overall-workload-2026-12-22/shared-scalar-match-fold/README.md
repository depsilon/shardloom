# Fold validated scalar measures on the shared join workers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `7e6bdb38b`.** All 444 answers passed. Parquet saved
86.280 ms from SQL declaration through Arrow return. Across the four
inputs the total fell from 27.062 s to 26.832 s. Direct Vortex took
11.574 ms longer. The separate [CPU check](../worker-scaling-scalar-match-fold/README.md)
verified 1,332 answers. Neither worker setting reached the 90% goal.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.086711 | 4.996944 | 5.492456 | 5.406176 |
| Direct Vortex | 8.314026 | 8.333757 | 8.846024 | 8.857598 |
| ORC | 7.273956 | 7.161393 | 7.670571 | 7.555862 |
| Arrow IPC | 4.654153 | 4.611631 | 5.052928 | 5.012268 |

Revision `7e6bdb38b43b5bc9754a01898a97bfdd91b00966` compared with
[Integer totals](../shared-integer-totals/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

An integer join can update scalar totals as its existing match iterator
visits a pair. A worker needs no position buffer for that reduction.
It uses the same exact accumulator for a direct value or one checked
calculation. It must prove that the source storage, including hidden
columns, is valid for the entire operation. Unproved cases keep ordered
position pages. Each physical match is counted once, including duplicates.
An unmatched left row contributes to COUNT(*) and supplies a missing
build value to COUNT(column), SUM and AVG.

The independent fixture exercised 16,384 inner matches and 24,576
left matches, including repeated keys, NULLs and irregular source
chunks. It checked one and four workers. On one worker every match
reached the reduction directly. The failure controls rejected a hidden
non-finite value and division by zero in an unused calculation before
publishing a result. Reservations returned to their starting level.

| Join subset across four inputs | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: |
| Left joins by dimension size | 663.371 | 566.342 |
| Inner joins by dimension size | 2,186.684 | 2,149.782 |
| Five matches per key | 726.778 | 728.669 |
| Two grouped star queries | 1,927.425 | 1,952.908 |
| All 96 standalone joins | 5,991.397 | 5,880.090 |

Grouped consumers still need individual group identities. They do
not use this scalar reduction. These figures include whole queries
and cannot attribute every change to the new iterator.
