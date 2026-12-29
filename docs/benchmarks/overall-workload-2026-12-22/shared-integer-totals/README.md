# Share exact integer totals through scans and matched arithmetic

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `c8910bd1e`.** All 444 answers passed. The 111 Parquet
workflows saved 201.950 ms. The four-input total fell from 27.804 s
to 27.062 s. Direct Vortex took 36.801 ms longer. The separate
[CPU check](../worker-scaling-integer-totals/README.md) verified 1,332 answers.
Worker utilization remains below the target.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.294290 | 5.086711 | 5.694406 | 5.492456 |
| Direct Vortex | 8.288696 | 8.314026 | 8.809223 | 8.846024 |
| ORC | 7.540739 | 7.273956 | 7.929663 | 7.670571 |
| Arrow IPC | 4.977150 | 4.654153 | 5.370456 | 5.052928 |

Revision `c8910bd1e7b33808707a30251df98b39c62677fc` compared with
[Probe consumers](../shared-probe-consumers/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Scalar SUM and AVG can fold validated integer columns into an exact
sum and valid count. Calculated join measures use the same accumulator
without constructing a result column when no consumer needs its rows.
Validation, expression errors and cancellation still apply. A range or
state without an exact bound uses the existing ordered updates.

The column controls cover sliced validity, empty and all-NULL ranges,
dense and repeated selections, extreme integers, count overflow and
a rejected coordinate after a valid prefix. The join controls vary the
page size and exercise aliases, duplicates and unmatched rows. Two
calculations on seven matched rows produced 14 visits to the accumulator
and no output column cells. A request that also needed extrema retained
all 14 cells. The installed build passed 67 public checks, 84 independent
operator answers and 48 controls each for numeric ordering, text
ordering and sets.

| Family, all inputs | Prior SQL through Arrow, ms | Retained SQL through Arrow, ms |
| --- | ---: | ---: |
| Wide scans | 1,776.174 | 1,115.560 |
| Joins | 6,358.158 | 6,081.983 |

Wide scans improved on Parquet, ORC and IPC. Joins improved on each
input. These totals cover whole requests. Changes outside these
families also count toward the workflow decision.
