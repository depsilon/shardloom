# Count filtered sets with separate distinct states

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `1ff526c7a`.** Parquet SQL through Arrow rose by 35.610 ms
(0.52%). The complete workflow also took longer on each of the three
other inputs. All 444 answers passed. Keep the previous reference.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 6.436335 | 6.469429 | 6.835060 | 6.870670 |
| Direct Vortex | 11.252457 | 11.351562 | 11.763047 | 11.858425 |
| ORC | 9.294545 | 9.463213 | 9.677026 | 9.847817 |
| Arrow IPC | 6.019422 | 6.092083 | 6.397596 | 6.475256 |

Revision `1ff526c7a4f2211916e5c0c8f12dfc6e87720541` compared with
[shared witness partials](../shared-witness-partials/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The trial combined two filtered reads of the same integer field and
preserved the distinct NULL member. UNION, UNION ALL, INTERSECT and
EXCEPT each passed the independent 133,201-row check on four inputs at
one, two and four workers. At a grant of four, all 16 controls reported
four source and four operator workers. Parquet, ORC and IPC reported
zero replayed rows. Direct Vortex does not report that counter.

The two affected requests moved in opposite directions on all inputs.
Parquet UNION engine time fell from 94.295 to 55.504 ms. INTERSECT
rose from 45.431 to 104.629 ms. The intersection calculation kept
distinct states for each side and their union. A future trial should
test whether both sides can share one membership table and consume
their selection masks directly. Keep empty branches, duplicates, NULLs,
different keys and the memory guard in the controls.
