# Bounded dictionary selection for decimal values

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop the change.** All 444 answers verified. The Parquet workflow
rose by 9.252 ms against the retained join index. Direct Vortex Q7
improved from 1,124 to 996 engine ms, but the complete direct Vortex
engine total also rose. Neither result warrants replacing the parent.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 9.794705 | 9.796709 | 10.183822 | 10.193075 |
| Direct Vortex | 18.014907 | 18.040212 | 18.521090 | 18.551360 |
| ORC | 13.960012 | 14.027635 | 14.337496 | 14.407405 |
| Arrow IPC | 9.199015 | 9.216770 | 9.572083 | 9.593458 |

Revision `44991bfdc336840e2b962570aba47cad701466b6` compared with
[shared range consumers](../shared-range-consumers/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The trial composed nested dictionary codes with their validity mask
and borrowed decimal values in memory-bounded blocks in selection
order. Tests preserved the first out-of-range coefficient, repeated
and null values, and release of temporary reservations.

A separate development fixture used a counter build before extending the
same policy to indexed top-level dictionaries. For Q7 the count of
individual decimal value reads fell from 2,226,098 to 4. Q18 still made
1,187,029 such reads. The counters measure work on that fixture only.
No instrumented build contributed to the timing table.

The next experiment targets join multiplicity. A count of a required
build value needs one frequency per key, provided validation and null
extension remain exact. Conditional joins must keep their original
processing order unless every earlier operation is proven safe.
