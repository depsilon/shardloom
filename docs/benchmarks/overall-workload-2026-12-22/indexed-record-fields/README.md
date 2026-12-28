# Keep record fields indexed through the native projection

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Timing decision — drop.** Parquet took 30.703 ms longer across 111
requests. All 444 answers passed. The original row distribution build
is the reference for this comparison.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.413257 | 5.438853 | 5.814554 | 5.845257 |
| Direct Vortex | 10.157588 | 9.551509 | 10.665859 | 10.072838 |
| ORC | 7.743811 | 7.679433 | 8.131194 | 8.072970 |
| Arrow IPC | 5.076443 | 5.027112 | 5.463394 | 5.428214 |

Revision `b3b61de443a57e5db3b239badd2ea079f55658e5` compared with
[shared row extents](../shared-row-extents/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

For a required indexed record with a required physical structure, select
the field from its values and apply the original codes. This avoids
repeatedly resolving the enclosing record for a projected decimal field.
Guard nullable and non-struct inputs. Tests check repeated positions,
multiple batches, nullable codes and ownership.

The four inputs together used 655.722 ms less than the reference.
The earlier provider trial and this one share a parent. Their gains
cannot be added. The [flat intake trial](../flat-provider-intake/README.md)
includes the intervening ordered index correction on both sides.
