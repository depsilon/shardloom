# Integrated shared execution control

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Integrated control.** All 444 answers passed. The comparison with the
archived short-page observation recorded a loss of 78.860 ms on the 111
Parquet workflows. Preserve that decision. This run establishes the
local starting point after integrating main. It introduces no runtime
optimization and the earlier result remains visible.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.507986 | 4.574243 | 4.902397 | 4.981257 |
| Direct Vortex | 7.838324 | 7.919735 | 8.358767 | 8.447281 |
| ORC | 6.394191 | 6.440057 | 6.784705 | 6.832061 |
| Arrow IPC | 3.952632 | 3.958365 | 4.347306 | 4.353088 |

Revision `a938fcc037ca807d18a058e6a2d08ee5d389b7b9` compared with
[Short page cutoffs](../shared-short-page-cutoffs/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The integrated tree includes the short-page code, changes already on
main, the intervening trial records and the shared sink checks. The
[fanout controls](../../../../python/tests/native_columnar_fanout_cases.py)
compare one sink with four through the five public entry points.
They verified 40 requests and 100 files including 20 native Vortex
outputs. All compatibility files also passed independent readback.

This is an ordinary release build on Apple M5 with four requested
workers. The per-request internal grants are 2 GiB and 256 MiB.
Affinity is unavailable on this host. The saved comparison engines
were measured separately. No CPU study or initialization benchmark
was run. A single observation per statement cannot establish noise,
scaling or a cross-host speedup. The independent Linux observations
inform prioritization only.

The first four-format comparison uses the archived parent to preserve
provenance. Subsequent local trials use this integrated control and
their immediate accepted parent. Report the difference from the
archived observation as well as the local decision.
