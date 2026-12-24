# Ordered decimal batches with one checked operand per value

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `6889cbfec`.** All 444 answers verified. The 111 Parquet
workflows took 0.029571 s longer (0.21%) than the
[decimal precision build](../decimal-precision/README.md). The total
including setup rose from 14.037781 to 14.069253 s. The retained source
was restored exactly.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 13.467865 | 13.493782 | 13.865002 | 13.894573 |
| Direct Vortex | 19.589090 | 19.789812 | 20.099199 | 20.300440 |
| ORC | 17.332577 | 17.712948 | 17.718795 | 18.104558 |
| Arrow IPC | 12.306622 | 12.306752 | 12.688295 | 12.686279 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Exposure and diagnosis

Ordinary decimal sums and means selected the physical coefficient type
once per batch. Only valid rows entered the reducer. Each checked
operand went straight to the existing total, preserving encounter order
and promotion to 256-bit state on overflow. This trial also changed
scalar decimal access to create that same checked operand for keys and
expressions. The two changes cannot be attributed separately from this
pass.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q01 | 578.175 → 536.959 | 703.715 → 636.129 | 665.186 → 662.777 | 586.693 → 558.760 |
| Q06 | 370.784 → 405.406 | 411.711 → 450.419 | 429.602 → 471.452 | 369.073 → 403.900 |
| Q07 | 965.743 → 999.946 | 1153.803 → 1187.128 | 958.300 → 1100.911 | 925.313 → 965.305 |
| Q17 | 437.762 → 410.343 | 568.679 → 549.142 | 522.495 → 493.959 | 378.392 → 346.711 |
| Q18 | 502.121 → 493.729 | 2208.022 → 2247.521 | 595.970 → 555.492 | 478.427 → 463.056 |

Q01 and Q17 improved on all four inputs. Q06 rose 9.34–9.74% and Q07
rose on every input. Isolate reductions with the prior scalar access
intact before reconsidering this mechanism. The implementation and
revert remain in history.

## Controls

The independent scalar loop checked all six physical widths, hidden
invalid coefficients, filtered group positions, repeated groups and the
untouched measure slots. A second fixture checked the committed prefix
after malformed storage, width overflow, precision overflow, cancellation
and empty available memory. Tests confirmed one batch binding per
reduction and no extra reservation at a fully occupied grant.

The candidate passed 391 focused native tests, 47 installed wheel checks,
50 harness checks, format-specific preflight and 3,438 workspace tests.
Workspace formatting and Clippy passed. CSV, TSV and Avro suites remained
on hold. Case clocks, tables and identities reproduced byte for byte.
