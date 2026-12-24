# Decimal reductions with unchanged scalar access

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `f440e5e91`.** All 444 answers verified. The 111 Parquet
workflows rose by 0.105956 s (0.76%) against the
[decimal precision build](../decimal-precision/README.md). Including
session setup they rose from 14.037781 to 14.145958 s. The trial was
reverted and the source tree matched the retained parent exactly.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 13.467865 | 13.565316 | 13.865002 | 13.970958 |
| Direct Vortex | 19.589090 | 20.309994 | 20.099199 | 20.834521 |
| ORC | 17.332577 | 18.155923 | 17.718795 | 18.561757 |
| Arrow IPC | 12.306622 | 12.404255 | 12.688295 | 12.782564 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## What changed

The [combined trial](../decimal-operand-batches/README.md) also changed
the scalar accessor for key and expression reads. This trial left that
accessor intact. Only decimal sums and means bound the physical width
once per batch and admitted each valid coefficient directly to the
ordered accumulator. The existing 256-bit promotion rule remained in
force.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q01 | 578.175 → 591.953 | 703.715 → 774.497 | 665.186 → 759.007 | 586.693 → 533.173 |
| Q06 | 370.784 → 401.470 | 411.711 → 492.082 | 429.602 → 478.197 | 369.073 → 383.761 |
| Q07 | 965.743 → 1027.115 | 1153.803 → 1328.101 | 958.300 → 1203.431 | 925.313 → 964.682 |
| Q17 | 437.762 → 406.557 | 568.679 → 567.437 | 522.495 → 495.849 | 378.392 → 367.117 |
| Q18 | 502.121 → 478.571 | 2208.022 → 2294.670 | 595.970 → 553.074 | 478.427 → 474.413 |

Q17 improved on all four inputs. Q01 improved only on IPC. Q06 and Q07
still rose on all four. Restoring scalar access alone did not recover the
total. These single observations do not establish a cause for every
per-query difference. Leave this design out of the next join trial.

## Controls

The independent scalar loop checked all six physical widths, hidden
invalid coefficients, filtered group positions, repeated groups and the
untouched measure slots. A second fixture checked the committed prefix
after malformed storage, width overflow, precision overflow, cancellation
and empty available memory. Tests confirmed one batch binding per
reduction and no extra reservation at a fully occupied grant.

The candidate passed 391 focused native tests, 47 installed wheel checks,
51 harness checks, format-specific preflight and 3,438 workspace tests.
Workspace formatting and Clippy passed. CSV, TSV and Avro suites remained
on hold. Case clocks, tables and identities reproduced byte for byte.
