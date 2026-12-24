# Ordered probe positions in native joins

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `97599e8df`.** All 444 answers verified. The full Parquet
workflow took 0.047744 s longer (0.34%) than the
[decimal precision build](../decimal-precision/README.md).
Including session setup it rose from 14.037781 to 14.087182 s.
The original implementation and revert remain in history. The
restored source tree matched its parent exactly.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 13.467865 | 13.511979 | 13.865002 | 13.912746 |
| Direct Vortex | 19.589090 | 20.019876 | 20.099199 | 20.534287 |
| ORC | 17.332577 | 18.432022 | 17.718795 | 18.840992 |
| Arrow IPC | 12.306622 | 12.406752 | 12.688295 | 12.784845 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Mechanism and exposure

The candidate kept the ordered prefix of probe positions implicit for
ordinary matches, including joins with build payloads. The first gap,
duplicate or absent side began an explicit tail. A complete in-order
probe could lend its credited integer buffers to the output. Build
coordinates, unmatched rows and field validation stayed independent.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Joins (24) | 1347.366 → 1343.818 | 3370.894 → 3372.554 | 1855.023 → 1873.611 | 1280.196 → 1266.536 |
| Star joins (2) | 383.533 → 387.284 | 1464.013 → 1480.034 | 520.976 → 529.943 | 384.225 → 382.547 |
| Q07 | 965.743 → 955.147 | 1153.803 → 1163.572 | 958.300 → 1149.302 | 925.313 → 973.818 |
| Q18 | 502.121 → 515.134 | 2208.022 → 2406.499 | 595.970 → 579.425 | 478.427 → 482.024 |
| Q21 | 716.420 → 698.083 | 573.515 → 574.942 | 748.209 → 793.557 | 685.629 → 684.932 |

The two star joins are included in the 24 joins. The other three rows
belong to TPC-H. Parquet and IPC join engine totals fell, but the changes
were small and the other two inputs rose. All four complete workflows
took longer. These observations do not support a general gain.

## Controls

For both shared and single-owner builds the complete inner and left
fixtures retained one credited probe buffer, wrote all four build
positions and wrote zero probe coordinates. A duplicate matched row
and a missing row produced the original row count with a different
mapping. The output preserved the duplicate. Six kinds and four output
limits matched an independent pair enumerator. Tests also checked
nullable sides, denied tail allocation, final credit release and
cancellation.

The candidate passed 168 focused native tests, 47 installed wheel checks,
52 harness checks, four input preflights and 3,438 workspace tests.
Workspace formatting and Clippy passed. CSV, TSV and Avro remained on
hold. The build guard stopped an earlier compile during independent
provider checks. That compile produced no measurements. All checks
finished before the single scored pass. The tables, case clocks and
identities reproduced byte for byte.
