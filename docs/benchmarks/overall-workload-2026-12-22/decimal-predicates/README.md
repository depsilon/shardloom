# Compare exact decimals in shared predicate blocks

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `61587423d`.** The 111 Parquet workflows fell by 346.833 ms
(2.78%) against the [inner build filters](../build-filters/README.md).
The 109 common workflows fell from 11.804020 to 11.450130 s.
All four inputs improved on both the engine and SQL-through-Arrow clocks.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 12.059886 | 11.712064 | 12.456216 | 12.109383 |
| Direct Vortex | 19.341671 | 18.963508 | 19.851431 | 19.469998 |
| ORC | 16.619822 | 16.280955 | 17.009540 | 16.660215 |
| Arrow IPC | 11.444519 | 11.135920 | 11.824465 | 11.510282 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Work removed

The existing Boolean program lowers a comparison with an exact integer
or decimal literal once. It rescales the literal to the column scale
when that is lossless in Decimal128. It then compares the native buffer
one word at a time, checking every live coefficient against its declared
precision. This avoids making a repeated literal column, reading two
cells per comparison and ordering the two scales for each live row.

The projected Boolean and the filter mask share the same comparison.
A null slot contributes neither a true nor a false bit. A second decimal
column or a strict float stays in its original evaluation order to keep
failures deterministic. Unrepresentable and inexact bounds use ordinary
numeric ordering. No input format, SQL spelling or output type selects
the implementation.

## Selected cases

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q01 | 563.396 → 570.085 | 674.864 → 675.353 | 668.893 → 668.356 | 587.731 → 591.626 |
| Q03 | 248.264 → 247.385 | 435.516 → 437.987 | 302.503 → 304.618 | 202.079 → 202.327 |
| Q06 | 376.927 → 114.187 | 420.401 → 136.618 | 443.263 → 157.707 | 384.986 → 107.466 |
| Q07 | 803.206 → 776.944 | 1161.724 → 1115.111 | 924.344 → 892.035 | 763.833 → 741.144 |
| Q14 | 266.662 → 265.318 | 285.497 → 283.355 | 340.791 → 342.793 | 209.704 → 209.349 |
| Q19 | 284.340 → 270.451 | 380.785 → 372.968 | 520.471 → 512.143 | 264.836 → 267.845 |

Q06 supplied 262.784 ms of the 346.833 ms workflow reduction on Parquet.
Its engine time fell by 64.4–72.1% across inputs. Q01 and Q14 had small
changes in both directions. One pass cannot establish the cause of
every small movement.

## Verification

The final predicate change passed 47 focused native checks, 54 installed
package tests, 59 harness checks, 3,439 workspace tests and four input
preflights. A separate sliced fixture checked all comparison directions,
nulls, tails, hidden invalid coefficients and 38-digit boundaries. Five
public entry points returned the same ordered decimal rows on four inputs.
Formatting, Clippy and byte-for-byte report replay passed.

The unscored small fixture first reported Q19 as an error. Its reference
used an empty NumPy sum of zero. A separate pass over the fixture found
14 eligible part keys and no qualifying joined rows. SQL correctly
returned NULL. The corrected reference also found an empty Q17 sum.
All 15 selected small questions verified, and the larger fixture returned
the expected nonempty Q19 value. The frozen answers, scored comparison
and competitor observations did not change. CSV, TSV and Avro remain
paused.
