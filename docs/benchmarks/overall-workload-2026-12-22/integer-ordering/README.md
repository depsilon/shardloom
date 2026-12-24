# Reuse checked integer batches during bounded ordering

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `241d35ab5`.** Parquet SQL through Arrow fell by 15.329 ms
(0.11%) across all 111 requests relative to the
[integer DISTINCT build](../integer-distinct/README.md). With setup,
Parquet fell from 13.709391 to 13.694800 s. All 444 answers verified.
The 109 common Parquet calls fell from 12.872140 to 12.843109 s.
This single observation cannot establish a repeatable effect that small.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 13.138313 | 13.122144 | 13.536111 | 13.520782 |
| Direct Vortex | 19.651219 | 19.751790 | 20.159845 | 20.258369 |
| ORC | 16.928038 | 17.097497 | 17.306934 | 17.476326 |
| Arrow IPC | 11.962705 | 11.972645 | 12.341673 | 12.349765 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Shared ordering work

An exact record projection over resident, checked integer fields lets
the bounded sorter use the admitted batch as a unit. The same typed
validator still checks host storage, physical extent, field order, types
and validity masks. A deferred field or an unproved selection keeps the
ordinary page checks. A borrowed batch must be released before its
callback returns. Only winning rows can enter the retained prefix.

The first key can exclude a whole block. When its extreme ties the
previous cutoff, the ordinary stable comparison can now check secondary
keys for up to 16 ties per 1,024 rows. A later equal row loses in encounter
order. A possible winner, excessive ties or insufficient proof leave the
block eligible for ordinary ordering. This avoids some sorter work after
read and validation. Readers still fetch the requested fields.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| TOP-K | 1114.478 → 1106.537 | 1406.138 → 1387.701 | 1804.772 → 1795.256 | 811.181 → 793.627 |
| TOP_32 | 452.033 → 450.897 | 505.146 → 495.294 | 744.400 → 740.596 | 313.663 → 310.391 |
| TOP_16 | 242.989 → 238.473 | 275.441 → 271.686 | 378.242 → 373.993 | 169.838 → 165.693 |
| TOP_4 | 89.496 → 90.675 | 109.337 → 106.110 | 111.355 → 110.220 | 60.630 → 57.019 |
| TOP_1 | 50.205 → 49.069 | 65.878 → 64.414 | 48.090 → 47.751 | 32.915 → 28.787 |
| WIDE SCANS | 603.433 → 591.694 | 1.043 → 1.061 | 784.102 → 787.493 | 426.538 → 434.079 |

The nine Top-K cases used 0.53–2.16% less engine time across the four
inputs. Individual cases varied. The four-column Parquet case rose by
1.179 ms. Direct Vortex, ORC and IPC took longer over the full workload.
The four wide scans have no ordering and help show how much other work
varied between these single passes.

## Checks

For eight combinations of direction and null order, three batches covered
51 ordinary pages. The middle batch contributed zero winners and left
retained bytes unchanged. A final partial block had a late winner. Other
checks covered projection mismatch, deferred storage, cancellation and
missing or invalid keys. The public fixture sorted 49,171 rows with
15 fields, offset three and 37 output rows. The retained and candidate
builds matched the independent stable order through five entry points
on all four inputs.

The candidate passed 175 focused native tests, 49 installed wheel tests,
54 harness tests, 3,438 workspace tests and four input preflights.
Formatting and Clippy passed. CSV, TSV and Avro remain on hold. The
case clocks, timing tables and build identities replayed byte for byte.
