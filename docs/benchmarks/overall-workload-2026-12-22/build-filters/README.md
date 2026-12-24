# Pass narrow key filters into earlier inner joins

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `bcfe4f536`.** The 111 Parquet calls improved by 222.110 ms
(1.75%) against the [ranked payload build](../ranked-values/README.md).
Including session setup they fell from 12.851452 to 12.630569 s.
The 109 common Parquet calls fell from 11.999765 to 11.804020 s.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 12.280921 | 12.059886 | 12.678326 | 12.456216 |
| Direct Vortex | 19.552553 | 19.341671 | 20.058487 | 19.851431 |
| ORC | 16.681462 | 16.619822 | 17.062696 | 17.009540 |
| Arrow IPC | 11.510204 | 11.444519 | 11.889923 | 11.824465 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## How the work changes

When a sealed downstream build restricts an attribute from the right
side of an earlier inner join, map the whole ordered key through the
visible aliases. Admit small domains only when both inputs preserve
their validation obligations. The earlier join builds its ordinary
index over the remaining rows. That index can in turn narrow the probe,
even if the two joins use different columns. The original joins still
check full keys, preserve duplicates and retain ordered null semantics.

A resident producer, limit, residual expression or unproved payload can
block the early build filter. A direct Vortex scan requires its own
field evidence. The same join and scan contracts handle all four inputs.

## Selected cases

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q11 | 121.940 → 62.081 | 64.711 → 29.546 | 129.001 → 68.585 | 116.386 → 56.157 |
| Q02 | 656.264 → 589.669 | 829.878 → 764.447 | 668.867 → 620.161 | 595.971 → 539.311 |
| Q05 | 325.471 → 320.208 | 1040.471 → 1042.785 | 415.903 → 406.230 | 270.660 → 265.070 |
| Q07 | 804.379 → 803.206 | 1177.413 → 1161.724 | 906.457 → 924.344 | 755.838 → 763.833 |
| Q09 | 336.249 → 343.978 | 397.543 → 389.413 | 408.867 → 414.562 | 272.289 → 270.179 |
| Q18 | 515.034 → 500.304 | 2233.136 → 2187.883 | 586.940 → 594.725 | 480.561 → 472.881 |
| Q21 | 710.397 → 705.894 | 567.281 → 563.630 | 733.667 → 742.530 | 676.147 → 679.656 |

Q11 used 46.8–54.3% less engine time across the four inputs. Q02
improved on all four as well. The difference on Q07 was small and
mixed. Q09 rose by 7.7 ms on Parquet. One pass does not establish the
cause of each change.

## Checks

A three-table Parquet fixture read three of nine row groups. The left
join control read all nine. Duplicate keys still produced two rows and a
non-finite earlier match still failed on either side. The five entry
points each pruned six Parquet groups and checked the exact result on
all four inputs. A reused group can reduce actual reads on a later call.

The build passed 172 native tests, 53 installed-package tests, 58
harness tests, 3,439 workspace tests and four preflights. Formatting,
Clippy and report replay passed. The original release build stopped
when a temporary environment was removed during a storage check.
The guard stayed enabled on the clean restart. The public test then
switched to the shared scan counters after checking the shape of its
report. Only this test changed from the installed build `667211513`
to the recorded revision. A source diff verified the implementation
and the installed package inputs stayed identical. No timing had run
before these corrections. CSV, TSV and Avro remain paused.
