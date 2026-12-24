# Signed membership through shared joins

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `0b9008510` by maintainer exception.** All 444 answers
verified. The complete Parquet SQL-through-Arrow total rose by
0.284436 s (1.88%) from the [ordered witness parent](../ordered-witness-index/README.md).
The generated decision remains **drop**. This exception promotes this
exact revision to the next parent without changing the rule for later
trials.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 14.774039 | 15.051592 | 15.167200 | 15.451636 |
| Direct Vortex | 20.947369 | 21.299602 | 21.454843 | 21.814640 |
| ORC | 18.994547 | 19.137143 | 19.376815 | 19.521655 |
| Arrow IPC | 13.644525 | 13.723304 | 14.023684 | 14.107851 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## What the engine avoids

An eligible semi or anti join uses one signed key per distinct non-null
build value. The same index can carry the extrema needed by a supported
order predicate. A complete proof of consecutive ordinals lets the index
release the keys. Otherwise it retains the exact ordered or indexed keys.
A late inversion indexes the earlier prefix before admitting new keys.

Shared source demand lets a checked build hand the index a borrowed key
column without detaching a second copy of each row. No borrowed input
escapes its batch. General predicates, fallible conversions, streams and
hidden-field checks keep their observations. The choice is made by the
native plan and its input contract, independently of SQL spelling and
file type.

## What changed in the measurements

| Engine time, ms | Q4 parent | Q4 current | Q22 parent | Q22 current |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 330.657 | 135.152 | 385.911 | 354.713 |
| Direct Vortex | 344.446 | 140.530 | 285.484 | 236.771 |
| ORC | 326.204 | 130.312 | 381.448 | 330.832 |
| Arrow IPC | 318.530 | 120.659 | 368.607 | 323.252 |

Q4 and Q22 improved on every input. All four full workflows rose. On
Parquet the 24 joins went from 1.340901 to 1.352328 engine seconds.
TPC-H went from 8.502139 to 8.689245 s, including Q7 at 0.960726 to
1.071113 s and Q21 at 0.715640 to 0.766200 s. A single observation
cannot attribute these changes to any particular instruction.

The public fixture ran 80 combinations of five entry points, four inputs,
two membership modes and two predicate forms. Tests also cover signed
limits, duplicate and null keys, ties, cancellation, constrained memory,
out-of-order keys and the last retained owner. In a consecutive build,
4,096 distinct signed keys needed 32 KiB beyond existing reservations
before sealing and released that buffer after sealing.
