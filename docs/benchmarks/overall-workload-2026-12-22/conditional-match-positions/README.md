# Feed conditional outer join positions into grouped aggregation

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `eff43014c`.** All 444 answers verified. The 111 Parquet
workflows used 42.621 ms less than the [source replay build](../resident-replay-transfer/README.md).
Direct Vortex used 359.522 ms less, IPC used 24.224 ms less and ORC
used 5.063 ms more. These are single observations.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10.673315 | 10.635468 | 11.075259 | 11.032639 |
| Direct Vortex | 19.229231 | 18.872580 | 19.737702 | 19.378180 |
| ORC | 15.118873 | 15.122478 | 15.500033 | 15.505096 |
| Arrow IPC | 9.969840 | 9.949580 | 10.356900 | 10.332676 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## When the aggregate can consume positions

The [join](../../../../shardloom-vortex/src/local_primitives/native_relational_join_matches.rs)
can supply ordered positions for a single terminal equijoin whose
remaining `ON` condition already qualifies for single-field build
evaluation. The [aggregate](../../../../shardloom-vortex/src/local_primitive_relational_join_aggregate.rs)
uses the same condition evaluator as ordinary row production.
It observes only accepted pairs and the missing-side positions required
by the join kind. Rejected candidates do not mark a build row as matched.
Mixed-side expressions, fallible work and earlier conditional links
retain their existing order and checks.

On separate Q13 fixtures, the direct Vortex aggregate received 1,248,349
positions and validated 2,496,698 cells, up from zero direct positions.
The Parquet fixture already used direct aggregation with the same counts.
This is evidence that a shared optimization reached a held native source.
The change does not combine repeated file reads. Direct Vortex Q18 still
delivered two scans of the same two columns on the separate fixture.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q13 | 369.697 → 361.281 | 873.384 → 486.780 | 350.031 → 352.992 | 311.882 → 310.396 |
| Q18 | 459.916 → 461.930 | 2257.890 → 2198.405 | 545.050 → 539.867 | 430.240 → 434.429 |
| Q21 | 480.898 → 476.056 | 578.381 → 570.337 | 524.201 → 510.015 | 466.453 → 450.813 |
| Q02 | 602.028 → 592.775 | 758.446 → 754.216 | 607.181 → 603.649 | 544.075 → 538.619 |

## Verification

The 311 focused tests included all four join kinds, repeated build
keys, stored nulls, fully rejected matches, unmatched tails and multiple
batch sizes. Separate checks covered 3,438 workspace tests, 54 public
checks, 74 harness tests, formatting, Clippy, result casts and report
replay. CSV, TSV and Avro remain paused.
