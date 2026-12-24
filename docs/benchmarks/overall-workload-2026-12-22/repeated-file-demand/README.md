# Reuse native encoded segments on repeated demand

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `77a2aeab3`.** All 444 answers verified. The 111 Parquet
workflows used 32.366 ms less than the [conditional join build](../conditional-match-positions/README.md).
Direct Vortex used 64.583 ms less, ORC used 70.097 ms less and IPC
used 20.708 ms more. These are single observations. The fixture
demonstrates work avoided in Vortex. The other differences cannot
be attributed to segment reuse.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10.635468 | 10.604979 | 11.032639 | 11.000273 |
| Direct Vortex | 18.872580 | 18.808321 | 19.378180 | 19.313597 |
| ORC | 15.122478 | 15.052924 | 15.505096 | 15.434999 |
| Arrow IPC | 9.949580 | 9.966457 | 10.332676 | 10.353384 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Demand and ownership

The [shared demand pass](../../../../shardloom-vortex/src/local_primitive_relational_source_demand.rs)
records overlapping projected fields of the same bound file before
FileKernel specialization. A limited scan cannot establish that overlap.
The reader still handles each selection, predicate and validation. It
can reuse immutable encoded segments for the same live source during
that operation. This does not skip the second logical scan, its decode
work, or any of its query operators.

The [temporary index](../../../../shardloom-vortex/src/resident_repeated_segments.rs)
holds at most four sources, with at most 131,072 segment slots each.
Index space needs its own grant. The reader uses the existing copy and
byte admission for segment contents, capped at the smaller of 32 MiB
and one sixteenth of the grant across both retained and temporary
segments. The session directory still has 128 places. Extra copies
expire on completion, cancellation or failure. Live slices retain their
credit. Denied optional storage leaves the ordinary scan in place.

On the separate direct Vortex fixtures, the first source in each
request recorded the following work. Every reuse hit was local to the
current operation. Reader-completed bytes include the original reads,
independent of how many times the same encoded bytes were requested.

| Input | Segment requests | Completed reads, prior → trial | Completed bytes, prior → trial | Reuse hits, prior → trial |
| --- | ---: | ---: | ---: | ---: |
| Q18 | 4,168 | 4,168 → 1,202 | 42,619,600 → 12,278,128 | 0 → 2,966 |
| Q21 | 9,538 | 4,769 → 1,202 | 177,378,812 → 43,018,168 | 0 → 7,134 |

The Q18 fixture still delivered the two scans of two fields over
4,881,060 rows. The following clocks come from the frozen workload.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q18 | 461.930 → 453.306 | 2198.405 → 2182.796 | 539.867 → 541.725 | 434.429 → 429.202 |
| Q21 | 476.056 → 478.737 | 570.337 → 532.784 | 510.015 → 509.916 | 450.813 → 450.817 |
| Q02 | 592.775 → 587.292 | 754.216 → 752.815 | 603.649 → 601.620 | 538.619 → 546.842 |
| Q13 | 361.281 → 364.345 | 486.780 → 511.966 | 352.992 → 347.878 | 310.396 → 311.629 |

## Verification

The 514 focused tests covered one and four workers, same-name
sources, disjoint fields, limits, cancellation, replacement, memory
pressure and lifetime of the last borrowed slice. The ordered fixture
served 192 distinct segments twice with 192 misses and 192 hits.
Separate checks covered 3,438 workspace tests, 54 public checks,
75 harness tests, formatting, Clippy, result casts and report replay.
The comparison parent includes the integrated Parquet pruning test
correction. Its production code matches the prior reference. CSV, TSV
and Avro remain paused.
