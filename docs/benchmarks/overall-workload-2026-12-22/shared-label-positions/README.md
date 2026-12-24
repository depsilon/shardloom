# Share group positions across plain and dictionary batches

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `cd94cb97f`.** All 444 answers verified. Parquet SQL through
Arrow fell by 0.095475 s (0.66%) against the
[mixed group build](../mixed-group-ordinals/README.md). The full workflow
also fell on direct Vortex, ORC and IPC.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 14.140587 | 14.044489 | 14.542350 | 14.446875 |
| Direct Vortex | 20.971993 | 20.380014 | 21.487741 | 20.913983 |
| ORC | 18.883209 | 18.038175 | 19.272348 | 18.427607 |
| Arrow IPC | 13.677452 | 12.914304 | 14.062612 | 13.300541 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Work removed

One shared row set remembers exact group positions across physical batches.
A repeated plain text or binary label can now use the same positions as a
dictionary label. When the integer range grows, the directory can move its
occupied rows to a wider range under a replacement memory grant. It keeps
NULL distinct from an empty label and from every integer. Only the existing
exact index assigns positions. The sample affects allocation alone. Each
code is still checked, and a miss, collision beyond the probe bound or
unavailable memory leaves the existing full lookup in charge.

The [rotation test](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_mixed_group_tests.rs)
groups 65,536 rows with 257 labels and 13 integers, in both key orders.
These debug counts use one worker on a separate fixture. The parent
observations came from the same data and calls before enabling the change.

| Input | Prior exact lookups | Current exact lookups | Reused positions now |
| --- | ---: | ---: | ---: |
| Parquet | 3,341 | 3,341 | 62,195 |
| Direct Vortex | 26,472 | 3,341 | 62,195 |
| ORC | 65,536 | 3,341 | 62,195 |
| Arrow IPC | 65,536 | 3,341 | 62,195 |

The test asserts one directory, 257 stored labels and 3,341 full key hashes
per order and input. Independent checks cover pressure, canceled work,
outliers, dictionary changes, high-cardinality tails, invalid codes and
the existing short-key cache. A separate public fixture verifies counts
and sums for all 40 combinations of input, key order and entry point.

## Observed changes

| Four text and integer groups | Prior engine, s | Current engine, s | Change |
| --- | ---: | ---: | ---: |
| Parquet | 0.715165 | 0.539757 | −24.5% |
| Direct Vortex | 1.680800 | 0.860454 | −48.8% |
| ORC | 1.778621 | 0.805991 | −54.7% |
| Arrow IPC | 1.416593 | 0.652121 | −54.0% |

The four Parquet groups saved 0.175408 s. TPC-H rose by 0.088456 s on
Parquet and also rose on the other three inputs. Total join time rose on
each input. The single observations cannot assign those movements to this
change. The counters above do not measure worker merges or establish the
physical encoding of any scored query. The readers, public adapters and
output paths are unchanged.
