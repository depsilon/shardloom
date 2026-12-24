# Transfer admitted source batches into shared native replay

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `b38bea585`.** All 444 answers verified. The 111 Parquet
workflows used 473.288 ms less than the [outer position build](../outer-match-positions/README.md).
Engine execution used 478.705 ms less. Q21 accounted for 235.461 ms
of that engine difference. These are single observations.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 11.152020 | 10.673315 | 11.548547 | 11.075259 |
| Direct Vortex | 19.357425 | 19.229231 | 19.867429 | 19.737702 |
| ORC | 15.682913 | 15.118873 | 16.063279 | 15.500033 |
| Arrow IPC | 10.468477 | 9.969840 | 10.848362 | 10.356900 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Where the work changed

The [query-local recorder](../../../../shardloom-vortex/src/local_primitive_relational_batch_replay.rs)
receives the complete immutable batch when a private local reader can
prove its current allocation capacity. It compares retained bytes with
the payload and schema reservations for bounded copies. The recorder
takes the array and its lease. The session and reader stay with the
producer. Later consumers still use the original declaration and order.

The [coverage owner](../../../../shardloom-vortex/src/resident_memory_columnar_coverage.rs)
distinguishes complete new delivery from fragments of a prior read.
Mixed coverage, variadic buffers, short tails, spill, caller streams and
sources requiring early detachment keep their existing copy path.
Publication still requires the completed source and successful execution.
A single query cannot publish its partial read as reusable coverage.

On separate Parquet fixtures the changes in initial replay copies were
as follows. These counters exclude downstream joins, allocation slack
and spill. They do not measure physical I/O.

| Case | Rows read back from replay | Prior copied bytes | Current copied bytes |
| --- | ---: | ---: | ---: |
| Q18 | 4,881,060 | 117,145,440 | 0 |
| Q21 | 9,762,120 | 117,145,440 | 0 |
| Q02 | 672,330 | 115,457,072 | 115,457,072 |
| Q07 | 25 | 485 | 485 |

Q21 consumed the same 4,881,060 source rows twice after initial
delivery. Q18 still detached 4,881,156 rows while building joins.
Held Vortex files use native file scans and never enter this local reader
transfer. Q18 and Q21 used slightly more engine time on that input.
The smaller overall Vortex total cannot be attributed to the transfer.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q18 | 478.628 → 459.916 | 2234.423 → 2257.890 | 553.061 → 545.050 | 447.373 → 430.240 |
| Q21 | 716.359 → 480.898 | 575.253 → 578.381 | 754.711 → 524.201 | 693.613 → 466.453 |
| Q02 | 583.784 → 602.028 | 761.558 → 758.446 | 608.314 → 607.181 | 540.748 → 544.075 |
| Q13 | 364.684 → 369.697 | 888.358 → 873.384 | 351.416 → 350.031 | 310.844 → 311.882 |

## Verification

The 288 focused tests covered last-slice ownership, exact address
retention, cancellation, denied reservations, consumer error, generation
replacement, nullable decimals, dates and a mixed hit and miss.
The numeric fixture detached five trailing rows of 16,389 on first
use and compacted all rows on prior coverage. The 3,438 selected
workspace tests, 54 public checks, 73 harness tests, formatting,
Clippy, cast verification and report replay passed. CSV, TSV and Avro
remain paused.
