# Derive necessary values before shared joins

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `a1e2bb030`.** The 111 Parquet calls improved by 240.425 ms
(1.79%) against the [mixed group merge](../mixed-merge-positions/README.md).
Including session setup they fell from 13.585175 to 13.344612 s.
The 109 common Parquet calls fell from 12.728898 to 12.506235 s.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 13.009787 | 12.774813 | 13.411855 | 13.171430 |
| Direct Vortex | 19.507577 | 19.359215 | 20.016892 | 19.867111 |
| ORC | 16.962165 | 16.763039 | 17.343103 | 17.147800 |
| Arrow IPC | 11.763382 | 11.536278 | 12.142650 | 11.917060 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Where the work changed

An inner join can narrow its inputs when every alternative needs an
equality on the same column. For example, if the requested pairs are
north–south and south–north, each side can discard all other regions.
Only the original expression decides which pairs qualify. The shared
binder derives up to four small sets after common terms leave the
disjunction. A fallible expression, an outer join, or an input without
the required validation evidence prevents this inference.

The ordinary statistics proof can now exclude a segment if **every**
member of a small positive `IN` list falls outside its exact bounds.
Comparisons share the signed and unsigned integer rules. Uncertain,
incompatible or contradictory statistics leave the scan in place.
No special case depends on the query name, input format or source values.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q07 | 1010.511 → 795.116 | 1176.671 → 1171.312 | 991.846 → 938.325 | 946.383 → 748.285 |
| Q19 | 291.531 → 285.376 | 386.873 → 377.438 | 532.185 → 525.694 | 268.588 → 265.646 |
| TPC-H | 8005.961 → 7764.948 | 11642.269 → 11463.706 | 9379.086 → 9236.653 | 7300.773 → 7063.998 |

Q07 accounted for 215.432 ms of the net 240.425 ms Parquet workflow
difference. It also improved on IPC. The direct Vortex Q07 change was
under 1%. The held text validation requirement still applies. On a
separate IPC fixture the total keys recorded at join build went from
33,280 to 33,234 for Q07 and stayed at 82,677 for Q02. These counters
describe the small fixture only. The single pass cannot isolate the
contribution of each rule.

## Checks

A native fixture checked the original pair order, four physical reads
out of eight groups, and four exclusions during planning. It needed no
further pruning at runtime. The installed wheel returned all duplicate
matches through all five entry points and all four inputs. Every entry
point also supplied the same four Parquet exclusions. Negative controls
cover missing branches, outer rows, nulls, negation, invalid statistics
and a visible overflow.

The build passed 44 core checks, 95 native checks, 50 installed wheel
tests, 56 harness tests, 3,439 workspace tests and four preflights.
Formatting, Clippy and byte-for-byte report replay passed. CSV, TSV and
Avro remain paused. Competitor clocks were reused.
