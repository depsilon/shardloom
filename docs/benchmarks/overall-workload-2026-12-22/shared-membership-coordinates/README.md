# Reuse exact integer coordinates for set counts and membership subqueries

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop this trial.** All 444 answers matched. Set counts improved
on the four inputs combined. The 111 Parquet workflows took
80.865 ms longer. Keep the
[short-page build](../shared-short-page-cutoffs/README.md).

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.507986 | 4.576318 | 4.902397 | 4.983263 |
| Direct Vortex | 7.838324 | 7.924988 | 8.358767 | 8.449290 |
| ORC | 6.394191 | 6.444203 | 6.784705 | 6.839201 |
| Arrow IPC | 3.952632 | 3.939332 | 4.347306 | 4.336815 |

Revision `7dde292724a581adc39be14f85b7a26432685457` compared with
[Short page cutoffs](../shared-short-page-cutoffs/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A set count first tried the slot named by the integer block.
The owner still checked the full key, used its existing hash on
collisions and rebuilt the same placement after growth. A repeated
mask could skip count arithmetic. An EXCEPT member could still be
removed by a later match. UNION ALL kept both multiplicities.

For uncorrelated IN, the completed build tried the join index's
proof for consecutive signed keys. Every interior entry had to
agree with its expected position. A successful proof needed no
second table. Other domains kept the existing directory or exact
lookup. The probe batch borrowed the decision once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Union | 4 | 100.833 | 96.362 |
| Intersection | 4 | 83.291 | 82.761 |
| All sets | 8 | 184.124 | 179.122 |
| Distinct | 20 | 244.843 | 249.131 |
| Lookups | 36 | 1,100.719 | 1,082.061 |
| TPC-H | 88 | 9,052.932 | 9,144.638 |
| All queries | 444 | 22,693.133 | 22,884.841 |

The two set statements saved 5.002 ms across the four inputs.
The remaining 109 Parquet statements together took 69.736 ms
more inside the engine. The table gives whole-query measurements.
It cannot isolate the cost of a membership probe or attribute the
change in other families to this trial.

Separate SQL controls used 67,143 rows with nulls, signed extremes,
repeated keys, collisions and late matches. Both builds matched 224
answers across the four inputs at one and four workers, including
repeat calls without result reuse. They covered COUNT(*) and COUNT(key)
over UNION, UNION ALL, INTERSECT and EXCEPT plus IN and NOT IN over
consecutive, incomplete and nullable domains.

The original pressure test expected a hash lookup on consecutive
keys when there was no credit for an extra table. Splitting this
case from an interior permutation verified both decisions. The
ordered index needed no slot allocation, while the shuffled index
kept exact probes after credit returned. Native tests also checked
first occurrences, repeated merges, one-shot failures and spill.
