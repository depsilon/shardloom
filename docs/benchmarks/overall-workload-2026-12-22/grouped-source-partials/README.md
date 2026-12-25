# Reuse grouped sums across a detail join

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `df8800072`.** All 444 answers verified. The 111 Parquet workflows
took 390.290 ms more than the [ordered witness build](../shared-witness-index/README.md).
Keep that build as the reference. Each format ran once with the same
limits and existing inputs. The saved competitor results are unchanged.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10.161700 | 10.520681 | 10.555496 | 10.945786 |
| Direct Vortex | 18.798975 | 19.148429 | 19.313728 | 19.677551 |
| ORC | 14.508988 | 15.103576 | 14.892183 | 15.494759 |
| Arrow IPC | 9.659888 | 10.130994 | 10.044028 | 10.559164 |

## What the planner changed

The trial let an inner detail join use the grouped sum already computed
for a membership test. It checked source identity, scan demand, grouping
keys, predicate order and exact decimal state before sharing a partial sum.
Repeated probe rows still contributed once per match. A missing proof or
a potentially failing projection kept the original plan. The change was
in shared execution and used the existing readers and aggregate state.

## What the fixtures demonstrated

On a separate large fixture, Q18 returned the same 48 groups. The
Parquet scan delivered 6,101,108 rows instead of 10,982,168. Direct
Vortex delivered 6,225,560 instead of 11,106,620. The difference on
each input is one 4,881,060-row pass. Peak reserved bytes fell from
687,432,805 to 610,663,309 on Parquet and from 635,919,750 to
597,648,382 on Vortex. These counts measure rows delivered to the
plan and reservations. They cannot establish physical reads or RSS.

| Q18 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 430.143 | 2130.833 | 505.368 | 412.270 |
| Trial | 275.529 | 2176.664 | 418.637 | 264.473 |

Parquet Q18 saved 154.614 engine ms. Only 12 of the other 110 Parquet
cases improved on the engine clock. Direct Vortex Q18 took 45.832 ms
more. This single observation cannot assign changes in unrelated
statements to the new rule. Check the work in the first scan and the
grouped reduction before trying another way to skip the second pass.

## Verification

The same build passed six independent queries on each input, 128
randomized comparisons, 138 Python tests, 3,449 workspace tests,
strict Clippy, formatting and 37 repository checks. Separate tests
covered duplicate keys, grouping by a different outer column and
validation of invalid values on rejected rows. The cast check verified
all 13 buckets on each input. Replaying the report reproduced all
three output files byte for byte. CSV, TSV and Avro stayed paused.
