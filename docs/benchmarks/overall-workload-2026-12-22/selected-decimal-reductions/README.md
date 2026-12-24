# Decimal reductions on selected join positions

[Full timing tables](timings.md) · [Individual requests](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `5251eed7f`.** All 444 answers verified. The 111 Parquet workflows
took 334.960 ms more than the [ordered witness build](../shared-witness-index/README.md).
The direct Vortex workflow improved by 10.344 ms. Keep the ordered
witness build as the reference. Each input ran once, with the existing
competitor results and unchanged worker and memory limits.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10.161700 | 10.481741 | 10.555496 | 10.890456 |
| Direct Vortex | 18.798975 | 18.780960 | 19.313728 | 19.303384 |
| ORC | 14.508988 | 14.912034 | 14.892183 | 15.310343 |
| Arrow IPC | 9.659888 | 10.523203 | 10.044028 | 10.927112 |

## What changed

The trial let aggregate functions consume matched decimal values from
either side of a join. It kept the existing nullable match positions,
coefficient precision checks and wide integer sums. A resident Vortex
decimal slice lent its values and validity together.

| Q02 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 346.613 | 694.812 | 350.694 | 355.972 |
| Trial | 464.926 | 718.962 | 441.989 | 453.486 |

Q02 contributed 118.413 ms of the Parquet workflow increase. In a
separate fixture on each format the reduction used 131,120 matched
rows with zero batch declines. The direct chain built its indexes
without passing the restriction from a later join to an earlier
input. The Parquet fixture indexed 279,756 keys, up from 273,075. On
direct Vortex the nation and supplier scans delivered 25 and 8,300 rows
instead of 5 and 1,639. Those differences account for 6,681 additional
rows. Parquet still replayed 672,330 rows. This identifies a lost
optimization. It does not establish how much time the extra work cost.

Before another trial, preserve the validated build restrictions used by
ordinary joins, check the number of rows presented to each stage, and
avoid repeated probes before changing how decimals are represented.

## Verification

The build passed 3,449 workspace tests, 138 Python tests, formatting,
strict Clippy and 37 repository checks. Focused coverage included nulls,
duplicate matches, precision failures, outer misses and exact cancellation
when intermediate subtotals exceeded signed 128-bit storage. All 128
independent decimal comparisons matched, including empty join results.
Six additional queries verified on each input. An initial ORC check
expected the preceding discarded Q18 optimization. That check stopped
after verifying the Q18 result. The corrected fixture checked the
selected decimal reduction and completed all six queries. It ran
separately from the scored requests.

The cast check verified all 13 buckets on every input. Rebuilding the
report reproduced all three files byte for byte. CSV, TSV and Avro
stayed paused.
