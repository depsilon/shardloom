# Decimal reductions on selected join positions

[Full timing tables](timings.md) · [Individual requests](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Timing inconclusive for `5251eed7f`.** All 444 answers verified. The
[ordered witness build](../shared-witness-index/README.md) remains the
reference. Keep this trial out of performance decisions and rankings.

On December 24 at 22:11:38 UTC, the maintainer reported concurrent
work for at least the preceding 30 minutes. The Parquet run finished
five seconds before 21:41:38. The start of the competing work is unknown.
Treat all four columns as potentially affected. The supervisor reported
no guard failures during those runs, but it checks a finite set of
process names. Neither the direction nor the size of any effect is known.

The [receipt review](timing-review.json) ties each interval to the original
report by SHA-256. The automatic `drop` and the measurements below are
preserved as recorded. The grouped partial run ended at 21:04:05 UTC,
and the retained build ended at 18:01:35 UTC.

| Input | Admission, UTC | Completion, UTC |
| --- | ---: | ---: |
| Parquet | 21:41:05 | 21:41:33 |
| Direct Vortex | 21:41:35 | 21:42:13 |
| ORC | 21:42:14 | 21:42:48 |
| Arrow IPC | 21:42:51 | 21:43:22 |

## Original observations

Each input ran once, with the existing competitor results and unchanged
worker and memory limits.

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

In a separate fixture on each format the reduction used 131,120 matched
rows with zero batch declines. The direct chain built its indexes
without passing the restriction from a later join to an earlier
input. The Parquet fixture indexed 279,756 keys, up from 273,075. On
direct Vortex the nation and supplier scans delivered 25 and 8,300 rows
instead of 5 and 1,639. Those differences account for 6,681 additional
rows. Parquet still replayed 672,330 rows. Those counters establish that
the trial lost a build restriction. The cost of that change remains open.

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
