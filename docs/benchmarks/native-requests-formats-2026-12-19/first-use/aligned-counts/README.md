# Align overlapping integer count ranges

**Drop `cf4da6040` and retain [`346ba30cc`](../nullable-matches/README.md).**
All three five-million-row counts improved. The original 489 workflows
together took 0.043791 s longer. Their engine total fell 0.016909 s.
The prepared group rose on both clocks. Excluding only the first CLI
launch still gives a 0.044397 s workflow increase.

## What changed

The [existing count merge](../../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_count_owners.rs)
ranks each completed count after both worker ranges contribute. The trial
aligned its two padded integer directories once. It visited the nonoverlapping
ends separately and each shared slot once, without a new buffer. It still
checked both contributions before ranking a key and used the original
encounter order for ties. A missing slot and a present group with no
non-null measures stayed distinct.

On a fixture with 2,048 groups per range and 1,024 shared keys, the two
directories needed 3,328 slot visits instead of 4,608. All 3,072 completed
keys were eligible and 37 winners were retained. Separate tests covered
gaps, adjacent and nested ranges, widely separated signed extremes, the
unsigned limit, cancellation, rejected plans and overflow on losing keys.
These counters ran only in tests.

## Did the target improve?

Each row below uses the engine clock. The three large requests are part of
the twelve counts. The other 477 complete the original set.

| Requests | Parent seconds | Candidate seconds | Faster |
| --- | ---: | ---: | ---: |
| 742, Parquet | 0.234273 | 0.217330 | 1 of 1 |
| 750, Arrow IPC | 0.205875 | 0.187591 | 1 of 1 |
| 789, prepared Vortex | 0.213001 | 0.194410 | 1 of 1 |
| Five-million-row counts | 0.653150 | 0.599331 | 3 of 3 |
| High-cardinality counts | 0.754543 | 0.689769 | 10 of 12 |
| Other original requests | 11.934321 | 11.982186 | 193 of 477 |

The twelve workflows saved 0.063914 s and the other 477 added 0.107705 s.
One pass cannot attribute movement outside the affected work to the merge.
The change is worth revisiting if a later design can avoid reading the empty
slots too. The decision sample and the baseline remain fixed.

## Public comparison

Seconds for each set of 159 requests on the tested candidate. The saved
Polars Parquet results are unchanged. Polars exposes no separate engine
clock. Direct Vortex reads new files. Prepared Vortex reads the original
retained files. Neither column includes preparation.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.978 | 2.968 | 2.965 | 2.963 | 2.962 | 2.962 | 2.960 |
| Engine execution | Unavailable | 3.956 | 3.668 | 10.286 | 4.904 | 29.006 | 5.060 | 5.032 |
| Other work inside `collect()` | Unavailable | 1.163 | 0.916 | 56.559 | 0.931 | 0.926 | 0.997 | 0.988 |
| **Public `collect()`** | **2.043** | **5.118** | **4.584** | **66.845** | **5.836** | **29.931** | **6.057** | **6.020** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.016 | 0.017 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **8.113** | **7.568** | **69.828** | **8.815** | **32.911** | **9.041** | **9.001** |

| Scope | Parent workflow (s) | Candidate workflow (s) |
| --- | ---: | ---: |
| Original 489 including 12 controls | 24.810008 | 24.853798 |
| First CLI launch excluded, sensitivity only | 24.765810 | 24.810207 |
| Four additional formats, 636 | 120.719473 | 120.595237 |
| All 1,125 | 145.529480 | 145.449035 |

The supplementary improvement came from Avro, which fell from 33.040523
to 32.910561 s. The CSV, ORC and direct Vortex workflows all increased.
These observations stay separate from the 489 decision requests.

## Verification

[Paired receipts](runs.json) identify both release binaries, the same
Python source, package inventory, answer digests and the retained control.
All 1,125 requests completed once with two workers and a 2 GiB grant.
All answers matched, including the 21 fields with explicit tolerance.
No fallback or external comparator ran. All 80 additional inputs matched
the immediate parent byte for byte. The [original source inventory](candidate/sources.csv)
also records the older writer comparison, where 16 of 20 direct Vortex
files matched.

Formatting, Clippy and 3,442 workspace tests passed. Feature checks passed
1,406 CLI and 5,293 Vortex tests with 42 ignored in the latter suite.
All four focused debug tests and all three applicable optimized tests passed.
The fourth requires debug counters. All 646 wheel tests ran without skips.
The separate source suites record their skips in the receipts. The checks
included 343 declarations, 28 typed windows, 560 surface results and
18 installed wheel pairs.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --aligned-counts --regressions
```

The [offline verifier](../verify_first_use.py) checks the retained parent,
source identities, paired clocks and slower requests. Full answer replay
also needs the archived local packets.
