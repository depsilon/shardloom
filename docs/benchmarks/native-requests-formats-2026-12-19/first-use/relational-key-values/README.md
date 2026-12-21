# Compare and hash relational keys without copying their values

**Keep `1118f3395`.** The original 489 workflows fell from 24.082950
to 23.898355 seconds. Joins, grouped aggregation and sets saved a
combined 0.291239 seconds inside the engine. They use the same native
key owner across readers and public entry points.

## What the key owner avoided

A text or binary comparison now resolves each position once and borrows
its bytes. Hashing takes the same validated slice. Integer equality and
hashing use the exact signed or unsigned value from the numeric owner.
Mixed numeric comparisons retain their existing rules. The owners still
check dictionary codes, validity, bounds and cancellation.

The [focused test](../../../../../shardloom-vortex/src/local_primitives/native_relational_typed_keys_tests.rs)
compares nullable integers, text and dictionary values, including a long
label, an empty string and a NUL byte. On that fixture the counts moved
from 18 to 12 position lookups, one to zero temporary byte buffers and
six to zero integer cells. Separate cases check all eight integer widths,
hash tags and an invalid dictionary code opposite a null. Observation
counters are absent from the measured release.

## What changed in the complete run

All values are sums in seconds. The original 489 include twelve controls.
They determine retention. The remaining 636 requests check how the same
build behaved on four additional inputs.

| Requests | Parent engine | Current engine | Parent workflow | Current workflow |
| --- | ---: | ---: | ---: | ---: |
| Joins, including multiway (102) | 4.423330 | 4.315421 | 6.952487 | 6.868579 |
| Grouped aggregation (90) | 2.455347 | 2.352698 | 4.627536 | 4.545024 |
| Sets (36) | 1.074877 | 0.994196 | 1.963743 | 1.892515 |
| Other requests and controls (261) | 4.865294 | 4.858644 | 10.539184 | 10.592235 |
| **Original 489** | **12.818847** | **12.520958** | **24.082950** | **23.898355** |
| Additional 636 | 48.073652 | 47.749184 | 106.248326 | 106.747997 |
| **All 1,125** | **60.892500** | **60.270142** | **130.331276** | **130.646351** |

The 318 matched workflows saved 0.127931 s and the 159 prepared Vortex
workflows saved 0.056541 s. Just 129 of the 489 workflows improved
individually. Setup rose by 0.071259 s across the 489. Request 709, a
million-row full outer join, added 0.009823 s in the engine. Removing
the first CLI launch for sensitivity would leave the same decision.

The 1,125 workflows together rose by 0.315075 s. CSV alone rose by
0.883546 s. Its collection time outside the engine grew from 44.236243
to 45.301788 s while its engine time fell by 0.087229 s. The reader
counters were unchanged. One observation per request cannot establish
the cause of that movement.

## Same 159 requests per column

The [original parent](../report-owners/README.md) supplies the 489,
ORC and direct Vortex observations. The [calendar](../../reader-validation/calendar/README.md)
and [byte length](../../reader-validation/avro-bytes/README.md) changes
supply the latest CSV and Avro controls. The candidate includes both.
Each column sums a single execution of each request before rounding.
The saved Polars adapter exposes only the public clock for collection.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.697 | 2.695 | 2.715 | 2.697 | 2.699 | 2.694 | 2.698 |
| Engine execution | Unavailable | 3.868 | 3.566 | 10.239 | 4.798 | 27.642 | 5.071 | 5.070 |
| Other work inside `collect()` | Unavailable | 1.166 | 0.922 | 45.302 | 0.923 | 0.914 | 0.985 | 0.999 |
| **Public `collect()`** | **2.043** | **5.034** | **4.487** | **55.540** | **5.720** | **28.556** | **6.055** | **6.069** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.016 | 0.017 | 0.021 | 0.022 |
| **Complete workflow** | **9.126** | **7.748** | **7.200** | **58.273** | **8.433** | **31.272** | **8.770** | **8.789** |

## Verification

The [receipt](runs.json) identifies the binaries, dependency inventory,
control, build and results. Two workers and a 2 GiB grant applied to
each request. All 1,125 answers matched under the frozen comparison,
including 21 fields with numeric tolerances. There was no execution
fallback. All [80 supplementary files](candidate/sources.csv) matched
their retained controls byte for byte. The offline audit initially used
the preceding trial's seal. Replaying with the seal in the admission
record verified every original packet without re-executing a query.

Formatting, Clippy, 3,442 workspace tests, 5,300 Vortex feature tests
(42 ignored), 1,409 CLI tests, 135 debug and 113 optimized key tests
passed. The installed Python wheel passed 646 tests. The package
dry run supplied the required transcript for the public API checks.
The receipt includes source suite skips, 343 declarations, 18 installed
declaration pairs and 560 public outcomes. The additional inputs passed
212 controls. Source preparation stays outside the query clocks.

The [offline verifier](../verify_first_use.py) recomputes the table and
lists each slower request by clock.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --relational-key-values --regressions
```
