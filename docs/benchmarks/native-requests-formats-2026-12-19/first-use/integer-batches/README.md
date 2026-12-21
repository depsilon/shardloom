# Visit exact integer keys once per batch

**Retain the [report and command build](../report-owners/README.md).**
In trial `10a2bad72`, nine of twelve high-cardinality count requests
used less engine time. The remaining 477 requests cost an additional
0.172330 s across their complete workflows. All 489 together rose from
24.082950 to 24.238287 s. Excluding the first CLI launch would leave
the same decision.

## What changed

The trial borrowed the integer column slices once per batch. Each
row supplied its exact key to the grouping directory and any direct
filtered sets. Misses still had to pass selection and ordinal checks
before insertion. The same visitor ran when merging worker partials.
Validity stayed per column and row order stayed unchanged.

On a separate parallel count fixture, the seed visited 2,048 keys and
workers visited the next 63,488. Merging partials visited 4,096 more.
The tests covered nulls, repeated keys, failed admission, inconsistent
batch lengths and cancellation. These counters did not run during
the timed comparison.

| Requests | Parent engine (s) | Trial engine (s) | Parent workflow (s) | Trial workflow (s) |
| --- | ---: | ---: | ---: | ---: |
| High-cardinality counts (12) | 0.758256 | 0.739667 | 1.052283 | 1.035290 |
| Of those, five million rows (3) | 0.655579 | 0.640205 | 0.739583 | 0.724155 |
| Other original requests (477) | 12.060591 | 12.153545 | 23.030667 | 23.202997 |
| **Decision set (489)** | **12.818847** | **12.893213** | **24.082950** | **24.238287** |
| Additional inputs (636) | 49.367658 | 49.499174 | 120.049253 | 119.801275 |
| All requests (1,125) | 62.186505 | 62.392387 | 144.132203 | 144.039562 |

CSV collection outside the engine fell from 56.989321 to 56.554519 s.
That movement exceeds the saving across all 1,125 requests. The reader
was unchanged and one pass cannot establish a cause for that movement.
Use the original 489 for the shared change. Keep all twelve interface
controls in that decision.

## Observations

Each input column totals 159 workflows in seconds. The saved Polars
Parquet results expose only the public collection clock for that stage.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.695 | 2.696 | 2.711 | 2.697 | 2.698 | 2.698 | 2.692 |
| Engine execution | Unavailable | 4.000 | 3.722 | 10.337 | 4.936 | 29.002 | 5.224 | 5.155 |
| Other work inside `collect()` | Unavailable | 1.158 | 0.915 | 56.555 | 0.937 | 0.931 | 1.001 | 0.988 |
| **Public `collect()`** | **2.043** | **5.158** | **4.636** | **66.891** | **5.873** | **29.933** | **6.225** | **6.143** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.017 | 0.018 | 0.022 | 0.021 |
| **Complete workflow** | **9.126** | **7.871** | **7.349** | **69.621** | **8.586** | **32.649** | **8.945** | **8.857** |

## Verification

The [receipt](runs.json) pins both native artifacts, the retained parent,
the candidate and each set of observations. Every request ran once in
isolation with two workers and a 2 GiB grant. All 1,125 results matched,
including 21 fields covered by tolerances. No fallback ran. The
[80 additional inputs](candidate/sources.csv) matched their controls
byte for byte.

Formatting, Clippy, 3,442 workspace tests, 5,294 Vortex feature tests
(42 ignored), 1,406 CLI tests, 78 focused debug tests and 64 optimized
tests passed. The installed wheel passed 646 tests. Other checks covered
18 installed declaration pairs, 343 declarations and 560 public outcomes.
The receipt records skips in the source suites.

Recalculate the paired results with the [offline verifier](../verify_first_use.py).

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --integer-batches --regressions
```
