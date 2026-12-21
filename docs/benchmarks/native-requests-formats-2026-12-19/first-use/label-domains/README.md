# Check selected values in larger Vortex dictionaries

**Keep [the current implementation](../report-owners/README.md).** Trial
`dac3ffe3a` reduced engine time by 0.012185 s on the original 489
requests. Setup rose by 0.076998 s and complete workflow rose from
24.082950 to 24.167929 s. The first CLI launch stayed in the total.
The remaining 488 workflows also rose, from 24.040425 to 24.125701 s.

## What changed

The [selected code proof](../selected-codes/README.md) already checks
referenced labels in order. The trial increased the exact bitmap from
1,024 to 4,096 entries. A dictionary larger than the selection needed
resident views and at least half of the code rows selected. Checking
eligibility never opened a cold or failed shared value.

A separate join fixture selected 2,009 of 2,048 rows from a dictionary
of 3,000 labels. Forward and reverse selections touched five distinct
codes and gathered neither codes nor views. Tests exercised nulls,
malformed values, cancellation, memory pressure, and the limit at
4,096 and 4,097 labels. Keep the existing limit in production.

Engine time across 102 joins fell from 4.423330 to 4.402272 s. Only
32 improved. On request 791 it fell from 0.709271 to 0.690813 s for
prepared Vortex and from 0.688915 to 0.687867 s for direct Vortex.
The timed requests had no additional counters to show which
dictionaries qualified or to explain the difference.

## Observations

Each column totals 159 requests in seconds. The saved Polars Parquet
results have no comparable engine clock. The twelve interface controls
are included once in the 489 decision below.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.697 | 2.700 | 2.702 | 2.695 | 2.697 | 2.696 | 2.698 |
| Engine execution | Unavailable | 3.966 | 3.692 | 10.239 | 4.903 | 28.984 | 5.186 | 5.132 |
| Other work inside `collect()` | Unavailable | 1.162 | 0.916 | 56.223 | 0.924 | 0.919 | 0.989 | 0.989 |
| **Public `collect()`** | **2.043** | **5.127** | **4.607** | **66.462** | **5.827** | **29.903** | **6.175** | **6.122** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.017 | 0.018 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **7.841** | **7.325** | **69.182** | **8.538** | **32.617** | **8.892** | **8.841** |

| Candidate minus parent in seconds | Engine | Complete workflow |
| --- | ---: | ---: |
| Parquet and IPC (318) | +0.015179 | +0.090577 |
| Prepared Vortex (159) | −0.027263 | −0.003947 |
| Interface controls (12) | −0.000101 | −0.001651 |
| **Decision set (489)** | **−0.012185** | **+0.084979** |
| Additional inputs (636) | −0.056398 | −0.819727 |
| All requests (1,125) | −0.068583 | −0.734748 |

Across all seven inputs and the controls, workflow fell from 144.132203
to 143.397455 s. CSV collection outside the engine alone fell from
56.989321 to 56.222807 s. The CSV reader was unchanged. This single
pass cannot attribute the CSV movement to dictionary validation.

## Verification

The [receipt](runs.json) pins both native binaries, the retained parent,
the candidate and all observations. Each request ran once in isolation
with two workers and a 2 GiB grant. All 1,125 answers agreed, including
21 tolerance fields. No fallback ran. The [80 additional inputs](candidate/sources.csv)
matched their controls byte for byte.

Formatting, Clippy, 3,442 workspace tests, 5,296 Vortex feature tests
(42 ignored), 1,406 CLI tests, 10 focused debug tests and 9 optimized
tests passed. The installed wheel passed 646 tests. Other checks covered
18 installed declaration pairs, 343 declarations and 560 public outcomes.
The receipt records skips in the source suites.

Recompute the paired timings and decision with the [offline verifier](../verify_first_use.py).

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --label-domains --regressions
```
