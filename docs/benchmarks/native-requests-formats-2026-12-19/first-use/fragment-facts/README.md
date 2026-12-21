# Share lexical checks during request construction

**Drop `327eb7386` and keep [`346ba30cc`](../nullable-matches/README.md).**
The original 489 workflows rose 0.076248 s. Removing only the
first CLI launch as a sensitivity check still gives a 0.076612 s
increase. The four supplementary inputs improved by 0.336326 s.
Record both results and keep the original decision set fixed.

## What the trial removed

The Python adapter reused the stage's ordered names for an already
validated join projection. Plain ASCII identifiers still passed the
reserved-word rules. Other fragments reused one lexical pass across
top-level clause, separator and nested-expression checks. SQL text
and typed calls still went to the existing Rust binder.

Across 47 DataFrame shapes for a single input, setup made 13 tokenizer
calls instead of 156 and binding made 100 instead of 1,960. The same
145 typed calls and 58 SQL calls reached the binder. A separate comparison
checked 3,006 admissions, 3,006 names, 6,012 strict and nested checks,
21,042 phrase lookups and 2,420 join scopes against the parent.
Those checks explain the proposed mechanism. They carry no timing weight.

## One isolated pass

Each column sums 159 requests in seconds. The saved Polars Parquet
results expose no separate engine clock. Only the ShardLoom columns
were executed. The original 489 also include 12 interface controls.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.959 | 2.958 | 2.978 | 2.963 | 2.963 | 2.961 | 2.957 |
| Engine execution | Unavailable | 3.983 | 3.706 | 10.280 | 4.907 | 29.004 | 5.083 | 5.075 |
| Other work inside `collect()` | Unavailable | 1.145 | 0.902 | 56.399 | 0.904 | 0.900 | 0.969 | 0.973 |
| **Public `collect()`** | **2.043** | **5.128** | **4.608** | **66.679** | **5.811** | **29.904** | **6.052** | **6.048** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.016 | 0.017 | 0.021 | 0.022 |
| **Complete workflow** | **9.126** | **8.105** | **7.583** | **69.674** | **8.791** | **32.884** | **9.034** | **9.027** |

| Original 489 | Parent | Trial | Faster requests |
| --- | ---: | ---: | ---: |
| Setup and declaration | 8.950519 | 8.964645 | 210 |
| Engine execution | 12.688864 | 12.780746 | 157 |
| Other work inside `collect()` | 3.112858 | 3.081810 | 271 |
| Public `collect()` | 15.801721 | 15.862556 | 247 |
| Result delivery | 0.057767 | 0.059055 | 100 |
| Complete workflow | 24.810008 | 24.886256 | 231 |

The matched 318 and prepared 159 took 0.020422 and 0.054825 s
longer end to end. Median DataFrame setup went from 18.926 to
18.961 ms. The first CLI collection spent 23.178 ms outside the
engine, compared with 23.431 ms on the parent. Across all 1,125
requests setup rose 0.043255 s, public collection fell 0.304111 s
and the complete workflow fell from 145.529480 to 145.269402 s.
CSV and Avro account for 0.309230 s of savings. A single observation
on each of two byte-identical native builds cannot establish a change
in engine speed.

## Checks and replay

The [run receipts](runs.json) bind the trial to its parent's files,
native binaries and answers. All 1,125 answers passed, including 21
tolerance fields. No external engine executed a ShardLoom request.
All 80 supplementary files matched the immediate parent byte for byte.
The 16 direct Vortex files in the original admission count refer to an
older writer. The [paired source list](candidate/sources.csv) checks
all 20 against the retained build.

The first preflight refused to start while a compiler was active.
No requests had run. After it finished, the guard admitted one pass.
Workspace formatting, Clippy and 3,442 tests passed. The installed
wheel passed 647 tests without skips. The source checks preserved 343
declarations, 28 typed windows and 18 installed pairs. The receipt
lists optional skips in the separate source suites.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --fragment-facts --regressions
```

The [verifier](../verify_first_use.py) checks the compact results and
lists slower requests. Full answer replay requires the local packets.
