# Check when a group key sample can stop

**Drop the change from `45051d3b4`. Keep [`1090e1058`](../report-owners/README.md).**
Across the original 489 requests, complete workflow rose from 24.082950
to 24.109531 s. Engine time fell from 12.818847 to 12.754966 s and
public collection from 15.925468 to 15.868529 s. Setup added 0.084402 s
with unchanged Python sources. One pass cannot establish why it rose.
Removing the first CLI launch leaves a 0.026796 s increase across the
other 488. The [frozen comparison rule](../../../../skills/benchmarking.md#python-setup-on-the-frozen-request-series)
includes that launch and all eleven other interface controls.

## What the trial removed

The existing inline cache samples 256 keys and requires 32 hits. The
trial stopped on the 32nd hit or when the remaining rows could no
longer supply enough hits. It retained the original observation order
for fallible direct inputs, including a bad dictionary code in the last
position of either key. Already validated match positions needed only
33 or 34 lookups for one or two repeating keys. The sample could never
supply a group. The first real visit still had to establish it.

The 102 original joins saved 0.058617 s in the engine, including
0.037171 s across the three five-million-row joins. All three improved.
Prepared Vortex request 791 fell from 0.709271 to 0.685284 s. Direct
Vortex 791 rose from 0.688915 to 0.692980 s. Sample lengths come from
separate tests. The timed calls had no extra counters, so the join
difference cannot be assigned entirely to sampling.

## Observations

Each column totals 159 requests in seconds. Polars Parquet reuses
saved observations and has no comparable engine clock. Direct and
prepared Vortex use separate files. File preparation is excluded.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.700 | 2.705 | 2.711 | 2.697 | 2.697 | 2.697 | 2.698 |
| Engine execution | Unavailable | 3.937 | 3.664 | 10.246 | 4.876 | 28.879 | 5.167 | 5.137 |
| Other work inside `collect()` | Unavailable | 1.155 | 0.914 | 55.998 | 0.931 | 0.924 | 0.993 | 0.984 |
| **Public `collect()`** | **2.043** | **5.092** | **4.578** | **66.244** | **5.808** | **29.803** | **6.160** | **6.121** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.017 | 0.018 | 0.022 | 0.021 |
| **Complete workflow** | **9.126** | **7.809** | **7.300** | **68.974** | **8.522** | **32.518** | **8.879** | **8.840** |

| Population | Engine change (s) | Complete workflow change (s) |
| --- | ---: | ---: |
| Parquet and IPC (318) | −0.041023 | +0.033819 |
| Prepared Vortex (159) | −0.022582 | −0.005199 |
| Interface controls (12) | −0.000277 | −0.002039 |
| **Decision set (489)** | **−0.063881** | **+0.026581** |
| Further inputs (636) | −0.199517 | −1.157354 |
| All requests (1,125) | −0.263399 | −1.130773 |

The 1,125 workflows fell from 144.132203 to 143.001430 s. CSV alone
saved 0.992367 s, including 0.991099 s outside the engine in collection.
The CSV reader did not change. Keep this movement separate from the
join observation. Across the 459 original DataFrames, median setup rose
from 17.173 to 17.334 ms and total workflow rose 0.028575 s.

## Verification

One isolated execution per request used two workers and a 2 GiB grant.
All 1,125 answers agreed with the reference checks, including 21
tolerance fields. No fallback ran. The [receipt](runs.json) pins
the parent and candidate, both binaries and the archived observations.
All [80 additional files](candidate/sources.csv) matched their parent
byte for byte. Formatting and Clippy passed, along with 3,442 workspace
tests, 5,295 Vortex feature tests (42 ignored), 1,406 CLI tests and
33 focused checks in each of the test and release profiles. Checks
covered 646 installed tests, 18 installed declaration pairs, 343
declarations, 560 public results and all 4,663 indexed API entries.
See the receipt for skips in source suites.

Run the [offline verifier](../verify_first_use.py) to recompute the
decision, the six clocks, both Vortex join controls and regressions.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --key-admission --regressions
```
