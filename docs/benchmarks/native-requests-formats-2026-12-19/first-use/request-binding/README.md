# Request binding and first-use decisions

**Drop `8b648806f`.** Keep [the previous build](../row-delivery.md)
and both native references. Against `6094f36f3` setup improved on
475 of 489 requests and the complete workflow improved on 403. Across
all 489 together the workflow took **0.402036 s longer**. The
[separate setup analysis](../setup-profile/README.md) breaks down
source, wheel, first call, repeated declarations and delivery on the
retained build.

## What changed

The candidate combined one pass over raw SQL fragments, grouped
registration of deferred methods and fewer native projection-name
lookups. For 47 DataFrame declarations per input the tokenizer ran
161 times instead of 2,228, with the same 161 validations. Source name
lookups fell from 134 to two. The simple declaration loaded 19 modules
and 21 dataclasses on both sides. Its source files shrank from 361,049
to 341,624 bytes. These are work counts. They assign no measured speedup
to any one change.

All 343 declarations and 105 binding controls matched. Additional
checks compared 4,670 expressions and 14,010 strict error outcomes.
The installed native suite passed 638 tests with no skips. Workspace
formatting, Clippy and 3,436 tests passed. The [record](runs.json)
links the retained candidate's 489 packets to the new candidate's 1,125
complete observations. Both use byte-identical native extension and CLI
files with identical dependency contents and checks. Environment paths
differ in the two raw inventories. The normalized inventory covers
992 files from 41 artifacts.

## Decision on the full 489

Seconds. The three rows below the total partition the decision population.
Keep the CLI observation and the two engine increases.

| Requests | Setup before | Setup after | Engine change | Workflow change |
| --- | ---: | ---: | ---: | ---: |
| All 489 | 11.556064 | 11.277622 | +0.283689 | +0.402036 |
| Matched 318 | 7.627919 | 7.454365 | +0.133167 | −0.146529 |
| Prepared 159 | 3.816653 | 3.713894 | +0.145941 | −0.014358 |
| Interface 12 | 0.111492 | 0.109363 | +0.004581 | +0.562923 |

Engine execution went from 13.033424 to 13.317113 s. Public `collect()`
went from 16.368380 to 17.042863 s and delivery from 0.059236 to
0.065231 s. The complete workflow went from 27.983679 to 28.385715 s.
Among the 459 DataFrame requests 448 had faster setup. The median
fell from 24.442 to 23.831 ms. For CLI SQL join 795 the public call
went from 0.022662 to 0.585777 s. Its engine time rose by 0.004261 s.
Most of that public difference lies outside execution. The native
binaries match. The observations cannot identify its cause.

## Dropped build by input

Seconds per 159 requests. Interface controls are separate. CSV, ORC,
Avro and direct Vortex are supplementary. The saved Polars Parquet
column is the only comparator shown. No Polars engine clock is available.
Do not substitute these columns for the retained build.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 3.712 | 3.743 | 3.730 | 3.742 | 3.678 | 3.677 | 3.714 |
| Engine execution | Unavailable | 4.058 | 3.849 | 10.485 | 7.356 | 29.227 | 5.305 | 5.389 |
| Other work inside `collect()` | Unavailable | 1.178 | 0.934 | 57.524 | 0.948 | 0.908 | 0.985 | 1.003 |
| **Public `collect()`** | **2.043** | **5.236** | **4.782** | **68.010** | **8.304** | **30.135** | **6.290** | **6.392** |
| Result delivery | 7.032 | 0.018 | 0.020 | 0.021 | 0.020 | 0.019 | 0.022 | 0.024 |
| **Complete workflow** | **9.126** | **8.966** | **8.545** | **71.760** | **12.066** | **33.832** | **9.988** | **10.130** |

Run the [verifier](../verify_first_use.py) offline to check hashes,
request identities, source equivalence, clocks, retention and every
increase. Complete answer reconstruction requires the local packets.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --request-binding --regressions
```
