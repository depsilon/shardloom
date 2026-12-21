# Load Python operations when requested

**Retain `3ee483f20` over [`8ab8c06bb`](../worker-grants/README.md).**
Setup improved on 485 of the original 489 requests. Complete workflow
fell 0.424078 s with all 12 interface controls included. Both the
native extension and the CLI were byte-identical. Keep the worker
build as the native reference.

## What the first call loads

[LazyFrame](../../../../../python/src/shardloom/query.py) uses the existing
[method descriptor](../../../../../python/src/shardloom/_exports.py) for
join and set operations. A plain file query can bind and deliver rows
without loading either family, batch declarations, native inspection,
in-memory registration, write options or result export adapters.
[Function factories](../../../../../python/src/shardloom/functions.py)
load scalar, temporal and window declarations independently. Operations
still use the shared session, Rust binder, native execution and result
owners. No reader, SQL grammar or capability changed.

The [declaration check](../verify_declarations.py) saw 308,976 source
bytes in the join example, down from 326,264. Modules increased from
19 to 20 and the dataclass count stayed at 18. Across 18 installed
pairs covering SQL and DataFrame scans, joins and top-K through the
module, context and session, 17,061 to 26,678 fewer source bytes
belonged to modules loaded through first bind. Those are footprint
checks. They do not measure installed application speed.

[Public surface tests](../../../../../python/tests/test_public_exports.py)
cover lazy access, signatures, type information, pickle paths and
discovery. [Native binding tests](../../../../../python/tests/test_native_binding.py)
exercise initial and cached collection through delivery, then request
optional operations explicitly. All 343 declaration comparisons,
including 28 typed windows, kept their recorded digests.

## One pass against the retained control

Each column sums 159 requests in seconds. The 12 extra interface
controls appear only in the totals below. The Polars observations
are saved. There is no Polars engine clock. Engine execution and the
rest of public collection add up to `collect()`. Complete workflow
counts setup, public collection and result delivery once each.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.959 | 2.977 | 2.961 | 2.961 | 2.964 | 2.963 | 2.957 |
| Engine execution | Unavailable | 3.983 | 3.696 | 10.282 | 4.927 | 29.115 | 5.302 | 5.210 |
| Other work inside `collect()` | Unavailable | 1.159 | 0.920 | 56.062 | 0.924 | 0.917 | 0.989 | 0.989 |
| **Public `collect()`** | **2.043** | **5.142** | **4.616** | **66.345** | **5.851** | **30.032** | **6.291** | **6.199** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.016 | 0.017 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **8.118** | **7.611** | **69.323** | **8.828** | **33.013** | **9.274** | **9.177** |

| Original 489 | Worker build | Deferred operations | Faster requests |
| --- | ---: | ---: | ---: |
| Setup and declaration | 9.903162 | 8.983194 | 485 |
| Engine execution | 12.970169 | 12.909533 | 264 |
| Other work inside `collect()` | 3.137199 | 3.693984 | 323 |
| Public `collect()` | 16.107368 | 16.603517 | 288 |
| Result delivery | 0.057842 | 0.057583 | 306 |
| Complete workflow | 26.068372 | 25.644295 | 477 |

The 318 Parquet and IPC workflows fell 0.619901 s and prepared
Vortex fell 0.367702 s. The 12 interface controls added 0.563525 s.
The first CLI join alone spent 588.696 ms outside execution during
collection, up from 22.482 ms with the same executable. The cause
remains unknown. As a sensitivity check only, workflows excluding
that launch fell from 26.023470 to 25.031338 s. Median setup across
459 DataFrame requests fell from 20.743 to 18.989 ms.

The 636 additional workflows fell from 122.117015 to 120.438424 s
against the worker build. All 477 recorded source worker counts and
reader work counters matched. Direct Vortex engine time rose 0.031575 s.
The four inputs are separate checks outside the original 489 decision.

| All 1,125 | Worker build | Deferred operations | Faster requests |
| --- | ---: | ---: | ---: |
| Setup and declaration | 22.987866 | 20.831988 | 1,118 |
| Engine execution | 62.848710 | 62.535602 | 661 |
| Other work inside `collect()` | 62.217068 | 62.585643 | 815 |
| Public `collect()` | 125.065779 | 125.121245 | 714 |
| Result delivery | 0.131743 | 0.129485 | 820 |
| Complete workflow | 148.185387 | 146.082718 | 1,059 |

These single observations do not establish an engine improvement or
predict the effect on a long-lived Python process.

## Verification

The [receipt](runs.json) binds the source, native artifacts, answer
digests, 41 installed dependencies and pinned controls. One execution
per request used two workers, 2 GiB and the existing 120 s deadline.
All 1,125 requests matched the independent answers with 21 tolerance
fields and no fallback. Preparation and readback were outside the
clocks. The comparison preserved the two original failure observations.
There were 560 public controls, 212 format controls and 646 passing
installed tests without skips. Workspace formatting and Clippy passed,
as did all 3,442 default workspace tests.

Replay the arithmetic and list every increase without running queries.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --lazy-operations --regressions
```

The [offline check](../verify_first_use.py) verifies identities and the
paired records. Checking every returned value again requires the
original local packets.
