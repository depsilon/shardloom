# Shared Python declarations on the existing Rust engine

**Retain `67b7d7c11`** against [`6094f36f3`](../row-delivery.md).
Across the 489 decision requests, setup fell by 1.607980 s (13.9%).
Collection grew by 0.838548 s and delivery by 0.000487 s. The complete
workflow fell by **0.768946 s (2.75%)**, with 466 requests faster.
The CLI and extension have identical digests on both sides. Preserve
the independent native references. Engine time rose in both main cohorts.

## What changed

The [context and session](../../../../../python/src/shardloom/_scope.py)
now create a file source and frame once, retain the session on that
source and initialize each registry only when used. [SQL declarations](../../../../../python/src/shardloom/_sql_sources.py)
bind the current catalog snapshot and explicit overrides once.
[Graph and mapping inputs](../../../../../python/src/shardloom/_native_inputs.py)
share file, table, range, batch and owned source argument construction.
Both enter the existing Rust session. Optional scalar operations, reports,
subprocess helpers, generated outputs and preparation state load on demand.

The [declaration check](../verify_declarations.py) matched all 343 structures.
The initial example loaded 328,319 bytes of Python source and defined
18 dataclasses, previously 361,049 bytes and 21. With a context those
figures were 425,938 bytes and 18, previously 555,302 bytes and 26.
These counts concern imports on these calls. The package itself gained
nine Python modules.

In separate installed checks, the old and new wheels each bound 18
declarations in fresh processes. Scan plus sum, join plus grouping and
top-K covered DataFrame and SQL at the top level, on a context and on a
session. All plan fields and source references matched. Declaring a new
frame on the same client made a fresh plan. Rebinding that frame returned
its plan. These checks performed no actions. They count work and carry
no timing score.

## Full decision

Elapsed seconds, with setup, public collection and delivery counted
once. Engine and other work are subdivisions of collection. Differences
use the underlying observations before rounding.

| Clock | Parent | Candidate | Change | Faster |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 11.556064 | 9.948083 | -1.607980 | 480 |
| Engine execution | 13.033424 | 13.115729 | +0.082305 | 230 |
| Other work inside `collect()` | 3.334956 | 4.091198 | +0.756243 | 7 |
| Public `collect()` | 16.368380 | 17.206928 | +0.838548 | 46 |
| Result delivery | 0.059236 | 0.059723 | +0.000487 | 195 |
| Complete workflow | 27.983679 | 27.214734 | -0.768946 | 466 |

| Population | Setup before | Setup after | Engine before | Engine after | Workflow change | Faster workflows |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Matched (318) | 7.627919 | 6.555322 | 7.773754 | 7.800767 | -0.925531 | 311 |
| Prepared Vortex (159) | 3.816653 | 3.287903 | 5.242697 | 5.293275 | -0.415643 | 151 |
| Interface controls (12) | 0.111492 | 0.104859 | 0.016973 | 0.021687 | +0.572228 | 4 |

The first two populations include 459 DataFrame requests. Their median
setup fell from 24.442 to 20.931 ms, with 458 faster. The median paired
change was −3.606 ms. Setup fell 1.599547 s and complete workflows fell
1.342892 s, with 451 faster. The one slower setup was request 0,
the first small deviation reduction, up 15.784 ms.

| DataFrame inputs | Requests | Median setup before, ms | Median setup after, ms | Workflow change, s |
| --- | ---: | ---: | ---: | ---: |
| small | 141 | 24.443 | 21.012 | -0.426820 |
| shuffled | 141 | 24.452 | 20.910 | -0.442780 |
| million | 141 | 24.415 | 20.941 | -0.370075 |
| scale | 36 | 24.398 | 20.761 | -0.103216 |

### Costs to keep visible

* Other time inside collection increased on all 459 DataFrame calls
  by a median of 0.395 ms and 0.182199 s in total. In the three installed
  top-level DataFrame examples the first bind loaded one additional
  module, `_native_inputs`. The combined source of that module and
  `_connected` grew by 4,871 bytes. The scored pass does not isolate
  compilation or attribute this increase to a specific module. Keep
  measuring through delivery.
* On CLI join 795, collection rose from 0.022662 to 0.595132 s. Only
  0.004559 s of the increase was inside the engine. The same slot took
  0.585777 s on the [dropped binding trial](../request-binding/README.md).
  This is the first CLI call of the 489. All three runs used identical
  executable content. File locations differed. The cause is unresolved.
  Keep every observation, including both slow launches.
* The [focused setup analysis](../setup-profile/README.md) measured the
  earlier retained code. Its installed and reused-client timings cannot
  be substituted for the fresh checkout clocks here. The benefit of the
  new code in a precompiled application has not been timed separately.

## Equal groups of 159

Each column covers the same 159 logical requests. The twelve interface
controls above are separate. The Polars column reuses the archived
Parquet observations. Compare like inputs and clock definitions.
Polars has no comparable engine-only clock. Delivery includes the
adapter's explicit conversion to the required result representation.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 3.268 | 3.288 | 3.285 | 3.273 | 3.279 | 3.289 | 3.288 |
| Engine execution | Unavailable | 4.007 | 3.794 | 10.331 | 7.372 | 29.149 | 5.407 | 5.293 |
| Other work inside `collect()` | Unavailable | 1.292 | 1.050 | 56.548 | 1.051 | 1.051 | 1.123 | 1.125 |
| **Public `collect()`** | **2.043** | **5.299** | **4.843** | **66.879** | **8.423** | **30.201** | **6.530** | **6.418** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.017 | 0.017 | 0.021 | 0.022 |
| **Complete workflow** | **9.126** | **8.584** | **8.148** | **70.182** | **11.712** | **33.497** | **9.840** | **9.728** |

## Verification and scope

One isolated pass on an Apple M5, arm64 macOS, CPython 3.13.13. The
[receipt](runs.json) pins the archived parent, 41 artifacts and 992
dependency files, both native binaries, 489 original and 636 additional
requests, two workers, a 2 GiB grant and a 120 s timeout. Each request
used a fresh process. No package bytecode, timed diagnostic hooks, extra
competitor executions, cache manipulation or retries were used.
The harness loads the extension and the result schema reader before
the setup clock. File preparation and readback are outside the table.

All 1,125 complete observations passed with the expected typed answers
and no external execution. All 159 answer groups agreed across inputs.
Each of the three five-surface checks matched all 121 common work fields.
The tests covered 105 surface and input controls, 212 format checks,
640 installed wheel tests without skips, and 3,436 workspace tests.
Formatting and Clippy passed. Preserve prior failures 789 and 792.
The local offline audit initially expected the previous trial's seal.
Pointing it to the seal in the pre-run admission record allowed the
same packets to pass all checks without a new execution.

The [offline verifier](../verify_first_use.py) checks the source and
runtime pairing, full population, matched clocks, acceptance and slower
requests. The local packet archive is required to repeat the full
answer and resource audit.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --thin-declarations --regressions
```
