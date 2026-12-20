# Named join declarations

**Drop `dbbb8c5a4`. Keep [the window build](../window-declarations/README.md)
at `86a8fa39c`.** Complete workflow across all 489 rose 0.235171 s
(0.90%). Both engine cohorts rose. All 1,125 answers passed. The
retained runtime and public API stay unchanged.

## What the trial tested

The candidate sent explicit equality keys and qualified output names
from DataFrame joins to the existing Rust logical binder. It constructed
the same projection and join scopes as the portable SQL. Raw predicates,
correlated inputs and as-of joins kept their SQL declarations. An
additional change loaded the Python join helpers on first use. Each
action continued through one bound plan and the same execution providers.

For the 47 DataFrame shapes per format, SQL declarations fell from
58 to 45 and the SQL text fell from 6,351 to 4,048 characters. The
13 join shapes accounted for the difference, with 28 calls reduced to
15. Each format kept 145 other typed stages. The 13 new typed joins
included two additional stages for the two star shapes. There were
no changes to the 343 declaration fingerprints or the 28 private
window declarations.

All 18 installed-package controls agreed on fields, source references
and repeated binding. The amount of Python source loaded through
the first binding varied by operation. The top-level DataFrame join
loaded 5,129 more bytes. The scan with a sum loaded 7,128 fewer,
top-K loaded 7,312 fewer and the three corresponding SQL requests
each loaded 6,089 fewer. These counts describe imported files.
They do not isolate the time spent in the binder.

## Decision in seconds

Public collection includes engine execution. Add setup, public
collection and delivery once to obtain workflow. The comparison uses
the unrounded measures. The three groups below the total partition
the 489 requests.

| Clock | Parent | Candidate | Change | Faster of 489 |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 9.946995 | 9.984751 | +0.037755 | 250 |
| Engine execution | 13.132372 | 13.299916 | +0.167544 | 98 |
| Other work inside `collect()` | 3.136592 | 3.161868 | +0.025276 | 138 |
| Public `collect()` | 16.268963 | 16.461784 | +0.192821 | 106 |
| Result delivery | 0.058690 | 0.063285 | +0.004595 | 39 |
| Complete workflow | 26.274649 | 26.509820 | +0.235171 | 138 |

| Requests | Engine change | Workflow change | Faster workflows |
| --- | ---: | ---: | ---: |
| Matched files (318) | +0.120188 | +0.166208 | 82 |
| Prepared Vortex (159) | +0.046716 | +0.066197 | 55 |
| Interface controls (12) | +0.000640 | +0.002766 | 1 |

For the 102 DataFrame requests in the `joins` and `multiway_joins`
families, work inside collection outside the engine fell 0.022903 s.
Setup rose 0.068355 s and engine time rose 0.080010 s. Workflow rose
from 7.505017 to 7.631529 s. Only six of the 102 finished sooner.
These 102 overlap the populations above. The median setup across
all 459 DataFrame actions rose from 20.764 to 21.195 ms. The other
357 DataFrame actions saved 0.033218 s of setup in aggregate.

CLI join 795 was first on both builds. Its time inside collection
outside the engine rose from 23.229 to 24.188 ms. The entire request
added 0.001450 s, leaving a 0.233721 s increase for the other 488.
Keep all 489 in the decision. This paired observation cannot attribute
the increase to an individual change. A future trial would need to
remove setup work as well as SQL construction.

## Candidate and saved comparison

Each column covers the same 159 logical workloads in seconds. The
12 interface controls are separate. Polars has no comparable engine
clock. The prepared inputs exclude ingest. Delivery includes conversion
to the requested result representation.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 3.297 | 3.300 | 3.315 | 3.287 | 3.322 | 3.285 | 3.291 |
| Engine execution | Unavailable | 4.055 | 3.863 | 10.677 | 7.425 | 29.432 | 5.378 | 5.364 |
| Other work inside `collect()` | Unavailable | 1.173 | 0.927 | 57.739 | 0.936 | 0.937 | 1.002 | 0.999 |
| **Public `collect()`** | **2.043** | **5.229** | **4.790** | **68.416** | **8.361** | **30.369** | **6.379** | **6.362** |
| Result delivery | 7.032 | 0.018 | 0.019 | 0.019 | 0.018 | 0.019 | 0.023 | 0.023 |
| **Complete workflow** | **9.126** | **8.544** | **8.109** | **71.749** | **11.667** | **33.711** | **9.687** | **9.676** |

## Verification

[The record](runs.json) pins the previous 489 and this candidate's
1,125 observations. One isolated pass used two workers, a 2 GiB
limit and a 120 s timeout per request. The first 489 determined
retention. The 636 CSV, ORC, Avro and direct Vortex calls extend
coverage. Each request ran once in a new CPython 3.13.13 process
on Apple M5 arm64 macOS. The 318 Polars observations were reused.
Keep the original failures on 789 and 792. Direct Vortex 794 returned
31 rows. All 159 answer groups agreed across the seven inputs and all
121 shared work fields matched across five public entry points for
join, top-K and window. No fallback or external engine ran.

The extension and executable came from `9743b91bd` and changed
together. Both builds used matching release commands, linkage and
992 dependency files from 41 artifacts. Preparation and independent
readback stayed outside timing. The offline pairing check initially
ran before the surface and clock exports existed. It passed after
both exports completed without rerunning any queries.

Local checks included 560 small surface controls, 212 format checks,
647 installed-wheel tests with zero skips, 3,436 workspace tests,
1,408 release-feature CLI tests, formatting and Clippy. The source
core suite reported 81 skips. The release dry run used a clean virtual
environment and skipped Conda. The rejected source commits remain
local. Reproduce all clocks and regressions from the compact evidence
without rebuilding either binary. Complete resource and answer replay
also requires the local archives.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --join-declarations --regressions
```
