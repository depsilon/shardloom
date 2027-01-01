# Native reservations by observation boundary

**Correction to the [initial 5B record](typed.md).** The original
[installed observations](typed-installed.csv) contain the lifetime peak of
a session pool. Fourteen of the 22 Parquet requests reported 1,130,040,348
bytes. All 22 allocation peaks differed. The repeated number gives no
per-query ownership guarantee. Original records and decisions are unchanged.

## What each observation establishes

| Observation in bytes | Boundary and interpretation |
| --- | --- |
| Session peak | Lifetime high-water mark of the pool, including preparation, previous requests, exports and retained results. |
| Allocation peak | High-water mark since the last successful configurable allocation admission, seeded with the surviving live reservations. Fixed pools retain their lifetime scope. |
| Execution peak | Allocation peak only for one verified, exclusive native collect with one admission. Includes in-call preparation. Ends before output conversion. |
| Retained before call | Live pool reservations at the caller snapshot. A session without a native owner starts without a pool. |
| Retained at start | Live balance captured under the pool lock at successful admission, when the allocation peak resets. Optional state may already have been released. |
| Incremental peak above start | Execution peak minus live start. This measures growth above a baseline. Eviction or release can hide replacement allocations. |
| Retained at completion | All pool reservations at the end of collect, including any prior owners, prepared state and current result. |
| Output retained | Only measured where the control can release every unrelated owner, check the result in isolation and confirm zero after its last reference drops. |
| Process RSS | Optional single process sample after the collection snapshot. Includes memory outside the pool. Prior allocations and the host allocator can affect it. |
| Untracked | The pool excludes envelope formatting and provider allocations that bypass the pool. Python objects, Arrow clients and other process overhead can remain live. Their exact contribution is unknown. |

A missing quantity stays unavailable. Subtracting a reservation from an RSS
sample would mix two accounting methods. The pool does not enforce a
whole-process RSS ceiling.

## Why the boundaries differ

[Configuring a grant](../../../../shardloom-exec/src/live_memory.rs) resets
the allocation high-water mark even if the grant size is unchanged. The
[operation controller](../../../../shardloom-vortex/src/resident_operation_resources.rs)
holds the exclusive admission through [native collection](../../../../shardloom-python/src/plan.rs).
The [frozen result](../../../../shardloom-python/src/result.rs) preserves
the [reported scopes](../../../../shardloom-cli/src/execution_resources.rs).
[Arrow export](../../../../shardloom-python/src/capsules.rs) can admit
another operation on the same pool.

The [diagnostic harness](../../../../benchmarks/traditional_analytics/query_surface/physical_parity.py)
uses one context per provider across the analytical requests and holds
the earlier Arrow results for comparison. Generated operator controls
have fresh contexts. The [boundary checks](../../../../benchmarks/traditional_analytics/query_surface/reservation_evidence.py)
compare live snapshots and frozen fields before any export. A changed
grant, additional execution, missing scope, skipped allocation sequence
or disagreement between the live and frozen fields invalidates the control. The harness owns the session exclusively.
A report without these boundaries cannot establish the execution peak.

The first replay assumed the caller snapshot still described the admitted
owner. Vortex Q06 refuted that assumption twice. It had 9,740,896 bytes
live before the call, an allocation peak of 7,342,627 and 6,317,584 live at
completion. These values describe different instants. Those attempts cannot
supply an execution start or an incremental peak. The pool now records the
balance together with its admission sequence. A denied grant advances
neither. The frozen result must agree with the live allocation and the
sequence must advance exactly once. Export is a later admission.

## Installed check at `615f1a9a9`

The [122 collection records](reservations.csv) cover 22 analytical and seven
generated requests on each of four inputs, plus six isolated range checks.
The [complete computation records](computation-v2.csv) retain all 72
counters for the 116 analytical and generated requests. The
[replay tests](../../../../python/tests/test_query_surface_evidence.py)
also read the earlier 54-counter record with its explicit version.
The fresh run matched every independent answer, including result order,
and preserved the earlier final group, ordinary joined row, direct
contribution and aggregate value populations. It collected no timings.

| Range input | Collection peak in each run | Session peak when second | Session peak when isolated | Isolated output |
| --- | ---: | ---: | ---: | ---: |
| 257 rows | 146,176 | 1,823,440 | 181,236 | 69,000 |
| 196,609 rows | 1,806,832 | 1,806,832 | 1,806,832 | 1,666,312 |

All figures are bytes. Each range started with 59,756 bytes live. Each
output was measured after dropping the plan and source, and released its
last reservation after verification. All six checks ended
with zero live bytes after release. The small request following the large
one kept a high session peak because the intervening export shared the pool.

In the corrected Vortex Q06 control the pre-call balance was 9,708,408.
The admission balance was 516,534, the collection peak 7,413,999 and the
increment above admission 6,897,465. The session peak was 124,860,391.
Parquet Q09 reached 1,130,040,348 and the same session peak appeared on
13 later requests. For example Q22 peaked at 52,306,198 during collection.
Empty cells indicate an unavailable quantity. In particular, shared
sessions cannot attribute the entire closing balance to one result.
The final lease through spill, writing and downstream aliases needs
separate verification.

The source revision is `615f1a9a9d7a71ec2e876745cbf4819a2f428b57`.
These SHA-256 values identify the local observation build.

| Artifact | Digest |
| --- | --- |
| Python native library | `817bcc9006d882d88148716baf34e3f0727b58eb88cbbb47b1571cd5a5c31feb` |
| CLI | `a54cb7e70dc6b05f8765ae6d05c87917d48882ae863efd0fad9f5e97c1936f53` |
| Local macOS arm64 wheel | `de63da8d76b3271df35ac1d7d4e635265a23425f957647e7fc7c1193324ae1dc` |

## Reproduction

Use the [installed environment](README.md) from the same source revision.
Invoke `physical_parity.py --library "$LIBRARY" --reservations --observed
--out "$NEW_OUTPUT"` with the matching observation-enabled installed Python
and a fresh destination under the guarded local workspace. The control runs
a prepared range projection with a 64 MiB grant and two permitted workers.
It checks all output rows, releases the prepared plan and input, verifies
the isolated retained result and requires the live count to return to zero.
The reversed and isolated requests use new sessions.

The [validator](../../../../benchmarks/traditional_analytics/query_surface/evidence.py)
requires the complete computation record. The archived `computation-v1`
contains 54 counters. Series 5B recorded 72 in `computation-v2`.
[Series 5C](arithmetic.md) records 74 in `computation-v3`, adding tiled
and direct decimal rows. Earlier records leave those unavailable. The outer
`native_completed_v1` certificate retains its own version. Only explicit
archival checks select the old computation schema. Unknown, absent, duplicate,
noninteger and out-of-range counters cannot stand for zero. Disabled
instrumentation omits the record entirely.
