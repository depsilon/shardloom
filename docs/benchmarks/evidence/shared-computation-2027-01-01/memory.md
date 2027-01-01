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
contains 54 counters. The current `computation-v2` contains 72. The outer
`native_completed_v1` certificate retains its own version. Only explicit
archival checks select the old computation schema. Unknown, absent, duplicate,
noninteger and out-of-range counters cannot stand for zero. Disabled
instrumentation omits the record entirely.
