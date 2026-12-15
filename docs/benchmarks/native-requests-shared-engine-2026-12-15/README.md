<!-- SPDX-License-Identifier: Apache-2.0 -->

# Shared execution reduced engine time on both input sets

All 489 requests passed on local integration `b11de4c1d`. **Advance both
engine references** under the [complete-cohort rule](../../skills/benchmarking.md).
The clearest change in measured work was in Arrow IPC top-k. The engine
ranked all five million rows, then read payload from just eight batches.
Joins, windows and grouping still account for most of the difference
between the two public APIs.

## Engine execution

Each total sums one `engine_execution_seconds` measurement per request.
The [previous run](../native-requests-operators-2026-12-15/README.md) used
`6c52d0a85`. Prepared Vortex starts with existing files. The 12 extra
interface checks stay outside both totals.

| Input | Requests | Previous seconds | Current seconds | Change | Faster / slower |
| --- | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 159 | 16.395085049 | 11.954906827 | −27.08% | 115 / 44 |
| Parquet | 159 | 14.443974989 | 12.519980585 | −13.32% | 109 / 50 |
| **Same files combined** | **318** | **30.839060038** | **24.474887412** | **−20.64%** | **224 / 94** |
| **Prepared Vortex** | **159** | **25.366097453** | **22.940650539** | **−9.56%** | **125 / 34** |

The previous same-file run was above its [retained reference](../native-requests-scans-2026-12-15/README.md).
Against that reference, `70e1d4f32` at 28.974586042 s, the new total
is 4.499698630 s lower (15.53%). Of the 318 requests, 189 took less time
and 129 took more. The previous prepared run was the retained reference
for that cohort. Preserve all increases in [the individual observations](observations.csv).
No family or format was selected independently for acceptance.

## Rank first, read payload for the winners

Parquet and IPC used the same selection rule on these four requests.
Each returned 31 rows. Both formats visited every group for ranking,
then fetched the other fields only from groups containing winners.
The counters distinguish those two reads. A skipped payload batch
still contributed rank values.

| IPC slot | Rows ranked | Payload batches / total | Rows in those batches | Data bytes before → after | Metadata bytes before → after | Engine seconds before → after |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 593 | 1,000,000 | 6 / 123 | 49,152 | 69,615,934 → 19,689,136 | 5,312 → 272,960 | 0.227689625 → 0.013160083 |
| 739 | 5,000,000 | 8 / 611 | 60,224 | 348,068,250 → 85,520,640 | 17,024 → 1,346,560 | 1.860187834 → 0.056698209 |

Together these requests read 312,474,408 fewer data bytes and 1,597,184
more metadata bytes. Slots 517 and 751 on Parquet already had the same
group and row counts. The other 316 same-file requests retained all
published [work counters](work.csv). Those counters cannot attribute
the rest of the change to any one optimization. The single pass measured
the combined build.

## Public collection

The `collect()` clock starts after lazy declaration. The 318 pinned
Polars 2.1.0 observations use the same files. Polars supplies no comparable
engine clock. Prepared Vortex and the additional controls have no matched
Polars call.

| Input | Previous ShardLoom seconds | Current ShardLoom seconds | Saved Polars seconds | ShardLoom faster |
| --- | ---: | ---: | ---: | ---: |
| Arrow IPC | 17.127467 | 12.688530 | 2.328354 | 10 / 159 |
| Parquet | 15.420612 | 13.501636 | 2.042557 | 3 / 159 |
| Combined | 32.548080 | 26.190166 | 4.370911 | 13 / 318 |

ShardLoom took 5.99 times as long on this clock, down from 7.45.
Of the 21.819255 s net difference, ordinary joins accounted for
6.283487 s, windows for 5.820528 s and grouped aggregation for 4.904756 s.
Together that is 77.95%. Multiway joins are counted separately.

### Where to look next

- **Joins.** Prepared slot 791 took 6.341903291 engine seconds for
  4,901,137 matches. Across prepared joins, the engine recorded
  102,945,166 logical cell checks. Count physical validation and
  decoding separately before changing which checks an operator may omit.
- **Windows.** The five-million-row window took 2.043167125 s on IPC,
  2.048694167 s on Parquet and 2.015684292 s on Vortex. Trace partition
  assignment, order and selection in the common operator.
- **Grouping.** Check key lookup, retained state and merge work across
  cardinalities. Verify exact results and memory refusal on the same
  public requests.

## Verify without running queries

```sh
python3.13 -IB docs/benchmarks/native-requests-shared-engine-2026-12-15/verify.py
```

The [shared verifier](../verify_native_requests.py) checks the linked
manifests, the original 807 slots and both reference decisions. It
reconciles rank and payload bytes, visited groups, excluded groups and
winners across formats. Blank work fields mean no observation. The
[receipt](receipt-audit.json) points to the original frozen run in
`previous`. The [comparison](comparison.json) identifies the preceding
integration in `prior`.

All 10,311 result rows passed independent SQLite checks. Two variance
answers differed from the reference digest within the original tolerance.
All 159 [answer groups](surface-audit.json) agreed across formats on rows
and schema. CLI SQL, Python SQL, typed relations, DataFrame and embedded
workflow agreed on the small Parquet join, top-k and window, including
121 common execution fields per control. No request used external
execution, spilled or recorded a denied reservation. The original guard
failure at 789 and engine error at 792 retain their [missing measurements](../native-requests-2026-12-13/observations.csv).

## Reproduction boundary

Use the [frozen declarations](../native-requests-2026-12-13/requests.json)
and [original procedure](../native-requests-integrated-2026-12-13/README.md#how-to-reproduce-the-comparison).
The [manifest](requests.json) pins the local source tree, component heads,
runtime digests and checks. Hosted merge history may differ. The run
used two threads, a 2 GiB grant, the original order, process guard and
deadline, and no retries. Completed test installations and superseded
build products were removed before measurement. Filesystem caches were
uncontrolled. Replaying queries requires the original inputs, runtime
and separate approval. The measurements establish no competitive claim.
