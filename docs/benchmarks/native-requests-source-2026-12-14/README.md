<!-- SPDX-License-Identifier: Apache-2.0 -->

# What changed when the reader could use the request?

All **489 ShardLoom requests** passed on the local integration `a8aa9697b`.
Compared with [#1745](../native-requests-integrated-2026-12-13/README.md),
the engine used **6.90% less time** on the same Parquet and Arrow IPC files
and **0.54% less time** on prepared Vortex files. Arrow IPC accounted for
90.89% of the first reduction. Prepared joins and distinct both took longer.

## Engine execution

Each total sums one `engine_execution_seconds` observation per request.
The 12 additional interface controls stand apart from both populations.
The [complete-population rule](../../skills/benchmarking.md) advances both
local references to this source tree. This comparison measures the combined
changes. It cannot assign a change in time to any one patch.

| Input | Requests | #1745 | Local integration | Change | Lower | Higher |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Same files** | **318** | **43.081628 s** | **40.107093 s** | **−6.90%** | **235** | **83** |
| ↳ Arrow IPC | 159 | 23.259785 s | 20.556134 s | −11.62% | 158 | 1 |
| ↳ Parquet | 159 | 19.821843 s | 19.550959 s | −1.37% | 77 | 82 |
| **Prepared Vortex** | **159** | **49.801373 s** | **49.532997 s** | **−0.54%** | **64** | **95** |

All 16 same-file family totals fell. Increases on individual calls summed
to 0.092778 s. Five-million-row Parquet distinct (747) accounted for
0.043281 s of these, followed by the million-row Parquet intersection
(626, +0.009616 s). The sole Arrow IPC increase was 0.000011 s (100).

Eight of 16 prepared family totals rose. Increases on individual requests
summed to 0.242001 s. The largest were integer expression ordering
(686, +0.041276 s), right outer grouping (708, +0.030849 s) and full outer
grouping (709, +0.027579 s). All four prepared distinct calls took longer,
from 5.722063 s to 5.764866 s in total. Two large reductions were the
null-aware anti subquery (729, −0.161471 s) and top-k (792, −0.067694 s).
The [observations](observations.csv) retain every increase. One observation
per request gives no estimate of variance.

## What work changed?

The [source review](../../architecture/source-aware-execution-review-2026-12-13.md)
traces these decisions through the common native execution path. The
[paired counters](work.csv) measure work at each owner. A byte requested
by the reader need not correspond to a physical disk read.

### Arrow IPC

| Work across 159 requests | #1745 | Local integration |
| --- | ---: | ---: |
| Data bytes requested | 59,179,504,208 | 2,601,437,935 |
| Data read requests | 14,194 | 69,468 |
| Metadata bytes requested | 736,320 | 1,034,432 |
| Columnar buffer bytes copied at intake | 2,580,206,991 | 0 |
| Columnar buffer bytes transferred at intake | 0 | 2,571,374,191 |

[Projected file reads](../../architecture/source-aware-execution-review-2026-12-13.md#applying-field-demand-to-arrow-ipc-files)
cut the data bytes requested by 95.60%, with more individual reads. For
the five-million-row window (743), the reader requested 121,954,536 data
bytes, down from 2,614,703,200. The window still detached five million
rows. Zero copies at intake describes one ownership boundary.

Three ordinary count requests (127, 280 and 545) used [checked message
headers](../../architecture/source-aware-execution-review-2026-12-13.md#counting-ipc-file-rows-from-checked-message-headers)
and decoded zero rows. They previously decoded 1,104,100 rows in total.

### Parquet

Both builds requested 578,534,491 data bytes. On 35 requests, 10,937,205
decoded filter-key rows left 909,266 rows for payload decoding. Both
builds skipped the same 10,027,939 payload rows. On two ranked reads
(517 and 751), the old selected-chunk counter omitted 27,720,147 bytes
already included in the data total. The [rank and payload phases](../../architecture/source-aware-execution-review-2026-12-13.md#accounting-for-rank-keys-and-winning-payload-together)
now reconcile with the full data total. This corrects attribution.

### Prepared Vortex

The 34 joins went from 20.443421 s to 20.539313 s. Ten were faster and
24 were slower. The largest join (791) rose from 8.125858 s to 8.141754 s.
In both builds 13 requests aggregated 4,204 source batches directly and
the three duplicate-key controls kept ordinary join output. Each build
recorded 8,095,289 matches, 7,029,861 aggregate updates and 129,282,734
validated cells. Runtime filters rejected 1,051,286 probes in each build.
The work totals show which decisions survived. They cannot isolate the
effect of sharing a filter or the cost of a residual expression.

## Public collection on the same files

Only the public `collect()` comparison has a matching Polars clock. It
includes API work inside the call and excludes declaration, exporting the
rows and independent validation. The [Polars adapter](../../../benchmarks/traditional_analytics/query_surface/polars_adapter.py)
exposes no equivalent engine-only time. It did not read the Vortex files.

| 318 public calls | ShardLoom #1745 | ShardLoom local | Saved Polars 2.1.0 |
| --- | ---: | ---: | ---: |
| Total | 45.028684 s | 41.746964 s | 4.370911 s |
| Ratio to Polars | 10.30× | 9.55× | 1.00× |

ShardLoom took less time on 12 calls, up from three. Eleven were Arrow IPC.
The only Parquet case was a million-row membership request that returned
zero rows (525). The four groups below accounted for 81.75% of the
37.376053 s difference. Each column is rounded independently.

| Family | Calls | ShardLoom local | Saved Polars | Difference |
| --- | ---: | ---: | ---: | ---: |
| Windows | 26 | 12.838935 s | 0.695737 s | 12.143199 s |
| Joins including multiway | 68 | 8.220050 s | 0.849405 s | 7.370645 s |
| Grouped aggregation | 60 | 6.654297 s | 0.856810 s | 5.797486 s |
| Distinct | 8 | 5.389970 s | 0.147334 s | 5.242637 s |

All 26 matched windows improved, yet both builds detached 18,832,800
window rows across those requests. This count sums work across requests.
It does not measure peak memory. The [phase plan](../../architecture/phased-execution-plan.md#current-execution)
keeps validation, ownership and cancellation obligations with each operator.

## Reproduce and verify

The [manifest](requests.json) records the local revision, six component
heads, build command, runtime hashes, environment, resource limits and
the previous manifest digest. The measured Git tree was
`aa74be177cd11b5f13de420913b16ae0141e7868`. This was a locally
validated integration while hosted macOS CI was pending. Local checks
included 4,781 native tests with 42 ignored, 609 installed-wheel tests,
379 public tests and 153 reference checks including five Vortex exports.

1. Use the [previous procedure](../native-requests-integrated-2026-12-13/README.md#how-to-reproduce-the-comparison)
   and the [original declarations, seeds and file identities](../native-requests-2026-12-13/requests.json).
   Use all 49 declarations at each of three scales and 12 predefined
   anchors at five million rows. Keep the same 159 cases in each format.
2. Preserve all 807 slot numbers. Run each of the 489 native slots once
   in order with a fresh worker and session. The two-thread, 2 GiB native
   grant, external guard, deadlines and input hashes were unchanged.
   All task-owned work was idle during execution. File caches were
   uncontrolled. Reusing the 318 matching Polars results precludes
   reproducing the original alternating execution order.
3. Compare complete typed results to the independent SQLite reference,
   including duplicates, declared order and floating tolerances. The
   10,311 returned rows passed, all 159 cross-format groups agreed on
   rows and schema, and every request reported native execution without
   fallback. The small Parquet join, top-k and window each agreed across
   five interfaces on answers and all 121 common execution fields.
   Both [original failures](../native-requests-2026-12-13/observations.csv)
   (789 and 792) remain recorded without engine times. Both now pass.

To verify the compact record offline, run this command from the repository
root with Python 3.13. It reads the three linked manifests, reconstructs
request pairs, checks the work counters and prints both clocks separately.

```sh
python3.13 -IB docs/benchmarks/native-requests-source-2026-12-14/verify.py
```

Join work records by `seq` and `side`. A blank means unavailable or
inapplicable. Zero is an observation. Packet digests identify local
receipts. The compact records cannot revalidate raw answers. The export
initially placed the last request in the manifest's checks field. The
corrected manifest uses the verified local build checks. The observations
and work records were byte-identical before and after that correction.
No query was repeated. CG-5 and CG-6 still govern competitive claims.
