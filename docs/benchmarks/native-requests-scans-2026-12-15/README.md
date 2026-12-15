<!-- SPDX-License-Identifier: Apache-2.0 -->

# Where the shared engine gained time and where it still spends it

All **489 native requests** passed on local integration `70e1d4f32`.
The same Parquet and Arrow IPC requests used **27.76% less engine time**
than [the previous integration](../native-requests-source-2026-12-14/README.md).
Prepared Vortex requests used **30.28% less**. Both results advance the
local references under the [complete-population rule](../../skills/benchmarking.md).
Many individual requests still took longer. The combined pass measures the
whole tree and cannot isolate the contribution of one patch.

## Engine execution

Each total sums one `engine_execution_seconds` value per request. The 12
additional interface checks stay outside both totals. Vortex preparation
is separate from reading an existing Vortex file.

| Input | Requests | Previous | Combined | Change | Lower | Higher |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Same files** | **318** | **40.107093 s** | **28.974586 s** | **−27.76%** | **148** | **170** |
| ↳ Arrow IPC | 159 | 20.556134 s | 14.972258 s | −27.16% | 68 | 91 |
| ↳ Parquet | 159 | 19.550959 s | 14.002328 s | −28.38% | 80 | 79 |
| **Prepared Vortex** | **159** | **49.532997 s** | **34.534558 s** | **−30.28%** | **105** | **54** |

All 34 same-file distinct and window calls improved. They account for
10.396223 s of the 11.132507 s reduction. All 17 prepared distinct and
window calls also improved. Nine prepared calls that order rows while
projecting integer, nullable or calendar expressions fell from 6.685409 s
to 0.244805 s in total. The three text expression cases rose from
2.461760 s to 2.520844 s. They compute the byte length of a text payload
and order by event time and row ID.

| Family | Same files before | Same files now | Prepared before | Prepared now |
| --- | ---: | ---: | ---: | ---: |
| Distinct | 5.352969 s | 0.646602 s | 5.764866 s | 0.190049 s |
| Windows | 12.695120 s | 7.005264 s | 5.906889 s | 3.392261 s |
| Joins including multiway | 7.808392 s | 7.178808 s | 20.539313 s | 19.994194 s |
| Grouped aggregation | 6.315718 s | 6.441952 s | 4.230231 s | 4.237648 s |
| Ordering | 2.002358 s | 2.052435 s | 1.377896 s | 1.409828 s |

The [observations](observations.csv) retain every increase. Seven of the 16
same-file family totals rose. Increases on individual requests summed to
0.343173 s. The two largest were five-million-row multi-key grouping on
Arrow IPC (763, +0.045089 s) and Parquet (766, +0.044057 s).
Six prepared family totals rose. Individual increases summed to 0.184261 s,
led by the million-row text expression (688, +0.058633 s) and five-million-row
wide top-k (792, +0.026035 s).

## Which work changed?

The [work records](work.csv) track each side by original slot. Blank
fields indicate unavailable or inapplicable measurements. A zero is an
observation. Counts here exclude the extra interface checks.

- The 34 prepared joins took 57.90% of prepared engine time. Their fact
  projections narrowed from 14 or 15 fields to 12 or 13 of 38. The sum of
  projected fact fields fell from 504 to 436. The requests reported
  113,136,136 validated cells, down from 129,282,734. They still delivered
  14,961,220 fact rows and reported 8,095,289 match rows. The five-million-row
  join alone (791) used 7.962693 s.
- The same 13 prepared joins used direct updates. Three duplicate-key
  controls declined. The remaining 18 joins kept ordinary execution.
  Prepared joins improved on 28 requests and regressed on six. Their total
  fell 2.65%. The other 125 prepared calls fell from 28.993684 s to
  14.540364 s.
- Each representation recorded three metadata counts and 32 requests with
  an admitted lookup filter. Three requests in each representation recorded
  rejected rows. On both builds, 35 Parquet requests decoded 10,937,205
  filter-key rows and 909,266 payload rows. Each payload count equaled the
  number of surviving key rows.
- Same-file data bytes were unchanged at 2,601,437,935 for Arrow IPC and
  578,534,491 for Parquet. Among the 156 prepared requests reporting
  completed read counters, the totals moved from 30,060 reads and
  2,675,168,880 bytes to 30,061 reads and 2,675,148,364 bytes. These
  counters give little evidence of a broad reduction in physical reads.
  They cannot identify where CPU time went or establish warm-session
  reuse. Each worker started a fresh session.

The [source-aware review](../../architecture/source-aware-execution-review-2026-12-13.md)
has separate controls for binding, pruning, selected payloads and error
order. A controlled test can prove when an optimization applies. Only a
measured request can say how much time that request took.

## Public collection on the same files

The public clock covers the call to `collect()`, including API work inside
the call. Lazy declaration, exporting rows and independent validation are
outside it. The [Polars adapter](../../../benchmarks/traditional_analytics/query_surface/polars_adapter.py)
exposes no equivalent engine time. The comparison reuses the 318 matching
Polars 2.1.0 observations and has no Polars entry for prepared Vortex.

| 318 calls | Previous ShardLoom | Combined ShardLoom | Saved Polars |
| --- | ---: | ---: | ---: |
| Public collection | 41.746964 s | 30.608532 s | 4.370911 s |
| Ratio to Polars | 9.55× | 7.00× | 1.00× |

ShardLoom took less time on 12 calls and more on 306. The following
families account for 72.85% of the 26.237621 s public time difference.

| Family | Calls | ShardLoom | Saved Polars | Difference |
| --- | ---: | ---: | ---: | ---: |
| Joins including multiway | 68 | 7.589549 s | 0.849405 s | 6.740143 s |
| Windows | 26 | 7.148734 s | 0.695737 s | 6.452997 s |
| Grouped aggregation | 60 | 6.778805 s | 0.856810 s | 5.921995 s |

## Reproduce and verify

The [manifest](requests.json) identifies the release build, 20 component
heads, input protocol, resource limits, runtime hashes and predecessor.
The measured local Git tree was `8f132dad6419ec75e749edd51b3abb9083b09ffc`.
The delivery commit `c6157835f` has that same tree. The pass predates
subsequent changes to columnar admission and table control records.
The build passed 4,903 native tests (42 ignored), 3,425 workspace tests,
1,689 CLI tests (three ignored), 460 public API checks, 615 installed
package checks and 153 reference stages including five Vortex exports.

1. Use the [original declarations and input identities](../native-requests-2026-12-13/requests.json)
   and [frozen procedure](../native-requests-integrated-2026-12-13/README.md#how-to-reproduce-the-comparison).
   Keep 49 declarations at each of three scales plus 12 five-million-row
   anchors. Read those 159 cases in each representation on the recorded
   Apple M5 environment.
2. Preserve all 807 slots. Execute the 489 native slots once in their
   original relative order with a new worker per request, two threads,
   a 2 GiB native memory grant, external guard and unchanged deadline.
   Keep other task work idle. Check inputs and binaries before and after.
   Filesystem caches were uncontrolled. Reusing the saved competitor calls
   means the two systems were measured on different occasions.
3. Validate complete typed results against the independent SQLite reference
   with the original order, duplicate and floating-point rules. All 10,311
   rows passed. The 159 groups agreed on rows and schema across formats.
   The small Parquet join, wide top-k and window each matched across five
   interfaces on answers and all 121 shared execution fields. Each native
   request reported no fallback and no external execution. The two
   [original failures](../native-requests-2026-12-13/observations.csv),
   789 and 792, remain recorded without engine times. Both now pass.

Run the following command from the repository root to check the four
linked manifests, original failures, result identities, work counters
and separate clocks without executing a query.

```sh
python3.13 -IB docs/benchmarks/native-requests-scans-2026-12-15/verify.py
```

The compact files preserve receipt digests. Rechecking raw answers requires
the local receipts. A single pass cannot estimate variability. CG-5 and
CG-6 still govern competitive claims.
