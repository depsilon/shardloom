# Direct Vortex dictionary reuse across short batches

Retain the writer change on `dd4796c19`. All 159 direct Vortex answers matched
the original typed references and the [preceding build](../shared-inputs/README.md).
Engine time fell from 6.576338 to 5.390248 seconds. The largest join accounted
for 0.988089 seconds of that 1.186090 second difference. Files written before
the change remain readable. Their encoded layouts remain as written.

## Same 159 requests per column

Seconds summed before rounding. Only direct Vortex ran again. Other columns
come from the preceding comparison, including the original Polars Parquet
results. The two Vortex columns use different file origins. The engine and
other work inside collection together make up public collection. The workflow
adds declaration and delivery once. These clocks exclude file creation.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 5.066 | 5.073 | 5.153 | 5.143 | 5.157 | 5.121 | 5.078 |
| Engine execution | Unavailable | 3.978 | 3.694 | 52.320 | 7.303 | 30.068 | 5.390 | 5.338 |
| Other work inside `collect()` | Unavailable | 1.042 | 0.803 | 89.775 | 0.832 | 0.824 | 0.879 | 0.875 |
| **Public `collect()`** | **2.043** | **5.021** | **4.497** | **142.095** | **8.135** | **30.892** | **6.269** | **6.214** |
| Result delivery | 7.032 | 0.019 | 0.019 | 0.022 | 0.019 | 0.020 | 0.023 | 0.023 |
| **Complete workflow** | **9.126** | **10.106** | **9.589** | **147.270** | **13.296** | **36.068** | **11.413** | **11.314** |

## What changed in the file

The existing join can borrow keys after it proves every dictionary segment
eligible. The direct writer used to decline all short probes to bound the
footer on streams of fragments. In a separate fixture, adding a final 288
rows to two full 8,192-row batches reduced borrowed rows from 65,536 to
zero. The sums still matched. Splitting out the tail values alone left a
second dictionary over the ordinal codes. That also prevented borrowing.

The [writer](../../../../shardloom-vortex/src/local_primitive_native_sink.rs)
now lets each text field probe one short continuation after a full dictionary.
The Vortex compressor still decides whether to split it. The code compressor
excludes integer dictionary encoding, as in the pinned Vortex file strategy.
The regular data and statistics compressors retain their existing choices.
The original fixture then reused 64,928 keys on the longer input. The
[regression test](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_dictionary_tail_tests.rs)
also changes the code-to-label mapping between batches. The
[fragment controls](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_import_tests.rs)
cover adjacent fields, consecutive short fragments, wide files,
projection and memory denial. Reads and operator selection are unchanged.

The [physical inspection](region.json) covers the `region` field of the
scale entity table. All 62 data segments now use bit-packed codes and have
62 independently addressed values segments, up from 61. This field's
encoding and byte summary matches prepared Vortex. The complete files still
differ. Slot 791 read 619,035,556 bytes from direct Vortex and 578,116,508
from prepared Vortex. Each had 4,901,137 matches and checked 63,714,781 cells.
The counters do not measure per-operation time.

| Engine seconds | Direct before | Direct after |
| --- | ---: | ---: |
| Four main join sizes | 1.778314 | 0.748438 |
| Largest main join, slot 791 | 1.604716 | 0.616627 |
| Four top-K sizes | 0.306205 | 0.302454 |
| Largest top-K, slot 792 | 0.244421 | 0.245291 |
| Window, slot 794 | 0.103280 | 0.102087 |

These subsets overlap. The largest top-K still checked all five million
rows in 611 batches and detached 18,600 rows. The [original window
failure](../README.md#direct-vortex-window) stays in its own record.

## Comparison and verification

One execution per direct slot after 53 independent controls across five
entry points. The [run](run.json) used the existing two workers, 2 GiB
limit, 120-second timeout and fresh process per request. No retries or
instrumentation. The [20 sources](sources.csv) came from the same IPC
files and passed complete independent readback of 8,005,012 rows. Eight
files changed. Their aggregate size across all 20 rose 2,608 bytes to
778,184,112. Reader and writer costs need separate evidence.

Of the [159 observations](observations.csv), 131 had lower engine time
and 28 higher. The largest increase was 16.768 ms for the million-row
full outer grouping at slot 709. Public collection declined on 138 and
the full workflow declined on 142. One pair of measurements cannot
establish the cause or repeatability of each difference.

The [paired audit](verified.json) recorded matching declaration and answer
digests after checking both sets of raw packets. Three statistical fields
per build used the existing floating-point tolerance against the frozen
oracle. All native results were fully consumed with no fallback. The
portable record binds the digests, clocks, file identities and [join and
ordering counters](vortex.csv). Raw answers and build provenance require
the original local archives.

From the repository root, verify offline and list increases as signed
engine, public collection and workflow differences in seconds.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/direct-dictionary/verify_direct.py --regressions
```

For a separately authorized reproduction use the [format runner](../../../../benchmarks/traditional_analytics/query_surface/README.md#reproduce-on-a-clean-committed-build)
with `--only-format direct-vortex` throughout, on the measured checkout.
Use `physical_encoding_inventory ARTIFACT.vortex --summary-only` on the
scale entity files outside measurement to inspect the region field.
