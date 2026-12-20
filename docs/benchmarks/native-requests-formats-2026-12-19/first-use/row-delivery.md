# First-use imports and result delivery

The first change made declarations faster but row delivery slower.
The second kept the setup savings through explicit row export. Keep both observations so a quick
declaration cannot hide a slower complete action.

## Report imports alone

[Run record](report-imports/runs.json) for `d90764d9c` and
`53740a2d3`. The CLI, extension and installed dependencies were
byte-identical. A plain scan, filter, projection, sort, limit and join
loaded 19 ShardLoom modules instead of 23. Their source files totaled
360,789 bytes, down from 402,041. Both loaded 21 distinct dataclasses.
All 343 declarations and 105 binding controls matched.

The 489 workflows took 28.786960 seconds on the parent and 28.817592
on the candidate. **Drop this version.** Setup improved on 457 of 459
DataFrame calls. Delivery rose on all 459. It cost 0.351163 seconds more
across the full 489, larger than the 0.340247 saved on setup.
The matched workflows fell by 0.006810 seconds and prepared Vortex
rose by 0.038528. The twelve interface controls fell by 0.001087.
Matched engine time fell by 0.011520 seconds and prepared time
rose by 0.027390. Keep both earlier engine references.

A separate five-integer range check in a fresh interpreter, without
PyArrow, isolated the import. On the parent, UUID support was already
loaded at declaration. The Python candidate deferred it until
`to_rows()`. Its optional report properties stayed unloaded. The
[Rust exporter](../../../../shardloom-python/src/rows.rs) used to
look up every logical constructor for every batch, including plain
integers. That work was still present after moving the Python imports.

The dropped candidate, seconds over 159 requests per column, follows.
The twelve interface controls belong to the decision above.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 3.805 | 3.829 | 3.823 | 3.829 | 3.814 | 3.811 | 3.809 |
| Engine execution | Unavailable | 3.969 | 3.771 | 10.264 | 7.328 | 28.967 | 5.295 | 5.223 |
| Other work inside `collect()` | Unavailable | 1.220 | 0.982 | 56.106 | 1.005 | 0.990 | 1.059 | 1.050 |
| **Public `collect()`** | **2.043** | **5.190** | **4.753** | **66.370** | **8.333** | **29.957** | **6.355** | **6.272** |
| Result delivery | 7.032 | 0.138 | 0.137 | 0.160 | 0.140 | 0.143 | 0.138 | 0.135 |
| **Complete workflow** | **9.126** | **9.132** | **8.719** | **70.353** | **12.302** | **33.914** | **10.303** | **10.216** |

## Rust row delivery and deferred reports

**Retain the combined change.** With the same Python source as the first
control, the [Rust control](row-delivery/parent/public-clocks.csv) on
`e01fc1f7c` took 28.965614 seconds. It kept the executable and changed the
extension. Neither control contains the Python report changes. Delivery
fell for 438 requests but the total workflow increased by 0.178654 seconds.
Do not credit the Rust control with a standalone workflow gain.

Each exported batch now resolves a Python constructor only for a value
that needs it. It keeps one Python string per column name while returning
independent dictionaries. This includes typed nulls, nested values and
explicit wire export. A UUID wire value still uses the UUID constructor.
A plain integer export no longer activates UUID support. No constructor,
column name or row is cached on the process.

The [candidate](row-delivery/runs.json) at `6094f36f3` uses the exact
same CLI and extension as the Rust control. The Python changes defer
specialized codecs and report properties, preserve string fields and
share the typed payload mapper. The first field lookup sees mutations
made to the envelope before it is read. The new mapping preserves
last-value precedence, legacy fields, custom mappings and diagnostics.
Plain declarations load 19 modules and 21 dataclasses totaling 361,049
source bytes. The graphs and typed answers matched.

| Clock in seconds on 489 requests | Previous source | Rust control | Combined | Faster than Rust control |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 11.894222 | 11.945348 | 11.556064 | 481 |
| Engine execution | 12.968571 | 13.069044 | 13.033424 | 208 |
| Other work inside `collect()` | 3.857506 | 3.887213 | 3.334956 | 183 |
| Public `collect()` | 16.826077 | 16.956258 | 16.368380 | 195 |
| Result delivery | 0.066660 | 0.064009 | 0.059236 | 421 |
| Complete workflow | 28.786960 | 28.965614 | 27.983679 | 449 |

Compared with the Rust control, the 318 matched workflows saved
0.303489 seconds and the 159 prepared workflows saved 0.118301. The
twelve interface controls saved 0.560146 seconds. CLI join 795 alone
accounted for 0.557220. The median DataFrame setup fell from 25.139
to 24.442 ms and 456 of 459 improved. Matched and prepared engine
totals fell by 0.029852 and 0.001858 seconds. Prepared public collection
rose by 0.000141.

Compared with the previous retained source, 426 workflows improved.
They saved 0.803281 seconds overall and 0.233520 excluding the interface
controls. Engine time rose by 0.021722 on the matched inputs and
0.047206 on prepared Vortex. The decision uses the [workflow rule](../../../skills/benchmarking.md#python-setup-on-the-frozen-request-series).
Keep the previous native references. A single pass cannot isolate the
causes of the changes in engine or CLI time.

### Per-format totals

Each column covers the same 159 requests in seconds. The twelve interface
controls remain separate. The prepared inputs are the original frozen
files. New direct Vortex files use the [current writer](../offset-width/README.md).
Polars Parquet reuses its original public clock. Both saved comparison
sets stay in the verifier. Preparation and ingest are separate.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 3.815 | 3.813 | 3.820 | 3.818 | 3.991 | 3.860 | 3.817 |
| Engine execution | Unavailable | 3.990 | 3.784 | 10.269 | 7.303 | 30.219 | 5.809 | 5.243 |
| Other work inside `collect()` | Unavailable | 1.233 | 0.988 | 56.474 | 0.999 | 1.044 | 1.112 | 1.063 |
| **Public `collect()`** | **2.043** | **5.223** | **4.772** | **66.743** | **8.302** | **31.263** | **6.921** | **6.305** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.019 | 0.017 | 0.020 | 0.022 | 0.022 |
| **Complete workflow** | **9.126** | **9.056** | **8.602** | **70.581** | **12.138** | **35.274** | **10.803** | **10.144** |

## Verification

Follow the [paired procedure](README.md#how-to-verify-the-comparison)
once per candidate. Keep source bytecode disabled, fresh processes,
two workers, 2 GiB and the 120-second timeout. Both comparisons use 489
control, 489 candidate and 636 extra candidate requests. The same 41
dependency artifacts supplied 992 checked files. Each of the 80 files
per candidate had independent readback. Every run kept both prior
failures, the direct Vortex repair record and existing Polars data.
All 1,125 candidate requests passed in each comparison. No query
delegated execution to another engine.

The combined change passed 637 tests in the installed native wheel with
no skips. The source-only core job reported 80 skips. Two tests in the
public source suite require a clean installation. Formatting, Clippy and
3,436 workspace tests passed. The release features in the CLI and Vortex
crates were unchanged. Their prior checks passed 1,405 and 5,281 tests,
respectively, with 42 ignored in Vortex.

Run the [offline verifier](verify_first_use.py) from the repository root.
It checks paired declarations and clocks, dependency identities, packet
coverage, answer digests, saved partners and retention. The last report
includes individual increases for the exporter, Python change and
combined build. Revalidating complete result contents requires the local
packets.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --report-imports --regressions
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --row-delivery --regressions
python3 -IB -m unittest discover -s python/tests -p test_query_surface_first_use.py -v
```
