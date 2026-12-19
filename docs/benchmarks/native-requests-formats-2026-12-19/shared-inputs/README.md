# Direct Vortex top-K and shared input work

**Retain the combined changes.** The four direct Vortex top-K requests
used 0.306205 engine seconds, down from 11.806541 on the preceding
complete build. All 1,125 typed results matched their frozen references
and the preceding build. Both builds validated every row of the largest
top-K request.

## Same 159 requests per column

Seconds summed before rounding. Engine execution and the other work in
`collect()` sum to public collection. The complete workflow adds setup
and delivery once. File creation is outside those clocks. Polars Parquet
uses the same Parquet files. The saved adapter provides no engine clock.
The other columns compare ShardLoom inputs on the same logical cases.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 5.066 | 5.073 | 5.153 | 5.143 | 5.157 | 5.174 | 5.078 |
| Engine execution | Unavailable | 3.978 | 3.694 | 52.320 | 7.303 | 30.068 | 6.576 | 5.338 |
| Other work inside `collect()` | Unavailable | 1.042 | 0.803 | 89.775 | 0.832 | 0.824 | 0.899 | 0.875 |
| **Public `collect()`** | **2.043** | **5.021** | **4.497** | **142.095** | **8.135** | **30.892** | **7.475** | **6.214** |
| Result delivery | 7.032 | 0.019 | 0.019 | 0.022 | 0.019 | 0.020 | 0.023 | 0.023 |
| **Complete workflow** | **9.126** | **10.106** | **9.589** | **147.270** | **13.296** | **36.068** | **12.672** | **11.314** |

## Direct Vortex top-K

Each request returned 31 rows. The last column uses the original prepared
files with the same new engine. All three timing columns use engine seconds.

| Input rows | Slot | Direct before | Direct after | Prepared after |
| ---: | ---: | ---: | ---: | ---: |
| 4,097 | 229 | 0.009299 | 0.005180 | 0.001097 |
| 100,003 | 474 | 0.191044 | 0.005957 | 0.005736 |
| 1,000,000 | 719 | 1.938295 | 0.050647 | 0.049494 |
| 5,000,000 | 792 | 9.667903 | 0.244421 | 0.244235 |

The [before](parent/vortex.csv) and [after](candidate/vortex.csv) counters
for slot 792 show where the work changed. The ordinary prefix kept the
payload and key validation order while compacting at the scan batch boundary.
The decimal validator can check contiguous ranges of wrapped byte parts.
A non-finite losing row must still fail before delivery. The
[direct-file tests](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_ranked_vortex_tests.rs)
exercise that case, ties, offsets, hidden keys and a short tail.

| Slot 792 counter | Direct before | Direct after | Prepared after |
| --- | ---: | ---: | ---: |
| Rows validated | 5,000,000 | 5,000,000 | 5,000,000 |
| Prefix batches | 2,442 | 611 | 611 |
| Rows copied while selecting | 48,546 | 18,600 | 18,600 |
| Payload buffer bytes copied | 3,773,460 | 1,445,631 | 1,445,631 |
| Completed read requests | 8,262 | 1,834 | 2,444 |
| Completed read bytes | 365,700,788 | 390,850,100 | 235,677,492 |

The new direct scan reads **more bytes** despite issuing fewer requests.
An unrestricted claim about reduced I/O would be wrong. The test combines
a new writer layout and shared engine changes. It cannot isolate the effect
of either change on existing direct files. The original prepared files
remained fixed. Their four top-K requests fell from 0.433343 to 0.300562 s.

The main join accounts for 1.027156 s of the 1.237953 s remaining direct
versus prepared engine difference across all 159 cases. At slot 791,
both readers still supplied 4,901,137 matches and validated 63,714,781
cells. Direct engine time fell from 3.872190 to 1.604716 s. Prepared
used 0.620934 s. Compare the encoded fields and validation work on
the same stored files before introducing another materialization step.
The window at slot 794 passed in both builds. Its original
[denial and separate check](../README.md#direct-vortex-window) remain
outside this comparison.

## CSV, Avro and ORC

All 60 compatibility files match the preceding build byte for byte. The
[worker counts](candidate/source-workers.csv) show two source workers on
99 of 159 requests each for CSV and Avro. Both previously used one on
every request. Each reader passed the complete result checks without
writing prepared input bytes. The following counters sum reader activity
across calls, including repeated file reads. They do not measure disk traffic.

| Reader counter | Before | After |
| --- | ---: | ---: |
| CSV schema discovery bytes | 58,671,985,254 | 58,671,985,254 |
| CSV data read bytes | 58,107,863,338 | 44,971,251,946 |
| CSV calls with zero data read bytes after discovery | 0 | 19 |
| Avro data read bytes | 16,655,292,348 | 16,655,292,348 |
| Avro metadata read bytes | 1,667,050 | 5,335,475 |
| ORC data read bytes | 435,260,654 | 435,260,654 |

CSV still validates the full declared source. On an exact match the
reader can consume checked fixed-width pages from discovery once. Other
fields or pressure can require replay. The 89.775 s outside engine
execution in CSV collection includes discovery and other work. It is
not a parser timer. Avro trades extra framing reads for ordered parallel
decoding with the ordinary block checks. ORC provides a control for a
reader that did not gain new scheduling logic.

## Decision and exceptions

The [paired observations](candidate/observations.csv) compare the original
489 native requests with their immediate [retained parent](parent/observations.csv).
They include 318 matched calls, 159 prepared calls and 12 additional
interface controls. Only the first two populations enter the columns above.
The [extension](candidate/formats.csv) adds 636 requests. The earlier
[extension](parent/formats.csv) also completed all 636.

| Population | Engine before | Engine after | Workflow before | Workflow after |
| --- | ---: | ---: | ---: | ---: |
| Original 489 | 13.395808 | 13.026688 | 32.914221 | 31.217882 |
| CSV | 83.150414 | 52.320321 | 202.948529 | 147.270251 |
| ORC | 7.697755 | 7.303369 | 13.835968 | 13.296382 |
| Avro | 109.208437 | 30.068279 | 115.338175 | 36.068275 |
| Direct Vortex | 23.767746 | 6.576338 | 30.183909 | 12.672021 |
| All 1,125 | 237.220159 | 109.294995 | 395.220802 | 240.524811 |

The complete sum improved on all six clocks. On the 489, setup improved
in 486 cases. Engine time fell by 0.097110 s across the matched requests
and 0.266650 s across the prepared requests. The twelve controls alone
account for 0.597670 s of the 1.696338 s workflow reduction on the 489.

Across all 1,125, engine time increased on 159 requests. The largest increase
was 20.932 ms on direct Vortex slot 686, an integer expression ordered over
one million rows. Workflow increased on 57 requests, led by CSV slot 196
at 61.803 ms. All 20 slower CSV workflows were on small inputs. A single
pair cannot establish the cause or repeatability of any individual change.
The verifier lists every increase by clock and slot.

## Reproduce the comparison offline

Run from the repository root with Python 3.13. Neither command executes a query.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/shared-inputs/verify_inputs.py --regressions
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/verify.py
```

The first command checks [both manifests](runs.json), all file hashes in the
compact record, matching case and source identities, every clock, paired
coverage and the complete decision. The second checks the original,
incomplete extension under its original rule. The raw packets remain local.
The raw checks covered typed schema and values, complete consumption, source
generation, peak reservation, fallback flags and the expected native timing
boundary. Both builds needed the existing floating tolerance on 21 deviation
or variance fields. All normalized answer digests also matched exactly
between builds. The compact record cannot independently reconstruct those
answers or attest the machine.

The measured parent `d6f92162b` has the same tree as `1f2dc1553` on main.
The measured candidate is `7dcea5bff`. Both used an Apple M5 with 16 GiB,
macOS 27.2.1, Rust 1.99.0, Python 3.13.13 and the locked release CLI and
extension. The package notice reconciliation followed the run. The installed
wheel used the same two native artifacts. There was one fresh-session
execution per request with two workers, a 2 GiB grant and a 120 s timeout.
There were no warmups, retries, cache controls, added timers or concurrent
builds. The [original schedule](../../native-requests-2026-12-13/requests.json)
ran in frozen native order, then the [four input formats](../../../../benchmarks/traditional_analytics/query_surface/README.md#additional-input-formats-for-the-159-common-requests)
ran in their existing order. Both sets of 159 Polars results were reused.
Only the Parquet comparator is displayed.

The original Parquet, IPC and prepared Vortex generations were unchanged.
The extension recreated [80 files](candidate/sources.csv) from the same
20 IPC tables and checked all 8,005,012 rows per format. Twelve direct
Vortex files changed bytes relative to the [parent](parent/sources.csv).
Total direct file size fell from 887,134,656 to 778,181,504 bytes.
The other eight were identical. Separate control fixtures covered 212
format, query and interface combinations before timing. The filesystem
cache was uncontrolled. These results describe this local request mix
and establish no general competitive ranking.
