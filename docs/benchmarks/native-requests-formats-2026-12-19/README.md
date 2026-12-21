# Four more input formats · December 19, 2026 UTC

All 159 CSV, 159 ORC and 159 Avro requests returned the expected typed
results. Direct Vortex completed 158 of 159. The scale window exceeded
its memory grant. A [separate correctness check](#direct-vortex-window)
passed after a retention fix. It contributes no timing to this table.

The later [shared-input comparison](shared-inputs/README.md) pairs two
complete builds on all seven inputs. It includes direct Vortex top-K and
the window on newly written files. This initial record remains unchanged.
The [ORC stripe comparison](orc-stripes/README.md) updates just the ORC
column after the shared reader admitted independent stripe ranges.
The [calendar comparison](reader-validation/calendar/README.md) updates
CSV against the later report ownership build and separates the four profiles.
The [Avro projection comparison](reader-validation/avro-bytes/README.md)
includes that CSV result and updates Avro only.
The [relational key comparison](first-use/relational-key-values/README.md)
then measured all seven inputs on one build. It uses both retained
reader controls.

## Same 159 requests per column

Seconds, summed before rounding. Engine execution and other work inside
`collect()` add up to public `collect()`. Complete workflow adds setup
and result delivery. The saved Polars adapter exposes no engine clock.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 5.216 | 5.236 | 5.308 | 5.266 | 5.281 | Incomplete | 5.229 |
| Engine execution | Unavailable | 4.077 | 3.795 | 105.305 | 8.130 | 119.046 | Incomplete | 5.636 |
| Other work inside `collect()` | Unavailable | 1.100 | 0.858 | 242.390 | 0.900 | 0.889 | Incomplete | 0.930 |
| **Public `collect()`** | **2.043** | **5.177** | **4.653** | **347.695** | **9.030** | **119.936** | **Incomplete** | **6.566** |
| Result delivery | 7.032 | 0.021 | 0.021 | 0.023 | 0.021 | 0.022 | Incomplete | 0.025 |
| **Complete workflow** | **9.126** | **10.413** | **9.910** | **353.026** | **14.317** | **125.238** | **Incomplete** | **11.820** |

The [earlier comparison](../native-requests-source-reuse-2026-12-16/README.md)
provides the Parquet, IPC and prepared Vortex columns at `d076cefa1`,
and the saved Polars Parquet results. We retained both original sets of
Polars observations. We ran only the four additional formats at
`1581848d6`, a local build with the new reader changes. These columns
compare input choices across builds. They cannot establish a speedup
from a particular code change. Neither the original 12 extra interface
checks nor any file creation time enters a column.

## What the readers did

We converted the same 20 original IPC tables per format before the run.
We checked all 8,005,012 rows per format against the originals. The
[format contract](../../../benchmarks/traditional_analytics/query_surface/README.md#additional-input-formats-for-the-159-common-requests)
lists physical type mappings. Independent control data exercised 212
combinations of query, input and public interface. Each scored request
used a fresh session, a 2 GiB grant, two lanes and the frozen answer.

| Input | File bytes across 20 tables | Schema discovery bytes | Data read bytes |
| --- | ---: | ---: | ---: |
| CSV | 3,201,984,191 | 58,684,558,335 | 58,107,863,338 |
| ORC | 506,677,704 | 0 | 435,260,654 |
| Avro | 924,972,151 | 0 | 16,655,654,764 |
| Direct Vortex | 3,507,852,520 | Unavailable | Unavailable |

The last two columns sum reader counters across requests. They include
repeated reads of the same file and exclude metadata. They do not measure
physical disk traffic. Each compatibility request reported zero prepared
input bytes written. Native Vortex uses its own scan and does not publish
these compatibility counters.

- CSV still inspects the full input to validate declared types, observe
  nullability and sample values before projected execution. The two byte
  counts show repeated work. The public clock difference includes other
  costs as well. It does not isolate parser time.
- Avro has to traverse record framing even when the query skips most of
  the fields. Look first at block traversal, skipped values and allocations.
- ORC reads selected stripe streams. Keep null and type checks conservative
  when using statistics to avoid reads.

## Direct Vortex window

Direct Vortex came from the normal `write_vortex` operation over IPC.
Prepared Vortex came from explicit preparation of Parquet. Both use the
native reader. On the exact 158 successful slots, direct Vortex used
12.167359 s of engine time and prepared Vortex used 5.527584 s.

Request 794 held 2,146,581,380 bytes and requested another 2,303,564
against 2,147,483,648 allowed. A narrow projection of a wide flat record
kept the backing segment alive, including unselected columns. The fix
detaches a small primitive record when a proven owner in the same pool
exceeds twice the projected payload estimate and 4 KiB. The copy stays
under the same grant. Compact and unproven owners remain shared.

The [repair record](repair.json) binds the original source, request and
failure to a single unscored verification at `110079484`. The file,
request, answer, workers and grant stayed fixed. All 31 rows matched,
with 228,859,756 peak reserved native bytes. This counter covers engine
reservations and excludes other process memory.

## Verify offline

Run `python -IB docs/benchmarks/native-requests-formats-2026-12-19/verify.py`
from the repo root. The checker binds the original declarations, saved
partner sets, [inputs](sources.csv), [observations](observations.csv)
and [run summary](run.json). It rejects missing or duplicate slots,
changed clocks and inclusion of the repair. No engine or external
provider runs during this check.

The local archive retains each attempt marker and supervised worker
packet. The [exporter](../../../benchmarks/traditional_analytics/query_surface/format_export.py)
runs from the original clean source checkout with the original environment
and files. It rechecks the sealed build, input generations, readbacks,
worker commands, fallback fields and typed answers. Only the compact
records and hashes travel with this report. The hashes bind the retained
evidence and do not independently attest the build or reproduce raw answers.
