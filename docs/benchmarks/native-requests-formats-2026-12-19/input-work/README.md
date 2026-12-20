# What the readers had to process

This is an offline reconciliation of the [retained Avro requests](../avro-blocks/README.md)
and the two [Vortex layouts](../direct-dictionary/README.md). It uses
saved request counters, twenty Avro files and eight native fact files.
There are no new query executions or time estimates.

## Avro

The 159 requests read 115,007,550 rows in 127,253 data requests. Summing
the block lengths of each file actually consumed gives an exact match
to the recorded data bytes for each request.

| Component | Bytes across requests | Basis |
| --- | ---: | --- |
| Compressed Snappy payload | 16,651,435,920 | Block length less four checksum bytes |
| Checksums | 617,028 | Four per block |
| Row counts, lengths and sync markers | 3,239,400 | Actual encoded widths and sixteen-byte markers |
| **Recorded data reads** | **16,655,292,348** | Sum of the preceding three rows |
| Logical decompressed size | 40,436,067,227 | Snappy length prefixes |
| Metadata reads | 5,335,475 | 1,667,050 bytes of header reads and 146,737 inferred 25-byte probes |

The header reads can overlap data. Probes, 146,455 admitted groups,
154,257 block visits and 154,301 batches count different things. The reader
can consume a file without building a directory, split a block or combine
physical reads. The replay checks the 25-byte remainder separately for
each request. It checks source hashes, sync markers and framing without
decoding the records or independently checking Snappy checksums.

Slots 238, 483 and 728 opened both sources but read only the entity
table's data. For these empty builds, regeneration requires the original
packet hash, a pushed probe filter, no matches, both sources and exact
read counts. A zero-row answer alone is insufficient evidence.

For the 113 requests reading only the 38-field fact table, 92,539,400 rows
give 3,516,497,200 top-level field positions. Of these, 242,160,800 were
projected and 3,274,336,400 (93.1%) were outside the projection. These
requests covered 13,623,624,653 data bytes and 33,081,580,847 logical
decompressed bytes. The row encoding still requires finding field ends.
The percentage measures positions, with no weighting for variable lengths
or nested values. It cannot be used as a percentage of time or avoidable
bytes.

The [projection decoder](../../../../vendor/arrow-avro/src/reader/record.rs)
already groups adjacent long and byte skips with compatible null order.
The fact schema has no consecutive required fixed-width fields to combine.
Before changing projections, check the remaining branch, length and
nested traversal work against malformed inputs in file order. Counting
metadata bytes alone cannot justify a different block directory.

## Direct and prepared Vortex

In all four profiles the stored offsets of `items` and `detail.label`
were `u64` in the direct file and `i32` in the prepared file. Both scale
files have 611 chunks per field. The following sizes count all bytes in
the field segments, including the values and masks.

| Scale fact | Direct | Prepared | Direct minus prepared |
| --- | ---: | ---: | ---: |
| File bytes | 626,424,800 | 608,894,147 | 17,530,653 |
| `items` segment bytes | 95,776,828 | 75,735,252 | 20,041,576 |
| `detail` segment bytes | 113,029,036 | 93,026,668 | 20,002,368 |
| Requested segment bytes for slot 792 | 147,481,524 | 127,439,948 | 20,041,576 |
| Completed read bytes for slot 792 | 390,850,148 | 235,677,492 | 155,172,656 |
| Completed reads for slot 792 | 1,834 | 2,444 | −610 |

The [top-K request](../../../../benchmarks/traditional_analytics/query_surface/expanded_catalog.py)
uses `row_id`, the hidden sort key `signed_value`, `amount`, `category`
(including dictionary values), `flag`, `items` and `event_time`.
It does not request `detail`. Each inventory has 4,888 distinct
non-zone references for those fields, matching the [direct](../direct-dictionary/vortex.csv)
and [prepared](../shared-inputs/candidate/vortex.csv) counters. Completed
bytes exceed those reference sums by 243,368,624 and 108,237,544 bytes
respectively. The counters cannot identify individual merged ranges.
The files also differ in other encodings and derived temporal fields.

The first controlled change should vary only resident coordinate width
and check complete values, owners and read counts. Treat any effect on
range coalescing as a separate observation. The earlier
[fixed gap cap](../../native-requests-source-reuse-2026-12-16/README.md#local-read-gaps)
lost on both engine cohorts. These file sizes do not reverse that decision.

## Verification

Use Python 3.10 or newer at the repository root. The offline check binds
[the compact inventory](inputs.json) to its digest and recomputes totals
from the saved requests. Negative controls cover identity, truncation,
overflow, repeated segments, lengths, request pairing and the empty probe.

```sh
evidence=docs/benchmarks/native-requests-formats-2026-12-19/input-work
python3 -IB "$evidence/verify_work.py"
python3 -IB -m unittest discover -s python/tests -p test_query_surface_input_work.py -v
```

For full regeneration set `avro` and `direct` to the retained run directories,
`originals` to the frozen input directory and `inventory` to an empty
local output directory with space for the inventories. The example reads
the physical files without running a query. Use the same Cargo target
directory for the build and the example.

```sh
set -eu
target=$(cargo metadata --offline --no-deps --format-version 1 |
  python3 -Ic 'import json,sys; print(json.load(sys.stdin)["target_directory"])')
cargo build --offline --locked --profile ci-native -p shardloom-vortex \
  --features release-user-surfaces --example physical_encoding_inventory
inspect="$target/ci-native/examples/physical_encoding_inventory"
for profile in small shuffled million scale; do
  "$inspect" "$direct/inputs/$profile/direct-vortex/fact.vortex" \
    > "$inventory/nested-$profile-direct.json"
  "$inspect" "$originals/$profile/prepared/fact-00000.vortex" \
    > "$inventory/nested-$profile-prepared.json"
done
python3 -IB "$evidence/verify_work.py" --avro-inputs "$avro/inputs" \
  --avro-packets "$avro/packets" --inventories "$inventory" > "$inventory/inputs.json"
cmp "$evidence/inputs.json" "$inventory/inputs.json"
```
