# What prepared and direct Vortex read

Prioritize the shared binder before the file reader. On the [retained
mixed grouping build](../mixed-group-intake/README.md), Vortex won seven
of the twelve 5M cases on the ShardLoom engine clock. Two used only
metadata. String filtering read two fields. The join and Top-K went
the other direction and account for almost all of the difference
between the layout and positional byte totals below.

Across all 159 requests per input, prepared Vortex used 4.723 s, direct
Vortex 4.742 s and Parquet 3.573 s. Joins and multiway joins used 2.233,
2.239 and 1.001 seconds respectively. Excluding both families leaves
2.490 s, 2.503 s and 2.572 s. These are single observations on the
two-worker file suite. The [four-worker SQL comparison](../README.md)
uses different requests and data.

## Where work expands

1. **Join and subquery demand.** The 5M inner join read twelve fact
   columns and three build columns. The two inputs supplied 4,901,137
   matches. Parquet used five fields in total for the same answer.
   On each Vortex file, the fact key and two used payload columns occupy
   22,318,180 bytes. The other nine fact fields account for 308,286,160
   bytes prepared and 288,366,016 direct before gaps. The extra dimension
   field belongs to a different file. See the [declaration and match
   checks](join-fields.md). In a lazy DataFrame join, the names in
   scope need not all be checked as output. Remove only unrequested
   raw fields. Keep the checks on explicit output and consumed fields.
   A narrow projection is a useful control.
   Never substitute a different query in the comparison.
2. **Stable Top-K.** The two ordering columns occupy 7,095,220 bytes on
   each file. The request returned 31 rows but the provider delivered
   five million rows for seven fields. Carry winner positions to the
   payload read only when every earlier check is preserved. Include a
   last-page tie, offset, null placement, invalid loser and scarce credit.
   The [ordered dictionary trial](../ordered-dictionary-payload/README.md)
   tested a different change at the local compatibility reader.
3. **Sparse reads.** Joining adjacent physical requests can include
   unwanted bytes in a long-lived buffer. The [64 KiB gap experiment](../../native-requests-source-reuse-2026-12-16/README.md#local-read-gaps)
   reduced bytes but increased the number of reads and lost. Test the
   provider's multi-range submission with the same concurrency and
   per-read accounting. Check completion, generation changes, cancellation
   and buffer lifetime independently. Re-evaluate after reducing demand.

## Matching the layout to the request

Each row below uses the largest fact source only for the byte counts.
The engine clock includes the entire query. Prepared has 40 fields and
direct has 38. Each data column has 611 chunks. The [saved inventory](vortex-demand.json)
includes the file identity and counts by data, dictionary and zone layout.
Both inventories have one reference per segment. Summing fields would be
unsafe with shared segments. For this cohort the model counts projected
and pushed fields, dictionary values and the pushed fields' zones.
It assigns zero data bytes to a metadata answer. These cases still opened
the footer. The resulting segment counts match the source reports in all
24 cases. Matching counts cannot establish the identity of every read.

Completed bytes count positional reads on the fact source, including
padding, intervening gaps and possible repeated reads. The difference
subtracts the modeled segment lengths. It does not measure device traffic
or recoverable time. The other ten cases each differ by under 20 KiB.

| 5M request | Parquet ms | Prepared ms | Direct ms |
| --- | ---: | ---: | ---: |
| `selective_filter` | 65.661 | 45.359 | 46.830 |
| `broad_filter` | 104.277 | 72.649 | 74.361 |
| `string_filter` | 160.230 | 70.957 | 70.836 |
| `scan_sum` | 23.466 | 0.316 | 0.313 |
| `nullable_aggregate` | 32.235 | 0.309 | 0.330 |
| `low_cardinality_group` | 46.858 | 48.294 | 48.728 |
| `high_cardinality_group` | 214.582 | 194.071 | 193.725 |
| `multikey_group` | 62.048 | 80.631 | 78.198 |
| `join` | 280.502 | 616.256 | 610.037 |
| `top_k` | 97.523 | 231.195 | 231.059 |
| `distinct` | 43.305 | 55.081 | 56.824 |
| `window` | 131.572 | 102.493 | 103.121 |

| Fact file | Query | Fields read | Segments | Reads | Layout bytes | Completed bytes | Difference |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Prepared | `selective_filter` | 3 | 3,055 | 3,055 | 33,485,316 | 33,502,636 | 17,320 |
| Prepared | `broad_filter` | 3 | 1,833 | 1,223 | 32,943,588 | 32,951,180 | 7,592 |
| Prepared | `string_filter` | 2 | 1,833 | 1,227 | 9,266,020 | 9,273,148 | 7,128 |
| Prepared | `scan_sum` | 0 | 0 | 0 | 0 | 0 | 0 |
| Prepared | `nullable_aggregate` | 0 | 0 | 0 | 0 | 0 | 0 |
| Prepared | `low_cardinality_group` | 2 | 1,222 | 1,222 | 9,624,648 | 9,630,896 | 6,248 |
| Prepared | `high_cardinality_group` | 2 | 1,222 | 1,222 | 22,213,088 | 22,219,656 | 6,568 |
| Prepared | `multikey_group` | 3 | 2,444 | 1,840 | 12,462,016 | 12,473,096 | 11,080 |
| Prepared | `join` | 12 | 10,997 | 613 | 330,604,340 | 574,181,908 | 243,577,568 |
| Prepared | `top_k` | 7 | 4,888 | 2,444 | 127,439,948 | 235,677,492 | 108,237,544 |
| Prepared | `distinct` | 2 | 1,833 | 1,222 | 4,841,084 | 4,850,464 | 9,380 |
| Prepared | `window` | 3 | 1,833 | 1,833 | 10,413,392 | 10,423,936 | 10,544 |
| Direct | `selective_filter` | 3 | 3,055 | 3,055 | 33,276,788 | 33,289,324 | 12,536 |
| Direct | `broad_filter` | 3 | 1,833 | 1,223 | 32,943,588 | 32,951,124 | 7,536 |
| Direct | `string_filter` | 2 | 1,833 | 1,222 | 9,266,020 | 9,273,080 | 7,060 |
| Direct | `scan_sum` | 0 | 0 | 0 | 0 | 0 | 0 |
| Direct | `nullable_aggregate` | 0 | 0 | 0 | 0 | 0 | 0 |
| Direct | `low_cardinality_group` | 2 | 1,222 | 1,222 | 9,624,648 | 9,629,696 | 5,048 |
| Direct | `high_cardinality_group` | 2 | 1,222 | 1,222 | 22,213,088 | 22,218,232 | 5,144 |
| Direct | `multikey_group` | 3 | 2,444 | 1,835 | 12,462,016 | 12,471,924 | 9,908 |
| Direct | `join` | 12 | 10,997 | 611 | 310,684,196 | 555,080,268 | 244,396,072 |
| Direct | `top_k` | 7 | 4,888 | 2,444 | 117,438,844 | 225,782,620 | 108,343,776 |
| Direct | `distinct` | 2 | 1,833 | 1,222 | 4,841,084 | 4,849,144 | 8,060 |
| Direct | `window` | 3 | 1,833 | 1,833 | 10,413,392 | 10,421,192 | 7,800 |

## Reproduction

Run `python3.13 -IB vortex_demand.py` in this directory to recompute the
tables from the [saved run](../mixed-group-intake/runs.json), the two
frozen file identities and the compact layout and request records. The
script never executes a query. With the original files, regenerate both
summaries using the [physical inventory example](../../../../shardloom-vortex/examples/physical_encoding_inventory.rs)
and compare the exact extract. This only inspects storage. The request
fields come from the verified original packets.

```sh
for mode in prepared direct
do
    "$inventory" "$source_dir/$mode.vortex" --summary-only \
      --max-total-segment-bytes 1073741824 --max-flat-references 65536 > "$scratch/$mode.json"
done
python3.13 -IB vortex_demand.py --extract "$run" "$scratch/prepared.json" \
  "$scratch/direct.json" | diff - vortex-demand.json
```

The first argument to `--extract` is the original candidate directory.
The example above uses `prepared.vortex` and `direct.vortex` as names
for the two frozen inputs. Their SHA-256 identities must match.
CG-5 and CG-6 remain open.
