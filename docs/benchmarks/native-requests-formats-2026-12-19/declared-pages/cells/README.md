# Checking declared numeric cells and delimiters

Keep this CSV and TSV reader change. CSV engine execution fell from
12.509360 to 10.267016 seconds across the same 159 requests. Public
collection fell by 8.920047 seconds. Every public call improved with the
same input bytes, workers, projected columns and batch counts. These
observations do not measure TSV speed or separate the individual changes.

## Timing comparison

Seconds summed over 159 requests per column. Only the CSV column replaces
the [previous table](../branches/README.md). Polars has no comparable
engine clock. Other work in collection is a difference between two clocks.
It includes first-read validation and cannot be attributed entirely to it.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 3.905 | 3.907 | 3.920 | 3.937 | 3.925 | 3.919 | 3.902 |
| Engine execution | Unavailable | 3.974 | 3.777 | 10.267 | 7.333 | 29.067 | 5.341 | 5.294 |
| Other work inside `collect()` | Unavailable | 1.219 | 0.979 | 56.138 | 0.992 | 0.987 | 1.055 | 1.050 |
| **Public `collect()`** | **2.043** | **5.194** | **4.756** | **66.405** | **8.325** | **30.053** | **6.396** | **6.344** |
| Result delivery | 7.032 | 0.020 | 0.020 | 0.022 | 0.019 | 0.021 | 0.024 | 0.023 |
| **Complete workflow** | **9.126** | **9.119** | **8.682** | **70.347** | **12.281** | **33.999** | **10.339** | **10.269** |

| Profile | Engine change (s) | Public collection change (s) | Workflow change (s) |
| --- | ---: | ---: | ---: |
| Small | −0.004836 | −0.028235 | −0.042364 |
| Shuffled | −0.121054 | −0.463262 | −0.463800 |
| Million | −1.251994 | −4.047506 | −4.047861 |
| Scale | −0.864460 | −4.381045 | −4.380194 |

Engine times fell on 99 requests. The largest increase was 0.535 ms on
707, a product left join followed by grouping. The largest improvement
was 0.639745 seconds on 792, the wide top-k request. Three complete
workflows increased, by at most 0.443 ms. One observation per request
does not establish how much of the change will repeat.

## Same reader work

The [shared delimiter scanner](../../../../shardloom-cli/src/sql_local_source_runtime/delimited.rs)
locates quotes and separators in eight-byte words. The same state machine
still validates each record. During discovery the [declared decoder](../../../../shardloom-cli/src/sql_local_source_runtime/direct_text.rs)
can prove a bounded numeric token fits its type without producing a value.
JSON list children follow the same rule only when the caller needs no
values. Unproven spellings and boundaries still use the ordinary parser.

Both [receipts](verified.json) refer to the same [reader counters](../branches/reader.csv).
They account for 58,671,985,254 discovery bytes, 5,774,570,990 additional
data bytes, 88,169 read requests, 18,311 batches and 115,007,550 decoded
rows per build. Peak reservations were 309,238,149 and 309,237,909 bytes.

## Checking the result

Use the [format protocol](../../README.md) with only CSV selected. The
[parent](../branches/run.json) at `76a308e3f` and the [current build](run.json)
at `79b141192` have the same Python and benchmark sources. The 20
regenerated files were byte-identical. Independent readback receipts
bind each generation. All 53 separate controls passed. The new build ran
one isolated pass with two workers, 2 GiB and the 120-second limit.
All 159 declarations and answers matched the archived parent, including
three fields checked with tolerance. No other reader or Polars was timed.

Use the following offline check to validate the full chain and print the
per-request increases and timing table. Answer digests bind the original
packet checks. They cannot recreate the full results.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/declared-pages/verify_pages.py --cells --regressions
```
