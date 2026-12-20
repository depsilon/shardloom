# Checking declared CSV pages on resident workers

Retain the [ordered page check](../../../architecture/request-costs-2026-12-17.md#checking-declared-records-on-the-admitted-workers).
All 159 comparisons returned matching answers. CSV engine time fell
from 30.581157 to 30.290461 seconds. All 159 public collection and
complete workflow times decreased. These are one observation per side.

## Same 159 requests per column

Only CSV changed from the [first-use build](../first-use/README.md).
Seconds are summed before rounding. The saved Polars observation has
no engine clock. The 12 interface controls are separate.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 4.428 | 4.453 | 4.377 | 4.433 | 4.426 | 4.439 | 4.434 |
| Engine execution | Unavailable | 4.002 | 4.130 | 30.290 | 7.592 | 30.084 | 5.971 | 5.527 |
| Other work inside `collect()` | Unavailable | 1.236 | 0.994 | 60.739 | 1.059 | 1.049 | 1.124 | 1.072 |
| **Public `collect()`** | **2.043** | **5.239** | **5.124** | **91.030** | **8.651** | **31.134** | **7.095** | **6.599** |
| Result delivery | 7.032 | 0.021 | 0.020 | 0.021 | 0.019 | 0.020 | 0.025 | 0.025 |
| **Complete workflow** | **9.126** | **9.687** | **9.598** | **95.428** | **13.104** | **35.580** | **11.559** | **11.058** |

## What changed

CSV collection fell from 124.410627 to 91.029945 seconds. Of that
difference, 33.089986 seconds were outside the engine clock. The source
owner checks declared values before engine execution. No timers were
added to isolate the cost of an individual operation.

| Input profile | Calls | Engine change in seconds | Workflow change in seconds |
| --- | ---: | ---: | ---: |
| Small | 49 | −0.058451 | −0.205839 |
| Shuffled | 49 | −0.075850 | −1.406068 |
| Million | 49 | −0.251014 | −14.331718 |
| Scale | 12 | +0.094618 | −17.532357 |

Twenty-three engine observations rose. The largest increases were
`793 distinct` at +0.153609 s and `791 join` at +0.040603 s.
The largest reservation across all requests was 309,238,581 bytes
before and 309,237,957 bytes after. Individual reservations can grow
when the session admits a second page.

## Protocol and replay

* The retained control is `3665a53c9`. The measured build `a5d6d268b`
  adds only the delimited reader change and its tests and documentation.
  The integrated branch applies the same Rust files to `e2be25c54`.
  The [build record](run.json) pins the native executable, extension
  and receipt digests. Neither the merged build nor TSV received a
  separate timing pass.
* Use the existing format procedure, selecting `--only-format csv` for
  preparation, controls, execution and export. Match the 20 generated
  inputs to their saved hashes and check independent readback. Run 53
  controls before the single ordered observation per request. Use a fresh
  session, two workers, 2 GiB and a 120-second request deadline. No other
  workload or Polars call runs during the pass. No cache manipulation.
* The original packets on both sides were checked for the same declarations,
  complete typed values, tolerances, memory limits and native execution.
  [Recorded hashes](verified.json) cover both traces and both sets of answers.
  The [reader counters](reader.csv) are byte-identical across both traces,
  so one copy suffices. Both checked 115,007,550 rows, with 58,671,985,254
  discovery bytes, 22,445,147,097 additional data bytes and 30,151 batches.
  The source worker field covers the subsequent source scan. Unit tests
  check concurrency during initial validation.
* The offline check uses the compact files and the saved controls.
  It cannot reconstruct the original result payloads from hashes.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/declared-pages/verify_pages.py --regressions
```
