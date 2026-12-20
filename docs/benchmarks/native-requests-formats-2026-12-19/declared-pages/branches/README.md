# Reusing checked CSV columns across branches

Retain the change on `76a308e3f`. The [first-use control](../../first-use/optional-owners/README.md)
on `3cafc30a7` took 30.509513 engine seconds and 95.366182 workflow
seconds. The new reader took 12.509360 and 79.281187 respectively.
Work inside `collect()` outside the engine increased from 60.920777 to
62.815961 seconds. The new reader does more work during discovery.

## Seconds per 159 requests

Only CSV ran again. This table carries over the other input results from
the retained control. Polars exposes no comparable engine clock. Each
column covers one input and the same request sequence. No input preparation
is charged to these read clocks.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 3.905 | 3.907 | 3.934 | 3.937 | 3.925 | 3.919 | 3.902 |
| Engine execution | Unavailable | 3.974 | 3.777 | 12.509 | 7.333 | 29.067 | 5.341 | 5.294 |
| Other work inside `collect()` | Unavailable | 1.219 | 0.979 | 62.816 | 0.992 | 0.987 | 1.055 | 1.050 |
| **Public `collect()`** | **2.043** | **5.194** | **4.756** | **75.325** | **8.325** | **30.053** | **6.396** | **6.344** |
| Result delivery | 7.032 | 0.020 | 0.020 | 0.022 | 0.019 | 0.021 | 0.024 | 0.023 |
| **Complete workflow** | **9.126** | **9.119** | **8.682** | **79.281** | **12.281** | **33.999** | **10.339** | **10.269** |

## What changed

| Profile | Calls | Engine change (s) | Public collect change (s) | Workflow change (s) |
| --- | ---: | ---: | ---: | ---: |
| Small | 49 | −0.056944 | −0.049293 | −0.033359 |
| Shuffled | 49 | −1.134025 | −1.071521 | −1.070687 |
| Million | 49 | −10.799153 | −10.065155 | −10.062140 |
| Scale | 12 | −6.010030 | −4.919000 | −4.918809 |

* Both builds checked 58,671,985,254 bytes at discovery and decoded
  115,007,550 rows with the same projections and worker counts. Additional
  reads fell from 22,445,147,097 to 5,774,570,990 bytes. Read requests
  fell from 342,631 to 88,169 and input batches from 30,151 to 18,311.
* All 60 calls with fewer reads improved on the engine, collection and
  workflow clocks. Of those, 43 avoided the second read completely and
  17 still read some data. Calls requiring no second read rose from 77
  to 120. On the largest inputs, the main join fell from 2.565884 to
  0.421514 engine seconds and top-k from 5.224540 to 3.690332.
* The other 99 calls added 0.009947 engine seconds and 0.597725 workflow
  seconds together. In all, 46 engine times rose. The largest increase
  was 0.022772 seconds on request 729. A single pass cannot separate
  individual timing variation from small effects of a change.
* Peak reservations across the series were 309,239,157 bytes before and
  309,238,149 after. The largest top-k still reread 1,714,956,394 bytes.
  Reducing first-read validation and bounding the payload kept for wide
  results remain separate opportunities.

## Checks and replay

The isolated CSV run followed 53 separate correctness controls, with a
fresh session, two workers, 2 GiB per request and one attempt per request.
All 20 inputs matched byte for byte. Archived packets were checked against
their sealed jobs, runtime digests, resource guards, no-fallback reports,
complete results and the frozen reference. All 159 parent and candidate
answer digests match, including the three fields scored with tolerances.
The two [reader traces](reader.csv) and [parent counters](prior-reader.csv)
retain request-level physical observations. There was no Polars execution.

This offline check verifies the compact evidence and reprints the table.
It cannot recreate the uncommitted full answer payloads from their digests.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/declared-pages/verify_pages.py --branches --regressions
```
