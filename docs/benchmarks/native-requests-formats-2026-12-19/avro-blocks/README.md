# Sizing Avro batches from an admitted block

Keep the [decoder change](../../../architecture/request-costs-2026-12-17.md#sizing-avro-batches)
measured on `c2a6170bd`. All 159 Avro requests passed. Engine time fell
from 30.068279 to 29.695843 seconds. The 12 largest requests accounted
for 0.364371 of the 0.372437 seconds saved. The small profile got slower.
One observation per build does not establish repeatability.

## Same 159 requests per column

Only Avro ran again. The [CSV comparison](../csv-handoff/README.md) carries
the other saved columns forward. Times are sums in seconds, rounded after
addition. Each column represents its own measured revision. Public collection
includes engine execution. Complete workflow adds setup and delivery to
collection. Polars exposes no comparable engine clock.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 5.066 | 5.073 | 5.280 | 5.143 | 5.335 | 5.121 | 5.078 |
| Engine execution | Unavailable | 3.978 | 3.694 | 30.787 | 7.303 | 29.696 | 5.390 | 5.338 |
| Other work inside `collect()` | Unavailable | 1.042 | 0.803 | 93.777 | 0.832 | 0.859 | 0.879 | 0.875 |
| **Public `collect()`** | **2.043** | **5.021** | **4.497** | **124.564** | **8.135** | **30.554** | **6.269** | **6.214** |
| Result delivery | 7.032 | 0.019 | 0.019 | 0.022 | 0.019 | 0.022 | 0.023 | 0.023 |
| **Complete workflow** | **9.126** | **10.106** | **9.589** | **129.866** | **13.296** | **35.912** | **11.413** | **11.314** |

## What changed

The number of batches handed to the shared engine fell from
[215,608](prior-reader.csv) to [154,301](reader.csv). It decreased for 156
requests and stayed the same for three. Every pair used the same source
workers, field counts, physical rows, data requests, bytes and row groups.
The readers still made 127,253 data requests for 16,655,292,348 bytes and
decoded 115,007,550 rows. They wrote no prepared input. This change leaves
block discovery, decompression and field traversal in place.

| Input profile | Requests | Faster in engine | Prior engine seconds | Current engine seconds |
| --- | ---: | ---: | ---: | ---: |
| Small | 49 | 3 | 0.118079 | 0.122473 |
| Shuffled | 49 | 26 | 1.528953 | 1.527429 |
| Million | 49 | 29 | 14.508554 | 14.497619 |
| Scale | 12 | 10 | 13.912693 | 13.548322 |

In engine time, 68 requests improved and 91 regressed. Slot 792, the
largest top-K, saved 0.124843 seconds. Slot 716, a set reduction, had
the largest increase at 0.017190 seconds. Public collection improved on
56 requests and the complete workflow on 39. Total collection went from
30.892062 to 30.554433 seconds. Higher setup and delivery costs reduced
the complete workflow gain to 0.156773 seconds.

## Verification and scope

The [run](run.json) preserved the two-worker and 2 GiB limits, 120-second
timeout and fresh process per request. All 53 independent controls passed.
Independent readback covered 8,005,012 rows. All [20 files](sources.csv)
matched the previous 924,972,151 bytes by SHA-256. Each frozen request ran
once. The [paired audit](verified.json) compared the raw declarations and
typed results on both builds, checked native execution without fallback and
confirmed identical answers. Three statistical fields on each build used
the existing tolerance against the oracle.

The portable check verifies the saved commitments, order, [clocks](observations.csv)
and work counters. It lists every increase in engine, collection or workflow
time with the signed differences in that order. Checking raw answers again
requires the original local archives. The historical [direct Vortex
failure](../README.md#direct-vortex-window) remains separate.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/avro-blocks/verify_avro.py --regressions
```

For a separately authorized run, follow the [format procedure](../../../../benchmarks/traditional_analytics/query_surface/README.md#reproduce-on-a-clean-committed-build)
with `--only-format avro` throughout on the measured revision.
