# ORC stripes in the shared range reader

**Retain `807c5c94b` against the [selected-code build](../first-use/selected-codes/README.md)
at `798224294`.** All 159 ORC answers passed. Engine time fell by
2.310114 s (31.54%) and workflow by 2.079967 s (18.02%) in one pass.
The benefit came from the 53 requests that used a second reader. All 53
improved on both measures. The other 106 took 0.158624 s longer overall.
Setup alone rose by 0.196901 s across the full set.

## What changed

The [shared reader](../../../../shardloom-vortex/src/universal_format_io/demanded/independent.rs)
can now divide a prepared, pruned ORC stripe directory among workers.
Each reader starts at its assigned stripe. The existing controller
owns ordered delivery, the worker grant, cancellation and memory credit.
The [ORC adapter](../../../../shardloom-vortex/src/universal_format_io/demanded/orc.rs)
estimates workspace from the largest surviving physical stripe, its
indexes and footer, and a decoded batch with both schema widths. A
missing estimate or a tight grant keeps the ordered reader. All real
allocations still have to fit. Stripe size gives no column-level evidence
for reading a top-K payload twice.

Of those 53 requests, 32 also moved from one to two operator workers,
19 stayed at one and two already used two. The scale top-K request
(792) kept a single operator worker and fell from 1.095656 s to
0.661998 s in the engine. The scale join (791) changed both counts
and fell from 0.542688 s to 0.297326 s. Both effects can contribute
to the overall gain. Six requests needed no data reader, split between
three metadata counts and three empty membership results.

For each pair, projections, batches, decoded rows, stripe counts, reads
and bytes matched. Both runs read 1,070 of 1,119 stripes, made 9,418
data requests, read 435,260,654 data bytes and 3,154,385 metadata bytes,
and decoded 111,134,914 rows in 13,714 batches. Maximum reserved bytes
rose from 305,152,913 to 305,606,225. These counters establish equal
coverage. They cannot measure worker balance or queue waits.

## Same 159 requests per column

Seconds summed before rounding. Only ORC was run here. The other six
ShardLoom columns come from the retained parent, with the same saved
Polars Parquet observations. Public collection includes engine time.
Workflow adds setup and delivery. No cross-format total was scored.
Each following breakdown counts requests where the new time was lower.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 3.267 | 3.269 | 3.269 | 3.469 | 3.267 | 3.274 | 3.273 |
| Engine execution | Unavailable | 3.974 | 3.812 | 10.399 | 5.015 | 29.005 | 5.333 | 5.291 |
| Other work inside `collect()` | Unavailable | 1.158 | 0.916 | 55.834 | 0.962 | 0.919 | 0.992 | 0.990 |
| **Public `collect()`** | **2.043** | **5.132** | **4.729** | **66.233** | **5.977** | **29.924** | **6.325** | **6.281** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.018 | 0.017 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **8.417** | **8.015** | **69.519** | **9.464** | **33.209** | **9.620** | **9.576** |

### All ORC (159)

| Clock | Prior | Current | Change | Lower on |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 3.271732 | 3.468632 | +0.196901 | 3 |
| Engine execution | 7.325117 | 5.015003 | -2.310114 | 71 |
| Other work inside `collect()` | 0.930320 | 0.961963 | +0.031644 | 5 |
| Public `collect()` | 8.255436 | 5.976966 | -2.278470 | 58 |
| Result delivery | 0.016558 | 0.018160 | +0.001602 | 7 |
| Complete workflow | 11.543726 | 9.463758 | -2.079967 | 55 |

### One to two source workers (53)

| Clock | Prior | Current | Change | Lower on |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 1.118820 | 1.187803 | +0.068982 | 0 |
| Engine execution | 6.577220 | 4.257869 | -2.319351 | 53 |
| Other work inside `collect()` | 0.317785 | 0.328902 | +0.011117 | 3 |
| Public `collect()` | 6.895005 | 4.586771 | -2.308234 | 53 |
| Result delivery | 0.005735 | 0.006395 | +0.000661 | 4 |
| Complete workflow | 8.019560 | 5.780969 | -2.238591 | 53 |

### Unchanged worker counts (106)

| Clock | Prior | Current | Change | Lower on |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 2.152912 | 2.280830 | +0.127918 | 3 |
| Engine execution | 0.747897 | 0.757134 | +0.009237 | 18 |
| Other work inside `collect()` | 0.612535 | 0.633061 | +0.020527 | 2 |
| Public `collect()` | 1.360431 | 1.390195 | +0.029764 | 5 |
| Result delivery | 0.010823 | 0.011765 | +0.000942 | 3 |
| Complete workflow | 3.524166 | 3.682789 | +0.158624 | 2 |

## Verification

One isolated execution per request with a two-worker, 2 GiB limit.
The 20 files (8,005,012 rows, 506,677,704 bytes) matched the prior
hashes and independent readback. The 53 controls and both sets of 159
saved observations passed answer, order, resource and no-fallback
checks. The same three tolerated fields were present on both sides.
The [paired record](verified.json) binds input and answer checks,
the parent, the [measured revision and runtime](run.json) and both
reader traces. The [range tests](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_orc_range_tests.rs)
exercise skipped stripes, an uneven tail, multiple files, prefix reads,
limits, errors and release of credit.

Recompute the tables and list every increased clock from the compact
records. Full answer replay requires the local archives.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/orc-stripes/verify_orc.py --regressions
```
