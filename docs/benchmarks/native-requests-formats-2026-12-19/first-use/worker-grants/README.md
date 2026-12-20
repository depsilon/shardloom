# Worker limits in the shared pool

**Retain `8ab8c06bb`.** The shared scheduler could run two chunk
workers on a one-worker grant. A second defect counted a worker
parked behind a limit as waiting for input. Both failed in small
tests on the prior implementation. The [current tests](../../../../../shardloom-vortex/src/local_primitives/aggregate_chunk_jobs_tests.rs)
check the limit while another caller continues using the pool.
These are correctness fixes independent of the timing decision.

The 489 original workflows fell 0.115396 s (0.44%), with 221 faster.
Across all 1,125, the workflow sum **rose 0.189523 s** against the
latest retained observations for each input. Engine time rose 0.002624 s
on that larger set. The check used two workers per request. It cannot
measure the effect of a narrower grant on a wide pool, establish a
repeatable improvement or attribute differences to scheduling.

## How the grant travels

- [Aggregate chunks](../../../../../shardloom-vortex/src/local_primitives/aggregate_chunk_jobs.rs)
  reserve a lane for the caller. [Ordered ranges](../../../../../shardloom-vortex/src/local_primitive_relational_ranges.rs)
  reserve one when the caller drains batches. A summary already runs
  its last partial on the caller. Physical worker IDs can exceed the
  number of lanes in the grant. Count active jobs separately.
- The [existing queue](../../../../../shardloom-exec/src/compute_pool_group.rs)
  takes the oldest eligible job. A queued task still owns its bytes
  and position when its group cannot run. Other callers can use
  idle workers. A narrower group reserves its counter once. Completing
  the job releases the slot before publication. The result keeps its
  separate memory credit until consumption or drop.
- [Optional observation](../../../../../shardloom-exec/src/compute_pool_observation.rs)
  records sleeps by their entry condition. An interval with queued
  work, an unused worker and no eligible job also covers work that
  arrived while workers were already asleep. It ends when eligibility
  returns or the queue closes. Per-worker extrema include unused
  workers. The clocks overlap. Ordinary execution leaves the extra
  timers disabled. PulseWeave advice still requires an applied decision.

## Timings

Each input column covers the same 159 requests in seconds. The
Polars Parquet results were reused. Only ShardLoom has a measured
engine clock. The twelve interface controls are separate from the table.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 3.271 | 3.269 | 3.282 | 3.267 | 3.269 | 3.267 | 3.268 |
| Engine execution | Unavailable | 3.983 | 3.706 | 10.376 | 4.927 | 29.306 | 5.270 | 5.264 |
| Other work inside `collect()` | Unavailable | 1.165 | 0.921 | 56.216 | 0.936 | 0.930 | 0.999 | 0.991 |
| **Public `collect()`** | **2.043** | **5.148** | **4.627** | **66.591** | **5.863** | **30.236** | **6.269** | **6.256** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.017 | 0.018 | 0.022 | 0.021 |
| **Complete workflow** | **9.126** | **8.436** | **7.913** | **69.891** | **9.146** | **33.523** | **9.557** | **9.545** |

### Original 489 including all interface controls

The [selected-code build](../selected-codes/README.md) supplied this
entire control. Setup, public collection and result delivery count
once each. Engine time is part of public collection. All differences
use unrounded observations.

| Clock | Parent | Candidate | Change | Faster |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 9.905389 | 9.903162 | −0.002228 | 235 |
| Engine execution | 13.094688 | 12.970169 | −0.124519 | 202 |
| Other work inside `collect()` | 3.125825 | 3.137199 | +0.011375 | 158 |
| Public `collect()` | 16.220512 | 16.107368 | −0.113144 | 202 |
| Result delivery | 0.057867 | 0.057842 | −0.000025 | 230 |
| Complete workflow | 26.183768 | 26.068372 | −0.115396 | 221 |

| Population | Engine change | Workflow change | Faster workflows |
| --- | ---: | ---: | ---: |
| Parquet and IPC (318) | −0.097592 | −0.083481 | 145 |
| Prepared Vortex (159) | −0.026956 | −0.031201 | 69 |
| Interface controls (12) | +0.000029 | −0.000714 | 7 |

The first CLI join (795) took 0.044902 s end to end, down from
0.044985 s. Excluding it only as a sensitivity check gives 26.138783 s
and 26.023470 s across the remaining 488. Median setup across 459
DataFrame declarations changed from 20.742 to 20.743 ms. The largest
engine decrease came from top-K 792 (44.63 ms). The largest increase
came from join 791 (16.10 ms).

### Supplementary 636

Only ORC uses the [separate stripe control](../../orc-stripes/README.md).
Using the older ORC measurements would count the same reader change
twice. The other three inputs use the selected-code build.

| Input | Engine change | Public collection change | Workflow change | Faster workflows |
| --- | ---: | ---: | ---: | ---: |
| CSV | −0.023235 | +0.358270 | +0.371870 | 70 |
| ORC | −0.088029 | −0.114339 | −0.317873 | 157 |
| Avro | +0.300815 | +0.311761 | +0.314090 | 58 |
| Direct Vortex | −0.062409 | −0.055823 | −0.063168 | 70 |
| All 636 | +0.127143 | +0.499869 | +0.304919 | 355 |

CSV spent 0.381505 s more outside engine execution during collection.
Most of the Avro increase was inside the engine. Source worker counts
on all 477 compatible reader observations match. Recorded discovery,
data and metadata bytes, decoded rows and prepared bytes written
also match. Peak reservations varied within the 2 GiB limit.

## Verification

The [receipt](runs.json) binds one ordered pass of 489 then 636 to
the measured source, native CLI and extension. All 1,125 answers
matched, with 21 tolerance fields and no fallback. There were 560
public controls, 212 format controls, 343 declaration comparisons and
18 installed declaration pairs. No external engine ran. Source and
installed checks cover the same API, with 645 installed tests passing
and none skipped.

Workspace formatting and Clippy passed along with 3,442 workspace
tests. The feature builds passed 5,290 Vortex tests (42 ignored)
and 1,406 CLI tests. Release checks covered 24 queue tests and eight
targeted Vortex tests.

Reconstruct the clocks and list every increase from the compact
records without executing a query.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --worker-grants --regressions
```

The [verifier](../verify_first_use.py) checks the controls, requests,
source and answer digests, limits, worker counts and timing arithmetic.
Rechecking each underlying value requires the retained local packets.
