# Reuse validated text across unmatched outer join rows

**Retain `346ba30cc` over [`3ee483f20`](../lazy-operations/README.md).**
On the original 489 requests, engine time fell 0.220669 s and complete
workflow fell 0.834287 s. The two largest prepared outer joins together
saved 0.167124 s in execution. A launch difference accounts for much of
the remaining workflow change.

## When an absent row needs no value

The [shared join validator](../../../../../shardloom-vortex/src/local_primitives/native_relational_match_source.rs)
previously discarded the entire frame's opportunity to use a build
column's coverage when any match was absent. It now checks which
coordinates are present before asking that field's coverage bitmap or
OnPair token directory about a row. Missing positions keep their
ordinals. They never count as hits or earn evidence for row zero.
Keys, outputs and probe columns retain their own checks. A later
failure has the same position as in ordinary selected validation.

The [index mask](../../../../../shardloom-vortex/src/local_primitives/native_relational_indices.rs)
borrows the original index buffer. It requests memory only at the first
unproved value. If that reservation fails, the existing Vortex selected
validator still checks the outstanding prefix. See the
[source and ownership checks](../../../../architecture/source-aware-execution-review-2026-12-13.md#outer-joins-with-missing-build-positions).

In the [repeated join fixture](../../../../../shardloom-vortex/src/local_primitive_relational_join_selected_tests.rs)
the left join previously gathered 8,192 positions. It now gathers
2,048. In the last three frames 4,608 present positions reuse proof
and 1,536 have no match. The inner control still reuses 6,144. Both
executions of each join check all 16,384 logical cells.

## Observations

Each column sums 159 requests in seconds. The 12 additional interface
controls enter the totals below. The Polars comparison reuses saved
observations. It exposes no comparable engine clock.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.955 | 2.955 | 2.961 | 2.955 | 2.956 | 2.964 | 2.951 |
| Engine execution | Unavailable | 3.972 | 3.684 | 10.259 | 4.911 | 29.146 | 5.054 | 5.015 |
| Other work inside `collect()` | Unavailable | 1.154 | 0.913 | 56.589 | 0.929 | 0.922 | 1.001 | 0.984 |
| **Public `collect()`** | **2.043** | **5.127** | **4.597** | **66.849** | **5.840** | **30.067** | **6.055** | **6.000** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.017 | 0.017 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **8.099** | **7.569** | **69.827** | **8.811** | **33.041** | **9.040** | **8.972** |

| Original 489 | Parent | Present positions | Faster requests |
| --- | ---: | ---: | ---: |
| Setup and declaration | 8.983194 | 8.950519 | 285 |
| Engine execution | 12.909533 | 12.688864 | 301 |
| Other work inside `collect()` | 3.693984 | 3.112858 | 289 |
| Public `collect()` | 16.603517 | 15.801721 | 299 |
| Result delivery | 0.057583 | 0.057767 | 179 |
| Complete workflow | 25.644295 | 24.810008 | 326 |

The matched 318 fell 0.022851 s in execution and 0.060536 s in workflow.
Prepared Vortex fell 0.194516 s and 0.204940 s respectively. The first
CLI join spent 23.431 ms outside the engine in collection, down from
588.696 ms. Keep both observations. Excluding only that request as a
sensitivity check, workflow fell from 25.031338 to 24.765810 s.
macOS indexing was active before execution. A single pass cannot
isolate environmental effects or explain the launch variation.

| Engine seconds | Prepared parent | Prepared current | Direct parent | Direct current |
| --- | ---: | ---: | ---: | ---: |
| 705 entity left join | 0.280386 | 0.189345 | 0.284591 | 0.193517 |
| 709 full outer join | 0.309248 | 0.233165 | 0.309370 | 0.233712 |
| 791 inner join control | 0.626815 | 0.620213 | 0.648499 | 0.635182 |
| All 34 joins including multiway | 2.511115 | 2.325579 | 2.563464 | 2.344783 |

The other 636 workflows rose from 120.438424 to 120.719473 s.
CSV added 0.504327 s and Avro added 0.027228 s. ORC and direct
Vortex together saved 0.250508 s. Reader work and all 477 source
worker counts matched. The [input records](candidate/sources.csv)
match the [actual parent](../lazy-operations/candidate/sources.csv)
on all 80 file digests, lengths, row counts and original IPC hashes.
The 16 of 20 direct matches in the historical admission field refer
to the files before the [offset-width change](../../offset-width/README.md).

| All 1,125 | Parent | Present positions | Faster requests |
| --- | ---: | ---: | ---: |
| Setup and declaration | 20.831988 | 20.785617 | 663 |
| Engine execution | 62.535602 | 62.059119 | 644 |
| Other work inside `collect()` | 62.585643 | 62.553833 | 511 |
| Public `collect()` | 125.121245 | 124.612952 | 624 |
| Result delivery | 0.129485 | 0.130912 | 351 |
| Complete workflow | 146.082718 | 145.529480 | 684 |

## Verification

The [receipt](runs.json) binds both native artifacts, source trees,
41 dependencies, 560 public checks and 212 format checks. One pass
used two workers, 2 GiB and the existing 120 s per-request deadline.
All 1,125 answers matched with 21 tolerance fields and no fallback.
The two original failures remain recorded. The first offline replay
was missing the standalone archive checker. Pinning the existing
checker to the candidate seal completed verification without running
any request again.

Formatting, workspace Clippy, 3,442 default workspace tests, 5,292
Vortex tests, 1,406 CLI feature tests and nine optimized-release join
tests passed. The installed wheel passed all 646 tests without skips.
The checks retained 343 declarations including 28 typed windows and
18 paired checks across the module, context and session APIs.

Replay the compact evidence and show each slower request without opening a source.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --nullable-matches --regressions
```

The [verifier](../verify_first_use.py) checks identities, paired clocks,
source work and file hashes. Full answer replay requires the local packets.
