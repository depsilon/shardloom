# Reuse predicate masks, group keys and integer membership across reductions

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop the combined trial.** All 444 answers passed. Engine time across
four inputs fell 81.996 ms, but the complete 111 Parquet workflows
took 33.294 ms longer. Keep [Short page cutoffs](../shared-short-page-cutoffs/README.md)
as the reference. The comparison changed several mechanisms at once.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.507986 | 4.526944 | 4.902397 | 4.935691 |
| Direct Vortex | 7.838324 | 7.815624 | 8.358767 | 8.335975 |
| ORC | 6.394191 | 6.391136 | 6.784705 | 6.777030 |
| Arrow IPC | 3.952632 | 3.877433 | 4.347306 | 4.268982 |

Revision `4a705fda65930705acd3540cdf0f7f05cff67d55` compared with
[Short page cutoffs](../shared-short-page-cutoffs/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The 25 grouping statements on each input improved in aggregate.
All 16 text and integer pair cases and all eight conditional cases
were faster. The skewed input alone accounted for 72.9 ms of the
75.0 ms increase on high-cardinality grouping. The subsets overlap.
They measure complete statements and cannot establish how much
time any single mechanism saved.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Conditional measures | 8 | 417.676 | 348.626 |
| High cardinality | 16 | 412.243 | 487.265 |
| Text and integer pairs | 16 | 1,022.014 | 832.812 |
| Two integers | 16 | 426.880 | 403.191 |
| Ranked groups | 4 | 162.114 | 162.821 |
| Distinct | 20 | 244.843 | 246.628 |
| All grouping | 100 | 3,548.391 | 3,363.852 |
| All queries | 444 | 22,693.133 | 22,611.137 |

The following observations describe the tested revision. Only the
evidence moves into the accepted tree.

The shared Rust expression evaluator uses the same predicate words as
filters for compatible numeric CASE branches. Adjacent measures can
use the same comparison or its known-false positions. A NULL comparison
selects neither THEN branch. Each output finishes validation before the
next branch is read. Other expressions keep their lazy evaluation.

The grouped reducer can reuse physical key positions when the full
group key decides order. A large resident integer batch can establish
the first cutoff after an initial block. The cutoff requires enough
distinct groups. A complete ordered run or integer directory can supply
the winners. The ordinary stable sort still handles final order and
pagination. Ranking by an aggregate must wait for all contributions.

Partial merges match dictionary labels by value and align overlapping
integer intervals. An exact lookup handles unmatched groups. Scalar
integer DISTINCT unions shifted membership words, including a partial
word at the unsigned limit. Grouped DISTINCT combines adjacent bits
only for the same group and value block.

### Independent checks

- In each of two 145-row executions, a pair of complementary measures
  consumed 290 branch positions from 145 shared predicate positions.
  Neither produced a Boolean column. An identical third output reused
  the completed column once per delivered batch.
- Each of two local states held 2,048 groups and 135,536 reserved
  bytes. It handed off seven groups and 14,488 bytes in both directions.
  These two snapshots compare live state with the sealed handoff in
  the trial build. They do not establish a peak or a parent delta.
- With 1,285 mixed groups, equal integer ranges matched 1,280 ordinals
  and shifted ranges matched 768. The remaining five and 517 used
  exact probes. NULL keys and different dictionary positions were
  included.
- Two 4,145-row clustered dictionaries represented the same values in
  reverse physical order. With the filtered and unfiltered measures,
  the scalar integer sets visited 5,251 and 5,247 positions and converted
  5,228 and 5,229 non-NULL integers. Merging prepared no new keys and
  repeated no conversions. A separate grouped input combined ten
  non-NULL updates into five word inserts, including a repeated value
  across group boundaries.
- The integer domain control held 8,192 bytes for 4,096 distinct values.
  Equal domains merged under a full grant. Sparse growth failed when
  credit was exhausted and succeeded after release. Cancellation
  returned the remaining credit.

A separate 72,006-row check moved a group from rank 18,383 to first
with six late rows. Every input returned the expected total of
1,000,020. All 40 checks passed with one and four workers, including
both key directions, mixed keys, offsets and 24,000 conditional
groups with DISTINCT. Another 24 independent ordering checks and 128
decimal grouping controls passed.

The build passed 1,863 selected native tests, 102 CLI tests, 71
installed-package checks and the workspace suite. Six selected
native tests were ignored. SQL, typed relations, the DataFrame API,
workflow and CLI agreed on nullable conditional sums across the four
inputs. No CPU study or competitor rerun was performed.
