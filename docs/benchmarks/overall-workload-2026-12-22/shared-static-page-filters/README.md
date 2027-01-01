# Reuse immutable predicates on bounded Vortex pages

[Timing breakdown](timings.md) · [All 111 calls](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md#comparing-a-change-to-one-reader)

**Retain for direct Vortex.** G220 compared one pass on revision
`06dc17d2880ce768983d122270c35a6be1d28d06` with the direct Vortex column
from [G219](../shared-grouped-dimension-contributions/README.md). All 111
answers matched, including the independently verified truncating cast.
SQL through Arrow fell from 7.368918 to 7.326624 s and engine execution
from 6.842574 to 6.805280 s. The Parquet decision, the other input clocks
and the saved rivals are unchanged. This pass cannot establish how much of
the difference will repeat.

The [native Vortex reader](../../../../shardloom-vortex/src/local_primitive_relational_scan.rs)
executes bounded pages of an admitted file scan. A new
[prepared filter](../../../../vendor/vortex-layout/src/scan/repeated_scan.rs)
can lend its initial conjunct order across single-split calls. It admits
static expressions only. One split cannot use selectivity learned at its
end. Each page still owns its mask, extent, statistics checks and evidence.
Streaming, multiple splits and dynamic predicates keep independent adaptive
state. The ordinary batch readers for Parquet, ORC and IPC do not use this
file API.

The provider fixture constructs four single-split calls that share one
decomposition. Dropping one call leaves three attempts, one empty result
and rows 5, 7, 1, 3 in the requested reverse completion order. A subsequent
two-split execution has independent state. Tests also cover a failed page,
a changed dynamic predicate and per-split pruning. Concurrent cold callers
can construct the same static decomposition before one is published. There
is no cross-generation or completed-result cache.

| Direct Vortex subset | Parent engine, ms | Candidate engine, ms |
| --- | ---: | ---: |
| Four wide lookups | 232.296 | 221.215 |
| Four wide sums | 0.718 | 0.706 |
| Eight cases with 256 MiB | 437.811 | 435.909 |
| TPC-H | 2,643.405 | 2,627.474 |

Engine time fell on 68 calls and SQL through Arrow on 66. The largest
individual engine loss was Q05 at 6.534 ms. Grouping, distinct and sets
rose by 4.374, 0.969 and 0.207 ms. The [case clocks](cases.csv) preserve
every observation. The subsets overlap the family totals.

The provider suite passed 837 tests. Native checks passed 2,046 with six
ignored. Workspace tests, Clippy, notice verification and installed-wheel
checks passed. A concurrent build interrupted an unscored fixture check.
The isolated replacement verified 21 queries per format on the same
revision before timing. The separate 48 weighted join controls matched
the parent, including the 16,939,481-byte maximum native reservation.
The measured pass ran once with other task work idle.
