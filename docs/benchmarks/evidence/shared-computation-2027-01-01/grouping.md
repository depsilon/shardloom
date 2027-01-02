# Series 5D grouped state across deliveries

On the 220 independent controls, 21 used fewer aggregate states and
199 used the same number. The totals fell from 1,017 to 807 states,
776 to 566 partial merges and 1,769,940 to 1,474,403 incoming group
mappings. The controls count physical operations. No timings or profiles
were collected. G223 remains the accepted reference, G246 the architecture
comparison and G247 a one-pass observation.

## Ownership decision

The [existing admission](../../../../shardloom-vortex/src/local_primitive_relational_batch_parallel.rs)
already lets one cursor lend complete batches when an exact reduction
has one bounded region with no row limit, recording or spill. Previously
each lent batch opened another group table. The
[shared reduction](../../../../shardloom-vortex/src/local_primitive_relational_scan_parallel.rs)
now keeps one table for a portion of consecutive deliveries when the bound
aggregate has group keys and admits exact contiguous merges. Source name,
format and query identity are irrelevant. Scalar totals, order-sensitive
floating sums, serial plans and independently owned ranges retain their
existing execution.

The [range owner](../../../../shardloom-vortex/src/local_primitive_relational_ranges.rs)
caps each portion at four original batches, the row target in whole
batches and the [available credit](../../../../shardloom-vortex/src/local_primitive_relational_range_budget.rs).
For `n` estimated batches and `w` admitted lanes it also caps depth at
`ceil(n / w)` and `floor((n - 1) / (w - 1))` when `n > w > 1`.
This keeps at least one estimated job per lane even with a short last
batch. Actual filtering and EOF can shorten the window. Two lanes may
process four portions in sequence. Completed tasks across operators do
not measure concurrent threads.

The original grant covers the cursor, per-lane work, first batch and
existing summaries. Separate batch estimates charge each extra owner.
Combined estimates already cover a full portion. Additional handles and
owners must fit both remaining capacity and one sixteenth of free pool
credit. [Delivery](../../../../shardloom-vortex/src/local_primitive_relational_scan_assist.rs)
reserves the handle vector lazily and sends one batch if optional admission
fails. Each batch retains its own lease. The worker consumes the original
batches in order without concatenating them. Ordered completion transfers
the first partial and merges later partials by complete group identity.
A short tail precedes a later reader failure. A submission failure stops
delivery and cancellation releases queued owners.

## Completed work

| Control | Input | States | Merges | Incoming mappings |
| --- | --- | ---: | ---: | ---: |
| Q03 | Parquet and ORC each | 16 → 4 | 15 → 3 | 8,871 → 7,060 |
| Q03 | Vortex | 4 | 3 | 7,060 |
| Q03 | IPC | 2 | 1 | 4,548 |
| Q10 | Parquet and ORC each | 16 → 4 | 15 → 3 | 28,984 → 22,846 |
| 17 groups, additive or overlapping DISTINCT | Parquet and ORC each, single region, two or four lanes | 13 → 4 | 12 → 3 | 204 → 51 |
| 16,411 groups | Same single-region controls | 13 → 4 | 12 → 3 | 90,135 → 32,845 |

The remaining changed analytical cases were Q05 and Q13 on Parquet and
ORC, plus Q18 on ORC. All four inputs retained the independent Q03,
Q10 and Q18 populations of 25,298, 93,253 and 336 direct contributions,
respectively. No eligible batch declined or assembled an ordinary joined
row. Q09 remains an ordinary projection control at this revision, with
1,306,965 equality inputs, 261,393 joined rows and 175 groups.

The [generated controls](../../../../benchmarks/traditional_analytics/query_surface/grouping_values.py)
use 98,327 rows with a 23-row tail. Python integers and sets give every
expected group, count, sum and population of distinct non-NULL values.
Three queries, two layouts, one, two and four workers and four inputs
give 72 comparisons. Readback verifies one or 13 physical regions for
Parquet and IPC and one or 25 for ORC. Vortex controls leave the native
layout to the writer. The Vortex overlap query bypasses the ordinary state
and returns the same 17 groups. Single-worker and independent range
controls keep their original counts. In the changed high-cardinality
controls typed measure merges fall from 270,405 to 98,535. Incoming
measure capacity falls from 3,617,056 to 1,385,520 bytes. That count
excludes keys, variable payloads and scratch and accumulates across merges.

## Cost and limits

Source and operator worker grants were unchanged. All 165 controls
reporting source demand preserved input rows, batches, maximum batch
size, data requests, data bytes, metadata bytes, decoded rows and row
group counts. Vortex reports a different read boundary. Completed read
bytes differed in 31 cases and request counts in 30. The wide Top-K
segment requests changed from 221 to 223. Neither run attributes these
differences to a particular release change.

Keeping several batches live can increase the execution peak. It rose by
13,722,542 bytes on Parquet Q10 and 8,121,812 on ORC Q10. On Q03 the
changes were +339,202 and −1,384,684 bytes respectively. The four-lane
single-region DISTINCT controls added 819,762 and 810,573 bytes. Each
figure compares two exclusive native collections with their own start and
completion boundaries. [Session peaks, allocation peaks, retained grants,
output isolation and RSS](memory.md) remain separate observations. Blank
cells indicate unavailable or inapplicable values. No untracked allocation
total was measured.

The changed overlapping sets incurred 2,553 more row-location searches
per case. Q05 added 360 searches on Parquet and 721 on ORC. Q10 added 11
binary searches on each. The changed large-domain controls copied 432
more numeric bytes apiece. ORC Q18 performed 112 more sequential decimal
adds with 16 fewer block merges. The unrelated IPC wide Top-K control
built 258 more numeric bytes. These observations keep the tradeoffs
visible alongside the reduction in partial work.

## Layout and merge alternatives

The [layout control](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_typed_access_tests.rs)
executes SUM, AVG, MIN, MAX and COUNT over the same nullable integer
column. It checks every state and output as the domain grows. The general
owner stores full state records in group and measure order. The typed
owner separates counts, sums and extrema into pages, keeps same-kind
measures together within each group and binds a single-page slice when
possible. Each sum or extremum retains its own count. This comparison
includes allocated capacity, slots and page descriptors, excluding shared
key storage. These are live measure bytes on the tested 64-bit build.

| Groups | Typed pages | General records | Typed slice / paged bindings |
| ---: | ---: | ---: | ---: |
| 1 | 1,088 | 896 | 3 / 0 |
| 8 | 1,088 | 4,480 | 3 / 0 |
| 512 | 45,376 | 286,720 | 3 / 0 |
| 513 | 90,432 | 573,440 | 1 / 2 |
| 1,024 | 90,432 | 573,440 | 1 / 2 |
| 1,025 | 139,744 | 1,146,880 | 0 / 3 |
| 4,097 | 411,280 | 2,294,320 | 0 / 3 |

The one-group case pays 192 bytes extra. A first batch with one group
does not prove that the final domain is small. Keep the existing optional
typed admission, growth and restoration rules. The test also checks
unsigned and floating inputs under both floating policies. It establishes
storage and binding work, leaving cache behavior and runtime open.

[Contiguous partition tests](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_partition_tests.rs)
compare one, four and sixteen ordered partitions on 32,768 rows. At four
partitions with 1,024 total keys, consecutive blocks require 768 incoming
entries with zero overlap. Interleaving the same domain requires 3,072
incoming entries, all overlapping. Partitioning by
[complete keys](../../../../shardloom-vortex/src/local_primitives/compound_count_tests.rs)
remains valuable for bound count jobs with stable ownership and verified
collision handling. Repartitioning arbitrary sequential inputs would
require a new scatter and preservation of first-seen order and error order.

The [exact union control](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_distinct_merge_tests.rs)
checks a balanced tree and a flat merge against independent counts and
decoded serial output. Four partials each contain a long and short batch
with rotated and duplicate labels, changing codes, filtered DISTINCT,
one dominant key, a sparse NULL group and NULL values. Both combinations require
three pairwise merges. The balanced tree requires two intermediate
results before the final merge. Retain ordered incremental completion
for the current consumer. No additional partial or scheduling round was
introduced. [Budget and cancellation tests](../../../../shardloom-vortex/src/local_primitive_relational_scan_assist_tests.rs)
and [real scan tests](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_track_a_tests.rs)
cover unavailable handle credit, an incomplete last portion, late decoder
failure, cancellation, first-seen order and complete cleanup.

## Reproduction and checks

The [prior release](arithmetic.md#build-and-replay) supplied the first
148 diagnostic records. Its installed diagnostic library ran the new
72 controls with the same fixture as both new builds. An early fixture
requesting a split ORC file still produced one stripe. The comparison
uses the corrected fixture and verifies actual region counts. The archive
rejects the earlier layout.

The new runtime was built from `fb648f5dedc4d8924f77fbaeb41e2960cf657565`
with the release features and observation split in the prior procedure.
The installed files matched these SHA-256 values.

| Artifact | Diagnostic | Ordinary |
| --- | --- | --- |
| Native extension | `ac913157d4d969148b56d3415b2d1b8e139ade25742e0efcd2cf9e6beb6a599b` | `679e0939518adeb59e710c443081a5ce4a8ce26565d255faed81dac294308cb2` |
| CLI | `d1ed2abade72b8bbdd98ae0a88050fd86eb7a1994b16c64d275df5883c7f76fa` | `9a87b64be9825696fa1840e09e14aacd430fa770503c3016119c6888453d5b70` |
| Wheel | `b6ff34785b1c848d4d32f54dc492d0ba4e9113f53ce26ff20fe27b3fc495e319` | `a14fdbdf42ca77b5ff5f2f91e5c0e4b26cc58c2bff9d28d621a087e72600ecd6` |

Follow the [installed procedure](README.md#measurement-limits-and-reproduction)
with the complete 22-query manifest, then run the same
[driver](../../../../benchmarks/traditional_analytics/query_surface/physical_parity.py)
separately with `--operators`, `--computation` and `--grouping`. Supply an
installed `--library` and a fresh `--out` each time. Only the diagnostic
installation takes `--observed` and the separate
[reservation controls](memory.md#reproduction). Both builds passed
88 analytical, 28 operator, 32 arithmetic and 72 grouping checks. The
diagnostic installation passed 191 tests. The ordinary installation passed
119 public tests and 280 ranked controls. Neither used external execution.

The workspace passed 3,454 tests, the native release-feature suite passed
6,001 with 42 ignored, and the CLI passed 1,452. The extended native
suite includes the dictionary merge tree and the layout checks above.
Formatting and workspace, reader, release and observation Clippy checks
passed with warnings denied for Clippy. The 33 focused Python checks
include an offline replay of the six tables, the execution boundaries
and the increases in work and retained credit. The archived numbers
apply to the specific controls and builds listed here.

Use the [offline archive](../../../../benchmarks/traditional_analytics/query_surface/physical_archive.py)
to compact those reports. The ordinary report order follows the diagnostic
order, excluding the six reservation controls. Omit `--ordinary` for the
historical diagnostic baseline. `--prior-grouping` accepts the archived
5C and 5D libraries and leaves later join counters empty. Each invocation
also exports `joins.csv` for the join comparison. Use a new
output directory in each case.

```sh
python benchmarks/traditional_analytics/query_surface/physical_archive.py \
  --all "$QUERIES" --ops "$OPERATORS" --inputs "$INPUTS" --group "$GROUPS_FILE" \
  --memory "$RESERVATIONS" --ordinary "$QUERIES2" "$OPERATORS2" "$INPUTS2" "$GROUPS2" \
  --prior-grouping --out "$NEW_DIRECTORY"
python -m unittest discover -s python/tests -p test_grouped_execution_evidence.py
```

| Table | 5C | 5D | Contents per revision |
| --- | --- | --- | --- |
| Computation | [before](grouping/before/computation.csv) | [after](grouping/after/computation.csv) | All 74 computation fields for 220 controls |
| Groups | [before](grouping/before/groups.csv) | [after](grouping/after/groups.csv) | Corresponding grants, positions, binding decisions, remaps and source evidence |
| Reservations | [before](grouping/before/reservations.csv) | [after](grouping/after/reservations.csv) | 220 collection boundaries and six isolated controls |

The compiler storage guard stopped an initial build. A subsequent baseline
preflight also refused admission before execution. Both safeguards remained
in force. Redundant staging files, superseded development libraries with
verified provenance, clean inactive worktrees and rebuildable compiler
outputs were retired. The accepted references, active distributions,
installed environments and compact results remained available.
