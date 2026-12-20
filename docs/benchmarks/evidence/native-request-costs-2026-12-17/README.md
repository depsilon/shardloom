<!-- SPDX-License-Identifier: Apache-2.0 -->

# Evidence for the December 17 request cost review

[Interpretation and code owners](../../../architecture/request-costs-2026-12-17.md) ·
[Current work](../../../architecture/phased-execution-plan.md#remaining-work-within-item-20) ·
[Original cases](../../native-requests-2026-12-13/requests.json)

The first diagnostic observed 84 requests once each. A separately
authorized diagnostic observed request 791 once with field labels.
Both were unscored. The operator and adapter probes affect timings.
Only use this packet for attribution and test selection. No workload
or instrumentation is installed by this directory.

## Coverage and identity

- 72 DataFrame actions form the full product of six shapes, four fact
  sizes (4,097, 100,003 shuffled, 1,000,000 and 5,000,000 rows) and three
  file types (Parquet, Arrow IPC and prepared Vortex). The shapes were
  scan sum, selective filter, high-cardinality grouping, join, top-k and
  rolling window. Six SQL actions used shared materialized consumers for
  the small and million profiles in each format.
- Six additional small Parquet actions compared SQL and typed relations
  with the DataFrame join, top-k and window. All 84 actions consumed their
  answers. The 1,884 result rows and schemas agreed with the frozen
  expectations. Both external execution and attempted fallback were false.
  The scored CLI and embedded controls were outside this investigation.
- Release build on Apple M5, 10 cores, 16 GiB, macOS 27.2.1 arm64,
  Rust 1.99.0, Python 3.13.13, PyArrow 25.0.1 and Vortex 0.93.0.
  Two threads, 2 GiB native memory, 2.5 GiB process guard, 120 seconds
  per request. One fresh worker each, original order, no artificial
  pacing or cache control. No new external engine observations.
- The uninstrumented local reference was
  `43a167c2700de5c00386e45d3ddd4c4992cc597b`. The diagnostic build was
  `0e801b2b72c46059fbb3b497602e7bc3bcaf9c12`, tree
  `5afdd7dc23cb2b459d3d90b4ecbeac25d02483d5`. These identify local
  builds. The reviewed production tree does not carry the probes.
- The local seal covered the 84 jobs, runner, runtime and source
  identities. The SHA-256 of the seal was
  `a81c2d9d9fde13becc8b5b8a8e3f9d60ab78414fcdc5631a6bf863d9e3dfa847`.
  The completion record was
  `751bd961b301583d433465097a1c94160449970bd47f6e33acdde06ee14649bd`.
  [Observation hashes](observations.csv) identify jobs, original packets,
  compressed trace logs and answers. The raw inputs, absolute paths, logs
  and per-event payloads remain outside the repository.

## Reconcile the clocks

[requests.csv](requests.csv) holds per-action nanoseconds and counts.
`seq` is the identifier in the original series. Empty input counters
mean unavailable. The enclosing marker in `engine_ns` includes timer
edges. The engine's own counter is `engine_reported_ns`. The clock
identities for each action are

```text
engine = engine_reported + engine_guard_edge
collect = collect_before_engine + engine + collect_after_engine
public = setup + collect + delivery
```

Launch includes interpreter startup up to the first worker stamp.
Standard-library imports, benchmark imports, arguments, job parsing, case
construction, expectations and native library setup precede public work.
Observer import, installation, calibration, trace drain and exit are
diagnostic costs. Supervision is outside the worker. Neither the original
file preparation nor writing a new Vortex artifact ran inside these actions.

Python import, class creation and public-call probes shared the caller
lane with Rust. Each Rust thread recorded nested guards, drained after
the result. The minimum round trip of eleven clock pairs at each end
aligned the time bases. Maximum best round trip and midpoint drift were
both 42 ns. Maximum engine guard difference was 166 ns. Every worker
interval was inside its engine marker. The local reconciliation checked
1,383,127 Rust events and 56,945 Python events. Zero-duration events
contribute to counts only.

- [DataFrame detail](dataframe.csv) aggregates the 72 actions by stage.
  Split intervals at phase edges and give each elapsed slice to the
  deepest open guard. `exclusive_caller_ns` adds up to the phase duration.
  Time with no narrower owner stays visible. Span counts here are touches
  per phase. Use the counts in the request table for whole actions.
- [Engine categories](engine.csv) merge intervals within each category
  across threads. `any_ns` includes time shared with other categories.
  `alone_ns` excludes that overlap. `thread_ns` adds thread durations,
  which may include waiting. It cannot measure CPU usage.
- [Overlap](overlap.csv) partitions elapsed time by the exact set of
  active categories. Each set counts once even when two lanes execute
  the same stage. These durations sum to the enclosing engine marker.
  `engine.outer` includes coordination and unattributed waits.
- [Consumers](consumers.csv) report the nearest measured consumer in
  the same thread's stack. A simultaneous read on another thread cannot
  supply parentage. The table covers only stages with a named consumer.
  In [observations.csv](observations.csv), `hidden_text_calls` counts
  payload conversion guards under hidden validation. The corresponding
  top-k fields isolate conversion under that consumer. Each interval
  is the union across threads. `sql_bind_caller_ns` records exclusive
  time binding SQL inside the public action for each request.
  The remaining named intervals include children unless
  the column name contains `self`.

## A separate field observation for request 791

The second diagnostic build `bd4f0c70cb2163f43ff6283d7d97f16f270553cd`
used the same uninstrumented reference. Its single action produced the
same schema and 31 rows as the frozen answer and the first trace. It
recorded 299,796 native events with none dropped. It invoked no external
engine and attempted no fallback. The SHA-256 identities were

| Record | SHA-256 |
| --- | --- |
| Seal | `274e1817ee1a4a6ebfb9f90c483719410022689596d5f07ac4697b1aa67ae144` |
| Completion | `32ee92a97f7fc11afe304c195742b38ceb715cce6f02ffc8f5d495e91bc9c300` |
| Compressed packet | `6da2bfa144c337bea77f3dc1b482afe6b7a5d2cdede9742a0d97517f34f0342a` |
| Compressed trace | `ead43d4dd4e9d152c27167c4f4722e65a7e1e88bd9150e7e21735bd1ae901480` |
| Build input (4,017,427 bytes) | `a6d06a61795031dfa9b9254f390e6d7f8d2e6dc6b8395346bc14f6ef3ce59e91` |

- [Hidden fields](hidden-fields.csv) groups validation by input side
  and column. Each field had 2,442 frames and 4,901,137 matched rows.
  Count the final output conversion separately. For a selection,
  `selected_rows` includes masked positions, `present` excludes them,
  and `spans` counts consecutive runs among the present source positions.
  Repeated positions count more than once. `conversion_rows` counts
  logical slots in selections that reached conversion. An owner belongs
  to this action alone. `worker_ns` sums conversion intervals, `any_ns`
  merges them and `validation_any_ns` covers the enclosing field checks.
- [Layouts](hidden-layouts.csv) records the top-level array and the
  dictionary values encoding where present. The outcome is `covered`
  for a frame needing no selection, `mask` for a nullable selection
  that changed the type, `proved` for a successful direct check or
  `value` for a selection that needed conversion with matching types.
  Inspection of the same build file established the physical chunk
  layout separately. Reader boundaries can differ.
- [Overlapping fields](hidden-overlap.csv) counts disjoint intervals
  with exactly the named text conversions active among the hidden
  fields. A worker converting the same column concurrently adds no
  time to that interval. These durations sum to 982,219,419 ns.
  This observation shares the count of 6,898 conversions with the
  original trace. Its timestamps belong to a different execution.

## Reconstructing the 14 top-k requests

[Ordering](ordering.csv) uses the original 84 traces. Each top-k
request had a single lane containing all of its copier events. For
each input batch, classify work before initial binding as validation,
or as pending detachment when the input stayed below the compaction
threshold. Then measure key binding, prefix selection, gathering and
rebinding. Include time outside those markers as `unassigned_ns`.
These seven disjoint intervals sum to `elapsed_ns`. Of that time,
`text_ns` is nested in validation and `retained_copy_ns` in gathering.
A validation visit checks incoming rows without retaining them.

The finish interval follows batch processing. Copies outside both
intervals include late payload work and final output. Each copier
visit and its elapsed time belong to exactly one of validation,
pending detachment, retained gathers, finish or outside work.
`outside_output_copies` and `outside_output_ns` are subsets of
outside work. The streaming counters supply rows, detached batches,
detached rows and copied buffer bytes. They do not measure all heap
allocation or physical file reads. A missing copier visit alone
cannot establish that an operator skipped validation.

## Separate writer observations

[Ingest](ingest.csv) records 20 Parquet sources on each of four
revisions. None of these writes ran inside the 84 diagnostics or the
489-request query measurements. Each revision prepared each source
once with two workers and a 2 GiB budget. The repair, integer probe
and text probe ran in that order. The unchanged parent control ran
last. Each output was read back independently against Arrow IPC.
All schemas and values matched. Each Vortex payload also matched the
corresponding frozen file byte for byte. Each revision produced
756,936,729 bytes in 64,258 segments from 8,005,012 input rows.

| Revision | Change | Source read | Write | Reopen | Rounding | Other preparation | Publish | Total ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `b45052f39` | Parent | 23 | 14,281 | 81 | −3 | 92 | 57 | 14,531 |
| `95ddfa171` | Writer progress | 23 | 14,325 | 80 | −5 | 108 | 58 | 14,589 |
| `47e4c3b14` | Integer probe | 23 | 14,136 | 80 | −6 | 101 | 56 | 14,390 |
| `aa058440a` | Text probe | 23 | 13,757 | 79 | −4 | 105 | 59 | 14,019 |

Times are integer milliseconds from prepare through publication.
The sum of primary buckets is capped at the enclosing preparation
interval for each file. Rounding records that adjustment. Conversion,
decode and footer observations overlap other stages. Keep them out
of the sum. The repair fixed forward progress and added 58 ms here.
The two probe changes then reduced the observed total by 570 ms.
The largest fact file accounts for 382 ms of the net 512 ms decrease
from parent to final build. Single observations cannot separate
execution order or ordinary timing variation from code effects.

`source` and `artifact` are byte lengths. The SHA-256 columns bind
each row to its input, actual output, independent readback report
and preparation command receipt. The compact verifier checks file
identities across revisions, distinct receipts, arithmetic and
per-revision totals. Rechecking the values requires the original
files and reports. The 489 cached-input requests cannot measure
ingest or certify that any new writer produces equivalent files.

## Offline verification

From the repository root run

```sh
python3 -IB docs/benchmarks/evidence/native-request-costs-2026-12-17/verify.py
```

The verifier checks all eleven file hashes, request identities, comparison
triples, expected and observed answer digests, no-fallback fields, stage
counts, caller totals, interval unions, field outcomes, copy counts
and the separate writer observations. The [caller checks](../../../architecture/request-costs-2026-12-17.md#checks-at-the-shared-callers)
also reconcile file and operator counts across 84 actions. They check
report and delivery spans on the 72 DataFrame actions separately.
It verifies the compact observations. Independent reconstruction of the
raw intervals and revalidation of answer contents require the retained
local packets. No query timing decision depends on this packet.
