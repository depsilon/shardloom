<!-- SPDX-License-Identifier: Apache-2.0 -->

# Evidence for the December 17 request cost review

[Interpretation and code owners](../../../architecture/request-costs-2026-12-17.md) ·
[Current work](../../../architecture/phased-execution-plan.md#remaining-work-within-item-20) ·
[Original cases](../../native-requests-2026-12-13/requests.json)

One separately authorized, unscored observation per selected request.
No query was rerun. The operator and adapter probes affect timings.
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

## Offline verification

From the repository root run

```sh
python3 -IB docs/benchmarks/evidence/native-request-costs-2026-12-17/verify.py
```

The verifier checks all six file hashes, request identities, comparison
triples, expected and observed answer digests, no-fallback fields, stage
counts, caller totals, category unions and disjoint elapsed combinations.
It verifies the compact observations. Independent reconstruction of the
raw intervals and revalidation of answer contents require the retained
local packets. No scored benchmark result depends on this packet.
