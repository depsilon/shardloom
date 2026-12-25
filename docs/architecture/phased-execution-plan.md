# ShardLoom Phased Execution Plan

## How To Maintain This File

- Keep actionable working items in `## Planned`.
- Keep detailed completed session blocks in
  `docs/architecture/phased-execution-completed-ledger.md`; do not place completed narrative here.
- Keep Planned ordered by current dependency and user value, not numeric CG order.
- Do not keep a separate Active section. The next autonomous work follows the `Current autonomous
  execution order` list below. Completed implementation rows that only await post-merge ledger
  movement must not block the next implementation dependency.
- Use one top-level unchecked checkbox per active item or promoted child slice. Every top-level
  item must include an `Execution checklist:` with nested checkboxes for the concrete substeps that
  make progress visible. Keep acceptance, evidence, boundaries, and verification as plain bullets.
- Use nested checklist boxes only for verifiable work: implementation, tests, generated evidence,
  docs/site updates, CI/benchmark refreshes, and ledger movement. Do not use vague checklist rows
  such as "continue work" or "investigate more" without a named evidence output.
- Every new ShardLoom runtime, support, release, benchmark, or user-surface item must include a
  `ShardLoom technique review:` bullet. That review must explicitly consider whether PulseWeave,
  capillary work units, dynamic admission/work shaping, metadata-first execution, route timing
  surface separation, or evidence-tier controls apply. If none apply, say why. This prevents net
  new features from being designed in a generic way that later needs avoidable refactoring to use
  ShardLoom's own performance and evidence techniques.
- Prefer a small number of reusable Vortex-normalized execution families over route proliferation.
  Public method names, SQL spellings, and CLI aliases may keep distinct labels for user clarity, but
  implementation should collapse aliases into shared planner/runtime/sink contracts whenever the
  source state, operator semantics, materialization boundary, and evidence fields are the same.
  Because ShardLoom is pre-public-use, do not preserve awkward legacy route splits for compatibility
  alone; preserve only the boundaries that make correctness, diagnostics, or evidence clearer.
- Public Python, SQL, DataFrame-style, and CLI surfaces are wrappers over the same admitted runtime
  families, not separate engines. New plan items must state which shared runtime family they lower
  into, how aliases converge, and which evidence fields prove `fallback_attempted=false` and
  `external_engine_invoked=false`. Do not create parallel capability rows for each front door when a
  shared planner/operator/sink contract is the real behavior.
- Treat the user's surface choice as preference-level syntax after source admission. SQL text,
  Python lazy calls, DataFrame-style method chains, and CLI commands may have small parsing or
  ergonomics differences, but they must converge before execution on the same Vortex-normalized
  physical plan, state budget, sink, and evidence vocabulary wherever semantics match. ClickBench
  UAT optimizations are therefore only acceptable when they benefit that shared runtime path and
  are visible to the other user surfaces through the same route evidence.
- Treat input and output formats as adapter boundaries around a Vortex-normalized middle. CSV,
  JSONL/NDJSON, Parquet, Arrow IPC, Avro, ORC, Vortex, generated rows, ranges, and future sources may
  need source-specific parse/scan/write policy, but they should not receive independent user-surface
  execution stacks unless the semantics, materialization boundary, or safety evidence is genuinely
  different. Future entries must check universal ingest, SourceState/prepared-state reuse, native
  Vortex scan/provider surfaces, and declared sink contracts before adding new route names.
- Smoke-only commands, fixture caps, and test harness shortcuts are not production routes. Keep them
  only as internal/dev safeguards with explicit names and diagnostics. A future item that touches a
  public workflow must either route through the product Vortex-normalized/prepared/native path or
  implement that path; it must not raise a smoke cap, expose a smoke route as product support, or
  count smoke success as runtime readiness.
- Local transport optimizations, including the session-scoped Python worker, are transport layers
  only. They must dispatch the same command handlers, return the same typed envelopes, preserve
  route/evidence fields, and never be recorded as a separate execution provider or benchmark route.
  Plan items involving package, Python, or managed-environment performance must distinguish
  transport overhead from engine/runtime timing.
- Benchmark and UAT entries must separate official engine timing from wrapper ergonomics. ClickBench
  or other external benchmark submissions should time the ShardLoom CLI/runtime path unless a
  separate wrapper-specific entry is intentionally declared; Python UAT proves public API parity,
  no-fallback evidence, and wrapper overhead, not the primary engine ranking by default.
- Heavy local replacement-ingest UAT, full 43-query ClickBench UAT, and full workspace/release
  gates run at the end of a cohesive implementation batch, not after every intermediate
  optimization. While runtime rows are still changing, use focused unit/integration checks and
  targeted probes only when they are needed to ship/drop a specific technique.
- Performance optimization items must be decision-gated, not open-ended. Each target must record
  the current measured timing or cost signal, the dominant cost class, the shared runtime component
  to improve, the proposed fix, the retain/drop threshold, and the exact evidence that decides
  whether the technique ships, is revised, or is removed. Do not retain a slower optimization because
  it is architecturally interesting.
- Performance fixes must improve shared ShardLoom/Vortex-normalized components rather than
  one-off query routes. If a targeted ClickBench lane motivates the work, the implementation still
  belongs in reusable ingest, metadata, dictionary, encoded predicate, aggregate, top-K, writer,
  sink, or evidence components unless a documented semantic boundary proves otherwise.
- Performance fixes must prefer shared/reused components over parallel implementations. A
  source-specific adapter may tune read/decode policy, but once data reaches the Vortex-normalized
  middle it should reuse the same prepared-state, writer, segment-layout, metadata, physical-plan,
  operator, sink, and evidence helpers wherever semantics allow. Do not create CSV/Parquet/JSONL,
  SQL/Python/DataFrame, benchmark/UAT, or ClickBench-only variants for the same runtime behavior.
- The October 2 modularity clarification requires a concrete reuse map for each new shape or
  optimization lane: existing component and callers, remaining semantic gap, shared extension or
  strategy, and verification across existing and composed workloads. Sharing a crate or allocator
  alone is insufficient proof of algorithm reuse. Preserve justified semantic/physical strategies
  inside shared components and apply the measured retain/drop gate to performance changes.
- Focused validation entries must use exact test targets before broad gates. Rust unit filters must
  target the exact crate surface: `cargo test -p <crate> --bin <name> <filter>` for binary crates
  and `cargo test -p <crate> --lib <filter>` for library crates. Rust integration filters must use
  `cargo test -p <crate> --test <target> <filter>`, and Python checks should name the concrete
  unittest module/class/test. Prefer `python3 scripts/run_focused_checks.py` profiles for local
  agent work. Do not use bare package-level Cargo filters as focused proof because Cargo still
  enumerates integration test targets and creates avoidable slow-tail work.
- When a maintainer-provided list, audit, attachment, benchmark finding, or review packet proposes
  new work, review each candidate before adding it here. Classify it as already addressed,
  accepted into a new checklist, merged into an existing checklist, v1 candidate pending
  feasibility, deferred beyond the current product scope, or rejected with a reason. Do not paste
  broad lists verbatim into Planned.
- Production-shift items must state whether they are `required_for_v1`,
  `v1_candidate_pending_feasibility`, `deferred_out_of_v1`, `documentation_only`, or
  `unsupported_boundary`. The October 21 scope decision supersedes feasible-by-default v1
  inclusion: requirements come from concrete comparability with alternative compute engines on
  selected workloads, plus the correctness, resource, safety and support promises for those paths.
  Feasibility, an internal technique, or an incumbent feature list alone does not make work required.
- Bind each required addition to a named comparison task, an independently supported baseline
  equivalent, declared semantics/scale/resources and the gap that prevents useful substitution.
  Existing valid evidence can satisfy a requirement without new implementation. Keep unsupported
  behavior deterministic; do not turn optional feature coverage into mandatory implementation.
- Additional breadth is `deferred_out_of_v1`, stays at the bottom of Planned and may never be
  implemented. It is not an autonomous work queue or a release blocker. Promote a specific item
  only for an evidenced competitive gap or a new explicit maintainer choice, with its scope and
  acceptance recorded first. Preserve correctness of already supported paths when deferring work.
- Leave the top-level item unchecked until every required nested checkbox is checked, validation is
  recorded, unsupported paths remain explicit, and the completed summary has been moved to the
  completed ledger after merge or session completion.
- When a nested checkbox becomes too large for one coherent PR/session, promote it to its own
  top-level Planned item and replace the nested row with a link to that promoted item.
- Move a completed item summary to the completed ledger after merge or session completion. The
  ledger entry must name the closed checklist, evidence commands/artifacts, PR or commit, claim
  boundary, and any residual work that was promoted to a new Planned item.
- Do not duplicate "current" status in multiple places.
- Do not use stale percentage estimates.
- CG-1 through CG-23 remain competitive gates, not replacement phase IDs.
- External engines are baselines only, never fallback execution.
- For RFC-level phase mapping details, use `docs/architecture/rfc-phase-traceability.md`.

## Planned Item Detail Standard

Every unchecked Planned item must be executable by an autonomous Codex session without guessing.

Each item should name:

- Source: governing RFC, architecture doc, benchmark report, issue, PR, or review finding.
- Current state: what exists today and what is still unsupported, diagnostic-only, or report-only.
- Intake review: for externally supplied lists or audits, which candidate rows were accepted,
  merged with existing work, already addressed, or deferred, and why.
- V1 scope classification: `required_for_v1`, `v1_candidate_pending_feasibility`,
  `deferred_out_of_v1`, `documentation_only`, or `unsupported_boundary` for
  production-shift items.
- ShardLoom technique review: whether PulseWeave, capillary work units, dynamic admission/work
  shaping, metadata-first execution, timing-surface separation, or evidence-tier controls apply; if
  not applicable, the item must explain why.
- Execution checklist: nested checkbox rows for the concrete implementation, test, evidence,
  benchmark, docs/site, and ledger steps needed to close the item.
- Next outcome: the concrete result expected from the next cohesive PR/session.
- User-visible surface: CLI, Python, benchmark, docs, API, capability view, evidence artifact, or
  release gate.
- Implementation scope: files, modules, commands, and generated artifacts expected to change.
- Evidence required: correctness, benchmark, execution-certificate, Native I/O, materialization,
  decode, policy, no-fallback, release, security, or website evidence as applicable.
- Acceptance: observable conditions that make the item done.
- Verification: exact tests, validators, benchmark reruns, snapshots, or build commands expected.
- Non-goals: what must not be implemented in the slice.
- Claim boundary: what can and cannot be claimed after completion.
- Fallback boundary: expected `fallback_attempted=false` and `external_engine_invoked=false`
  behavior.
- Ledger rule: completed detail moves to
  `docs/architecture/phased-execution-completed-ledger.md`.

Do not leave planned work as a bare statement such as "`<thing>` remains incomplete." Convert broad
items into evidence-bearing implementation slices. Split a Planned item only when one coherent
reviewable PR/session would be unsafe, blocked by an external dependency, or too broad to validate.

A Planned item may be checked off only when implementation or deterministic unsupported diagnostics
exist, tests or validators exist, evidence refs are attached where claims are made, unsupported
paths remain explicit, no fallback engine was invoked, completed details are moved to the ledger,
and supporting docs are updated without becoming a second active queue.

Section-completion rule:

- Prefer one substantial PR/session that completes an entire runtime section over tiny row, format,
  or operator slivers.
- Split only for concrete safety, dependency, generated-artifact, or verification boundaries.
- For a section-completion PR, derive the full checklist from the owning item, companion runtime
  equivalent, status/capability files, route taxonomy, tests, and user-visible surfaces before
  editing.
- Avoid wording such as "promote one format/operator at a time" unless that format or operator has a
  separate dependency or deterministic blocker.

No item may create or imply a public claim unless it explicitly lists the evidence that supports the
claim. Performance, superiority, Spark-displacement, production, SQL/DataFrame, object-store,
Foundry, REST, live/hybrid, and package-release claims require workload-scoped evidence and release
gates. If evidence is missing, the item must say `claim_gate_status=not_claim_grade` or
`support_status=unsupported|blocked|report_only`.

Status reading order:

1. Planned: next work in logical implementation order.
2. Completed ledger: recently finished sessions first, then historical provenance ledgers in
   `docs/architecture/phased-execution-completed-ledger.md`.
3. Competitive Engine Gate detailed checklists: attribution detail only; promote new actionable work
   into Planned before implementation.

## Architecture Document Ownership

- This file is the mutable source of truth for planned sequence, deferred work, and CG closeout
  ordering.
- `docs/architecture/phased-execution-completed-ledger.md` is the mutable source of truth for
  detailed session history and historical phase ledgers.
- `docs/architecture/global-architecture-review.md` may carry global audit rows, but actionable
  implementation must be promoted here before execution.
- Supporting docs may contain rationale, inventories, traceability, and historical notes, but they
  must not introduce a second current queue.
- Repeated support, claim-boundary, benchmark-interpretation, and runtime-state explanations should
  be owned by one canonical doc or generated data artifact; other pages should link to or render
  that source instead of restating parallel wording.

Reference index:

- Status source: `README.md`, `docs/architecture/phased-execution-completed-ledger.md`,
  `docs/architecture/rfc-phase-traceability.md`, `docs/architecture/global-architecture-review.md`,
  `docs/architecture/compute-engine-flow-reference.md`, and
  `docs/architecture/website-current-state-public-reference.md`.
- Benchmark and route evidence:
  `docs/architecture/performance-attribution-and-execution-structure.md`,
  `docs/architecture/benchmark-suite-catalog.md`,
  `docs/architecture/benchmark-competitive-claim-evidence.md`,
  `docs/architecture/benchmark-persistent-runner-decision.md`, and `docs/benchmarks/*`.
- Runtime optimization references:
  `docs/architecture/clickbench-ingest-optimization-ledger.md`,
  `docs/architecture/runtime-evidence-level-tiering.md`,
  `docs/architecture/evidence-aware-logical-optimizer.md`,
  `docs/architecture/vortex-scan-pushdown-completion.md`,
  `docs/architecture/compressed-encoded-kernel-registry.md`,
  `docs/architecture/fused-operator-pipeline.md`,
  `docs/architecture/in-process-session-runtime.md`,
  `docs/architecture/io-reuse-and-fanout-architecture.md`,
  `docs/architecture/allocation-buffer-pool-optimization.md`,
  `docs/architecture/dynamic-work-shaping.md`,
  `docs/architecture/pulseweave-runtime-control.md`,
  `docs/architecture/cold-ingestion-preparation-research-carryforward.md`,
  `docs/architecture/universal-input-contract.md`,
  `docs/architecture/vortex-adapter-integration-plan.md`, and
  `docs/architecture/vortex-runtime-utilization-audit.md`.
- Claim, release, package, and adoption references:
  `docs/architecture/bayesian-performance-layout-advisor.md`,
  `docs/architecture/best-default-certification-gate.md`,
  `docs/architecture/operational-evidence-policy-hardening.md`,
  `docs/architecture/engine-replacement-claim-inventory.md`,
  `docs/architecture/spark-displacement-benchmark-evidence-matrix.md`,
  `docs/architecture/comparative-rerun-managed-platform-posture-gate.md`,
  `docs/architecture/substrait-report-only-contract.md`,
  `docs/release/per-claim-evidence-attachment-matrix.md`,
  `docs/release/ci-work-shaping.md`,
  `docs/release/release-architecture-tracker-gate.md`,
  `docs/release/final-release-rehearsal.md`, and `docs/release/*`.

Reference-doc rule: these files are evidence, guardrails, or inventories. They do not authorize
runtime behavior, support claims, dependency expansion, package publication, external effects, or
fallback execution unless a matching unchecked item below is completed with evidence and moved to
the ledger.

## Planned

Current autonomous execution order:

### Current execution

The December 11 [whole-engine design review](native-execution-design-review-2026-12-11.md)
defines the shared execution work inside **item 20**, under RFC 0044.
The workboard reads this checklist and the completed ledger. Items 19 and 20
and [CG-1 through CG-23](#competitive-engine-track) remain open. Shared
incorporation merged in #1699 and the bounded traversal checkpoint in #1711
keeps public depth limits unchanged. Further depth expansion retains its
Foundry dependency. Portable host and Foundry proofs proceed when their
environments are available. Other item 20 obligations remain below.

The December 13 [public request review](native-request-optimization-coverage-2026-12-12.md#observed-execution-on-december-13)
closes the local activation and cleanup checklist for item 20. It records
which source fields, matches and metadata the engine actually used. See the
[completed ledger](phased-execution-completed-ledger.md#recent-completed-session-ledger)
for scope and verification. The [frozen comparison on #1737](../benchmarks/native-requests-2026-12-13/README.md)
lowered both complete engine totals but exposed an untested prepared-file
layout. [Selected access to compressed join inputs](native-request-optimization-coverage-2026-12-12.md#prepared-files-and-direct-matches)
and [reuse of unchanged ordered rows](native-request-optimization-coverage-2026-12-12.md#retaining-the-same-ordered-rows)
have separate correctness checks. The [integrated comparison on #1745](../benchmarks/native-requests-integrated-2026-12-13/README.md)
covers both. All 13 prepared joins previously blocked by encoding aggregated
directly. The three duplicate-key controls retained ordinary join output.
Changes to writer layout feedback and adaptive scheduling retain
their [evidence requirements](native-execution-design-review-2026-12-11.md#make-resource-ownership-and-adaptation-real).

The [source-aware follow-up](source-aware-execution-review-2026-12-13.md)
traces the same item through SQL declaration, bound demand, native source
admission, worker state and result delivery. It records the controls that
force a full read and the history and test cleanup. The [December 14 comparison](../benchmarks/native-requests-source-2026-12-14/README.md)
advanced both complete references to local integration `a8aa9697b`.
Arrow IPC requested fewer bytes through more reads. Three IPC counts used
checked headers. The Parquet key and payload totals now reconcile.
These checks establish source activation at the measured tree.

The [December 15 scan comparison](../benchmarks/native-requests-scans-2026-12-15/README.md)
advanced both complete references to local integration `70e1d4f32`.
All 489 native requests passed. The distinct and window families account
for 93.39% of the same-file engine time reduction. Many individual calls
still took longer. Keep those observations in the record.

The [subsequent grouping and join comparison](../benchmarks/native-requests-grouping-2026-12-15/README.md)
split the two references. Keep `70e1d4f32` for the 318 same-file calls
(28.974586 s). Advance to `3c26f9c29` for the 159 prepared calls
(25.769997 s). Both comparisons use engine execution only. Preserve
the 12 interface controls and both original failures separately.
The [December 15 operator comparison](../benchmarks/native-requests-operators-2026-12-15/README.md)
restored the second filter on all 12 same-file star requests. Their
match count fell from 2,174,836 to 87,971. The complete same-file total
increased to 30.839060 s. Retain `70e1d4f32` for those calls. The complete
prepared total fell to 25.366097 s. Advance that reference to `6c52d0a85`.
Both runs used local integrations. Track hosted delivery separately.

The [shared execution comparison](../benchmarks/native-requests-shared-engine-2026-12-15/README.md)
advances both engine references to local integration `b11de4c1d`.
The 318 same-file requests took 24.474887 s, down from the retained
28.974586 s. The 159 prepared requests took 22.940651 s, down from
25.366097 s. All 489 requests passed, including the 12 additional
interface checks. Preserve the two earlier failures in the original run.

The [join and ordered output comparison](../benchmarks/native-requests-join-output-2026-12-15/README.md)
advances both references again to local integration `bd5131d7e`. The
318 same-file requests took 18.932412 s and the 159 prepared requests
took 16.263374 s. All 489 requests passed. The 54 newly direct joins
included six million-row LEFT joins that took longer. Of those six,
four lost an operator worker and two already ran on one. The combined
result does not establish the cause of those increases.

The [December 16 grouping and range comparison](../benchmarks/native-requests-integer-ranges-2026-12-16/README.md)
advances both engine references to local integration `b2c627670`. The
318 same-file requests took 15.443964 s and the 159 prepared requests
took 13.991249 s. All 489 passed. The six million-row LEFT joins that
had slowed down improved. Preserve the increases elsewhere.

A later [outer join check](../benchmarks/native-requests-integer-ranges-2026-12-16/README.md#added-outer-join-coverage-after-the-run)
found that a real empty string could share a group with an unmatched row.
The shared cache now checks the declared domain and separates NULL from
real zero, false and empty bytes. The frozen run predates this correction.

The [shared operator trials](../benchmarks/native-requests-operator-trials-2026-12-16/README.md)
include the outer join and compressed IPC repairs alongside 19
performance candidates. Each ran once on 489 frozen requests.
We retained 6 changes that lowered both complete engine totals
and dropped 13. The retained build at `b19a0d5f1` took
11.725196 s for the 318 same-file requests and 8.933115 s for the
159 prepared requests.
The next series starts from this measured build.

The largest observed change came from using the caller's share of
the existing grant. All 94 same-file requests with two admitted
operator lanes improved in that step. The controller still reserves
the caller for live output. Direct tests cover simultaneous work,
credit, cancellation, ordered errors and an interrupted consumer.
The reader still decodes an extra 6,354 rows across Parquet requests
521, 541, 602, 614 and 759 compared with the earlier join build.
Reduced early filtering accounts for those positions without a change
in input data bytes. Preserve those observations before changing read
policy.

The [source reuse and operator record](../benchmarks/native-requests-source-reuse-2026-12-16/README.md)
covers 73 more single passes, including the [operator experiments](operator-experiments-2026-12-17.md#results-by-proposal).
Of these, 23 lowered both complete native reference totals, two
qualified for first use and 48 were dropped. The [retained Python build](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#optional-client-and-frame-methods)
ran 318 matched requests in 7.857546 s and 159 prepared requests
in 5.627257 s of engine time. Keep the [native reference](../benchmarks/native-requests-source-reuse-2026-12-16/grouped-list-spans/observations.csv)
at 7.669422 s and 5.424282 s respectively. The remaining twelve are interface
controls. The [ledger](phased-execution-completed-ledger.md#recent-completed-session-ledger)
records completed decisions. Preserve the per-request regressions.

### Remaining work within item 20

- [ ] **Remove repeated work between declaration and consumption (item 20, RFC 0044)**
  - [x] **First use and repeated calls, December 22.** [Verified the
    declaration and Arrow changes](../benchmarks/overall-workload-2026-12-22/first-use/README.md)
    across the public entry points. The same 111 fell from 29.631835 to
    28.382157 s. The native binaries were identical. The 1.228036 s
    engine difference cannot be attributed to an engine change. Six
    setups stayed near 206 ms. First Arrow export is dominated by dependency
    imports. Keep that work visible and keep row delivery closed.
  - [x] **Second — ClickBench reuse review.** The [history and caller
    audit](clickbench-shared-execution-review-2026-12-22.md) maps the
    named cases to shared consumers and 44 passing controls. Use historical
    code as a reference. Integrate each missing mechanism as a new trial
    against the current retained build. Preserve the new work, reject
    parallel routes and never inherit an old timing verdict.
  - [x] **Third — internal engine costs.** The [15-case diagnostic](../benchmarks/overall-workload-2026-12-22/shared-execution/README.md)
    reconciles the nested and concurrent spans to each elapsed clock.
    The six largest TPC-H calls on the ordered-ranges parent and one case
    from each other family all passed. Extra timers stay out of scoring.
  - [x] **Selected decimal values.** [The shared copier and key owner](../benchmarks/overall-workload-2026-12-22/selected-decimals/README.md)
    retained the filtered Vortex positions and resident dictionary codes.
    The verified 111 fell from 28.382157 to 19.501098 s. Advance the
    parent to `0bdc7f040`. Preserve the nine slower observations.
  - [x] [Direct Vortex control](../benchmarks/overall-workload-2026-12-22/direct-vortex/README.md)
    on the retained build. Reuse the same 17 independently checked native
    files alongside Parquet. Keep the complete 111 Parquet workflow as
    the decision. The first Vortex run verified 99 answers.
  - [x] Recover the missing Vortex answers through shared ordering,
    aggregate and value handling. Preserve error order, the 256 MiB
    constraint and five-second query limit.
    The [bounded input trial](../benchmarks/overall-workload-2026-12-22/bounded-inputs/README.md)
    recovered five ordered prefixes and the memory-limited group on Vortex.
    Its Parquet 111 took 19.587965 s. The [combined build](../benchmarks/overall-workload-2026-12-22/shared-ranges/README.md)
    also recovered TPC-H 6. Keep `44939d55d` by the December 23 decision
    for coverage. The workflow rose to 19.796647 s on the 111 Parquet
    calls. Preserve its timing verdict. Direct Vortex verified 106 calls.
    [Shared join and value handling](../benchmarks/overall-workload-2026-12-22/encoded-demand/README.md)
    recovered TPC-H 1, 5, 13 and 18, reaching 110 verified Vortex
    answers. Retain `e20bb0158` as the next parent. The complete
    Parquet workflow decreased to 19.392202 s.
    [Sliced frame storage](../benchmarks/overall-workload-2026-12-22/sliced-frames/README.md)
    recovered TPC-H 21 under the same five-second limit. All 111 answers
    passed on both inputs. The Parquet workflow increased to 19.655882 s.
    Preserve the drop verdict and compare subsequent integrations to
    `e20bb0158`. [Narrower aggregate demand and held join inputs](../benchmarks/overall-workload-2026-12-22/held-owners/README.md)
    retained the complete coverage and lowered the Parquet workflow to
    18.993151 s. Use `305e42082` as the new decision reference. The paired
    engine gap fell from 24.970317 s to 9.487442 s.
  - [x] [ORC and Arrow IPC](../benchmarks/overall-workload-2026-12-22/columnar-inputs/README.md)
    passed full readback on the identical 17 sources. The retained build
    verified 111 ORC and 108 IPC answers. Keep both as coverage controls.
  - [x] [Keyed joins without row counts](../benchmarks/overall-workload-2026-12-22/connected-products/README.md)
    recovered IPC TPC-H 2, 8 and 9. All four inputs verified 111 answers.
    The Parquet workflow rose to 19.250940 s. Keep the drop verdict and
    compare the next integrated trial to `305e42082`.
  - [x] [Selected compressed text](../benchmarks/overall-workload-2026-12-22/selected-text/README.md)
    reduced the Q13 engine clock on direct Vortex but lost Q21 to the
    five-second limit. The [sparse integer trial](../benchmarks/overall-workload-2026-12-22/packed-bindings/README.md)
    passed all 444 checks with the same limit. Drop the integer cache.
    Both full Parquet workflows increased against `305e42082`.
  - [x] [Exact text filters](../benchmarks/overall-workload-2026-12-22/predicate-domains/README.md)
    can discharge a hidden check for the same column on selected rows.
    Record the Parquet loss and the interrupted IPC pass separately.
  - [x] [Bound existence joins](../benchmarks/overall-workload-2026-12-22/oriented-witnesses/README.md)
    use the smaller eligible build below order-independent counts and
    consume signed witnesses without retaining a copy. All four inputs
    verified 111 calls. Retain the combined build `6aea8a9a6` at 17.942030 s
    for Parquet SQL through Arrow. The integer cache stays out.
  - [x] The [grouped validation trial](../benchmarks/overall-workload-2026-12-22/grouped-validation/README.md)
    preserved correctness but increased the direct Vortex workflow to
    24.258269 s. Drop the change. Keep selected-field checks in place.
  - [x] [Bounded ORC integer reads](../benchmarks/overall-workload-2026-12-22/packed-orc/README.md)
    passed truncation and partial-read checks and reduced the ORC workflow
    from 24.226393 s to 21.602023 s. Retain the reader in `c9ddc8c57`.
  - [ ] Revisit the remaining join, lookup and grouping differences by input.
  - **Shared trials by potential impact, December 24.** Start with the
    largest remaining absolute gaps on the [retained build](../benchmarks/overall-workload-2026-12-22/shared-witness-index/README.md).
    The [report](../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md#prioritizing-shared-work)
    recomputes the ranking from receipts after each retained change.
    Across 109 common answers the Parquet workflow took 9.899443 s
    versus 2.293637 s for the fastest eligible rival on each request.
    The gaps below include wins. They measure whole statements and set
    investigation priority, without assigning those seconds to an operator.
    Keep the decision on the complete 111 verified Parquet workflows
    (10.555496 s here). Check direct Vortex, ORC and IPC for changes to
    shared code. Leave CSV, TSV, Avro and result delivery out of this queue.

    1. **Repeated inputs and subqueries (5, 9, 12).** Nine cases account
       for 2.271 s of the gap. Q18, Q02 and Q21 account for 1.071 s.
       Check whether Q02 still gathers decimal measures before a grouped
       minimum. For Q18 isolate work in the first scan and reduction.
       The [grouped partial trial](../benchmarks/overall-workload-2026-12-22/grouped-source-partials/README.md)
       removed a pass but missed the full workflow target. Verify
       duplicates, NULLs, one-shot inputs and hidden field errors.
    2. **Selective joins (5, 9, 11).** Eleven cases account for 2.214 s.
       Apply exact build restrictions before gathering wide payloads. Check
       rejected rows, repeated keys and the required validation order.
    3. **Direct joins, outer joins and fanout (5, 14).** Twenty-two cases
       account for 0.873 s. Carry matches and multiplicities into reductions
       without expanding payloads. Check misses and ordered float updates.
    4. **Grouping and DISTINCT (7).** Thirty common cases account for
       0.827 s. Compare local state, high-cardinality remapping and merging
       with direct ordinals. Validate domain changes and memory pressure.
    5. **Decimal and conditional reductions (7, 10).** Q06 and Q12
       account for 0.269 s. Q01 adds a separate 0.539 s difference to
       DuckDB, which moves this above wide scans. DataFusion disagreed
       on Q01, so it stays outside all four-engine totals. Look for shared
       arithmetic over selected values beyond previously dropped trials.
    6. **Wide scans (10).** Four cases account for 0.457 s. Test projected
       reductions over encoded spans before allocating row buffers.
    7. **Top-K (8).** Nine cases account for 0.311 s. Verify sparse
       winner reads across source layouts, especially ORC and direct Vortex.
    8. **Lookups and filters (11).** Nineteen cases account for 0.234 s.
       Compare segment pruning with actual rows and values touched.
    9. **Sets (12).** Two cases account for 0.111 s. Check repeated
       membership probes while preserving first occurrence and NULLs.
    10. **Windows (13).** One case accounts for 0.039 s. Verify partition
        and peer reuse on broader independent fixtures before more trials.
    11. **Shared request overhead (15).** Park the static binding trial.
        SQL declaration and all other collection work together cost
        0.122 s on 111 calls. Only a fraction belongs to binding. Check
        first use and repeated calls separately. Setup stays outside the
        decision clock.

    For each item verify source generation and FileKernel demand against
    Chrysalis coverage before skipping work. Check PulseWeave assignment
    after pruning and Capillary reservations through last use (9, 14).
    Treat these as parts of the affected operator. Reorder when the new
    evidence supports a larger opportunity. Stable checklist numbers and
    original dispositions follow.
    - [x] 1. [Binding the decimal buffer once per typed input](../benchmarks/overall-workload-2026-12-22/bound-decimals-isolated/README.md)
      passed correctness. The isolated 111 took 21.071174 s against
      19.501098 s. Drop this change and preserve both observations.
    - [x] 2. The [gatherer](../../shardloom-vortex/src/local_primitives/native_relational_gather.rs)
      reuses checked positions across compatible numeric segments.
      Decimal copies and keys now bind intersecting spans once. Keep the
      combined build for coverage. The trial did not isolate a speedup
      from either change.
    - [x] 3. The [ordered witness index](../benchmarks/overall-workload-2026-12-22/ordered-witness-index/README.md)
      uses one ordered build proof for signed keys and compact extrema.
      Key binding, late inversions, ties, outer tails, cancellation and
      constrained memory passed. All 40 public fixture executions used it.
      Retain `2a455c58e` at 15.167200 s on all 111 Parquet calls. All
      444 answers verified. Check membership detachment separately in 5.
    - [x] 4. [Signed measures on matched rows](../benchmarks/overall-workload-2026-12-22/matched-arithmetic/README.md)
      preserve duplicate fanout, nullable misses, overflow and encounter
      order. Retain `c9fe8810a` at 16.676712 s for the full Parquet workflow.
      All four inputs verified 111 answers.
    - [x] [Shared worker ranges](../benchmarks/overall-workload-2026-12-22/shared-match-ranges/README.md)
      reuse sealed build state across duplicate and chained matches. Retain
      `67e7f6445` at 16.236823 s for Parquet SQL through Arrow. All 444
      answers verified. Both star joins recovered on Parquet and direct
      Vortex. Mixed text and integer grouping and TPC-H rose on all inputs.
    - [ ] 5. Carry exact field demand through star, fanout, outer and
      subquery joins. Keep explicit selections, wildcard semantics, keys,
      hidden validation obligations and deterministic failure order.
      - [x] [Narrow inner builds](../benchmarks/overall-workload-2026-12-22/build-filters/README.md)
        use downstream key filters after validating both input boundaries.
        A three-table fixture read three of nine row groups. All 444 answers
        verified. The 111 Parquet workflows fell from 12.678326 to
        12.456216 s. Q07 and less selective joins remain open.
      - [x] [Signed membership](../benchmarks/overall-workload-2026-12-22/signed-membership/README.md)
        retains the exact shared index on eligible semi and anti joins.
        The full Parquet workflow rose from 15.167200 to 15.451636 s.
        All 444 answers verified. Q4 and Q22 improved on every input.
        Retain `0b9008510` by maintainer exception and preserve the
        scored drop. Remaining demand work covers other join shapes.
      - [x] [Ordered probe prefixes](../benchmarks/overall-workload-2026-12-22/ordered-probe-prefix/README.md)
        removed probe writes on complete mappings, with no change to
        hidden validation. All 444 answers verified. Join engine time
        fell slightly on Parquet and IPC. Drop `97599e8df` at 13.912746 s
        for the full Parquet workflow.
    - [x] 6. Check DISTINCT and mixed groups for repeated dictionary
      validation, hashing and remapping across batches and generations.
      - [x] [Reuse exact mixed group positions](../benchmarks/overall-workload-2026-12-22/mixed-group-ordinals/README.md)
        across reordered dictionaries. Verified 444 answers. The four
        mixed Parquet cases fell from 1.309464 to 0.715165 engine seconds
        and the full workflow from 15.451636 to 14.542350 s.
      - [x] [Share positions across plain views and reordered codes](../benchmarks/overall-workload-2026-12-22/shared-label-positions/README.md).
        The separate fixture used one exact lookup per distinct pair on
        each input. The four mixed groups improved by 24.5–54.7% across
        inputs. All 444 answers verified. Retain `cd94cb97f` at 14.446875 s
        on all 111 Parquet workflows. TPC-H and joins rose on every input.
      - [x] Check high-cardinality DISTINCT for repeated probes, copying,
        promotion and partial merge work.
        [Exact integer membership](../benchmarks/overall-workload-2026-12-22/integer-distinct/README.md)
        cut the four high-cardinality Parquet counts from 516.200 to
        130.969 engine ms. Direct Vortex rose 5.75% on those counts.
        All 444 answers verified. Retain `38dba2554` at 13.536111 s
        for the 111 Parquet workflows.
      - [x] Check reuse of mixed group positions during worker merges.
        Verify exact fallback-free membership as label domains change.
        [Worker merge](../benchmarks/overall-workload-2026-12-22/mixed-merge-positions/README.md)
        reuses exact label and integer pairs. The four mixed groups
        used 18–28% less engine time across inputs. All 444 answers
        verified. Retain `39f3398c7` at 13.411855 s for Parquet SQL
        through Arrow across all 111 calls.
    - [ ] 7. Compare local reduction with state growth and final merge work.
      Include high-cardinality pairs, nullable counts and overlapping keys.
      - [x] [Share exact decimal bounds](../benchmarks/overall-workload-2026-12-22/decimal-precision/README.md)
        across arithmetic, reductions, casts and output rounding. Retain
        `0292f7ead` with 444 verified answers and 13.865002 s for
        Parquet SQL through Arrow. Q01 improved across all inputs.
        Q06 and Q07 rose. Check repeated decimal totals separately.
      - [x] [Sharing exact totals](../benchmarks/overall-workload-2026-12-22/shared-decimal-totals/README.md)
        used one decimal accumulator per compatible SUM and AVG pair.
        All 444 answers verified and Q01 improved on each input. Drop
        `3041e23bf` at 13.938162 s on the full Parquet workflow.
        Check column access and repeated validation separately.
      - [x] [Checked decimal batches](../benchmarks/overall-workload-2026-12-22/decimal-operand-batches/README.md)
        improved Q01 and Q17 on every input. Q06 rose by 9.34–9.74%.
        Drop `6889cbfec` at 13.894573 s for Parquet SQL through Arrow.
        Isolate reduction from scalar key and expression access next.
      - [x] [Isolated decimal reductions](../benchmarks/overall-workload-2026-12-22/decimal-reduction-only/README.md)
        preserved scalar reads. Q17 improved but Q06 and Q07 rose
        on each input. All 444 answers verified. Drop `f440e5e91`
        at 13.970958 s for the 111 Parquet workflows.
    - [ ] 8. Delay wide Top-K payload reads behind a proven winner bound
      where legal. Test offsets, ties, late winners and malformed losers.
      - [x] [Retain keys through selected reads](../benchmarks/overall-workload-2026-12-22/ranked-values/README.md)
        and release the original groups before demanding payload. All 444
        answers verified. Retain `ed88c3a6c` at 12.678326 s across 111
        Parquet workflows. The nine Parquet Top-K cases used 49.45% less
        engine time. Check other physical readers for exact selection
        without duplicate reads or weakened validation.
      - [x] [Integer order bounds](../benchmarks/overall-workload-2026-12-22/integer-ordering/README.md)
        reuse validated batches and resolve sparse ties before copying.
        All 444 answers verified. The nine Top-K cases used less engine
        time on each input. Retain `241d35ab5` at 13.520782 s for the
        111 Parquet workflows. Physical payload reads remain open.
    - [ ] 9. Follow [FileKernel demand and Chrysalis coverage](source-aware-execution-review-2026-12-13.md#what-an-ordinary-request-can-use)
      to joins, groups, sets and windows. Verify first use, prior coverage,
      generation changes, partial coverage, eviction and last-owner release.
      - [x] [Transfer admitted batches into shared replay](../benchmarks/overall-workload-2026-12-22/resident-replay-transfer/README.md).
        Q18 and Q21 each avoided 117,145,440 bytes of replay copies on
        separate fixtures. All 444 answers verified. Retain `b38bea585`
        at 11.075259 s for the 111 Parquet workflows. Held Vortex files
        still need source evidence for repeated reads and match predicates.
      - [x] [Pass conditional matches to shared aggregates](../benchmarks/overall-workload-2026-12-22/conditional-match-positions/README.md).
        The direct Vortex Q13 fixture supplied 1,248,349 positions to the
        same aggregate as Parquet. All 444 answers verified. Retain
        `eff43014c` at 11.032639 s for the 111 Parquet workflows.
        Investigate demand for repeated native segments before worker changes.
      - [x] [Reuse native segments across overlapping demands](../benchmarks/overall-workload-2026-12-22/repeated-file-demand/README.md).
        The direct Vortex Q18 fixture reduced source reads from 4,168 to
        1,202. The frozen Q18 still used 2.183 s in the engine. Retain
        `77a2aeab3` at 11.000273 s for all 111 Parquet workflows.
        Check how replay affects worker admission and retained memory.
      - [x] [Schedule independent readers for ordered replay](../benchmarks/overall-workload-2026-12-22/ordered-replay-workers/README.md).
        Q18 and Q21 each admitted eight more reader tasks without
        changing decoded row counts. Retain `dcf3c4204` at 10.884283 s
        for all 111 Parquet workflows. All 444 answers verified. Check
        the second copy between replay and retained join builds next.
      - [x] [Borrow validated replay during join builds](../benchmarks/overall-workload-2026-12-22/resident-join-input/README.md).
        On independent Parquet fixtures Q18 copied 96 rows for joins
        instead of 4,881,156. Q02 avoided 664,005 copies. Retain
        `8bd6ccb51` at 10.880347 s for the 111 Parquet workflows, a
        3.935 ms difference. All 444 answers verified. The ORC and IPC
        totals rose. The impact ranking above moves static input binding later.
      - [x] [Preserve column demand above grouped inputs](../benchmarks/overall-workload-2026-12-22/grouped-input-demand/README.md).
        Q02 requested 19 of 28 columns on a separate Parquet fixture.
        The measured Q02 engine time fell 8.5–34.8% across all four
        inputs. Retain `858d00042` at 10.656180 s for the 111 Parquet
        workflows. All 444 answers verified. The complete ORC total rose.
        The largest remaining comparable gaps are Q21 and Q18.
      - [x] [Share ordered existence witnesses](../benchmarks/overall-workload-2026-12-22/shared-witness-index/README.md).
        The Q21 fixtures avoided 4,881,060 delivered rows on both Parquet
        and direct Vortex. Retain `1fbe4b112` at 10.555496 s for all 111
        Parquet workflows. All 444 answers verified. The complete direct
        Vortex total rose by 53.859 ms. Q18 now leads the comparable gaps.
      - [x] [Reuse grouped sums in the detail join](../benchmarks/overall-workload-2026-12-22/grouped-source-partials/README.md).
        A separate Parquet and Vortex fixture delivered 4,881,060 fewer
        rows per input. Parquet Q18 saved 154.614 engine ms. Vortex Q18
        rose by 45.832 ms. All 444 answers verified. Drop `df8800072` at
        10.945786 s on all 111 Parquet workflows.
      - [x] [Reduce decimal values at join positions](../benchmarks/overall-workload-2026-12-22/selected-decimal-reductions/README.md).
        Exclude the timings for `5251eed7f` from decisions due to
        possible concurrent work. All 444 answers verified. A separate
        Parquet fixture indexed 6,681 additional keys. Check build
        restrictions before admitting more direct join chains.
    - [ ] 10. Carry masks, runs and validity into broad, nullable and wide
      scan reductions. Count decoded, validated and consumed rows separately.
      - [x] [Compare exact decimal bounds in packed predicates](../benchmarks/overall-workload-2026-12-22/decimal-predicates/README.md).
        All 444 answers verified. The 111 Parquet workflows fell from
        12.456216 to 12.109383 s. Q06 used 64–72% less engine time on
        every input. Retain `61587423d`. Keep independent evaluation for
        inexact scaling and competing error sources.
      - [x] [Combine adjacent signed join witnesses](../benchmarks/overall-workload-2026-12-22/signed-witness-runs/README.md).
        Q04 and Q21 improved on all inputs. The 111 Parquet workflows
        rose from 12.109383 to 12.121214 s. Drop the change and preserve
        the previous membership semantics. Check repeated source reads
        before another change to the witness index.
      - [x] [Share an ordered witness build scan](../benchmarks/overall-workload-2026-12-22/shared-witness-build/README.md).
        The independent fixture avoided 4,881,060 row deliveries and
        Q21 improved on all inputs. The two indexes still held the same
        number of entries. Drop the trial at 12.155151 s against
        12.109383 s for all 111 Parquet workflows.
      - [x] [Reuse sparse build filters across joins](../benchmarks/overall-workload-2026-12-22/sparse-join-filters/README.md).
        The shared filter removed 1,122,528 detached build rows on
        an independent Q07 fixture. Retain at 11.695604 s against
        12.109383 s for the 111 Parquet workflows. All 444 answers
        verified. Direct Vortex still needs its own validation proof.
      - [x] [Validate the held build before restricting keys](../benchmarks/overall-workload-2026-12-22/validated-build-domains/README.md).
        Direct Vortex Q07 used 91.4% fewer indexed keys on a separate
        fixture and saved 188.496 engine ms in the full run. Drop
        at 11.855792 s on all 111 Parquet workflows. All 444 answers
        verified. Check held scan work before repeating this approach.
      - [x] [Share grouped membership with the earlier build](../benchmarks/overall-workload-2026-12-22/grouped-join-filters/README.md).
        The independent Parquet fixture still replayed 4,881,060 rows.
        Q18 regressed on all four inputs. Drop at 11.713278 s for all
        111 Parquet workflows. All 444 answers verified.
      - [x] [Group from repeated outer join positions](../benchmarks/overall-workload-2026-12-22/outer-match-positions/README.md).
        All 444 answers verified. Retain `8692b4379` at 11.548547 s
        for all 111 Parquet workflows. The held Vortex fixture still
        required a match-time predicate. Check the source evidence next.
    - [ ] 11. Check lookup, range, membership and text predicates against
      clustered and scattered selections. Distinguish reads from probes.
      - [x] [Shared join filters](../benchmarks/overall-workload-2026-12-22/join-domains/README.md)
        keep the correlated predicate and exclude only impossible members.
        All four inputs verified 111 answers. Retain `a1e2bb030` at
        13.171430 s for Parquet SQL through Arrow. Q07 engine time fell
        21.3% on Parquet and 20.9% on IPC. Direct Vortex stayed close
        to its parent. Check held text obligations separately.
    - [ ] 12. Establish whether set operations or subqueries still repeat
      work on the same source. Preserve first occurrence, NULLs, later
      errors, one-shot sources and every occurrence owed by UNION ALL.
    - [ ] 13. Reuse partition and peer order across compatible windows.
      Check growing and skewed partitions, shifts, ties, spill and rewind.
    - [ ] 14. Separate key locality from scheduling with a fixed grant.
      Trace Capillary credit through the final consumer. Change PulseWeave
      only for measured post-pruning imbalance and an applied assignment.
    - [ ] 15. Check remaining import, context, binder and CLI variation
      against the [first-use evidence](../benchmarks/overall-workload-2026-12-22/first-use/README.md).
      Separate source, installed and repeated calls. Keep row delivery closed.
      - [x] [Share declaration owners](../benchmarks/overall-workload-2026-12-22/declaration-owners/README.md)
        for untransformed SQL and DataFrame sources. Both binders now
        release only their own registrations. Retain `e1b4c9624` with 444
        verified answers and 14.125529 s for Parquet SQL through Arrow.
        SQL declaration fell by 0.576 ms and setup rose by 3.494 ms.
        The native binaries were unchanged. Keep context imports and
        native session admission separate from this result.
      - [x] [Deferring Python expression and schema imports](../benchmarks/overall-workload-2026-12-22/lazy-expression-owners/README.md)
        cut setup by 18–21 ms per input across six contexts. Drop
        `c2b4bbcd2` at 13.999291 s for Parquet SQL through Arrow.
        All 444 answers verified. Keep the byte-identical native control.
        Check session initialization separately from Python module loading.
  - **Conditions for every trial.** Start from the last retained build.
    Validate ordinary and renamed cases, adverse inputs, five equivalent
    public surfaces, memory pressure, cancellation and error order. Show
    work removed at the shared Rust owner. Run the same 111 Parquet cases
    once for a validated change. Keep a lower SQL-through-Arrow total with
    all answers verified. Give correctness fixes their own disposition.
    The [earlier operator record](operator-experiments-2026-12-17.md#results-by-proposal)
    covers 30 measured changes and four inspection decisions. Preserve
    seven retained changes and 23 drops. A different mechanism or new
    physical evidence is required before reconsidering a drop.
  - **Outside this run.** The [scale controls](../benchmarks/parquet-arrow-2026-12-21/scale-review/README.md#execution-queue-and-acceptance-tests)
    and [two Vortex layouts](../benchmarks/parquet-arrow-2026-12-21/scale-review/vortex-demand.md)
    supply correctness cases and historical evidence. Resume format timing
    only when requested, starting with prepared and direct Vortex demand,
    winner payloads and sparse ranges. Check Scout and writer advice only
    on repeated misses with separate ingest and independent real-payload
    readback. IPC and ORC follow. CSV, TSV and Avro stay last and paused.
    Keep speculative preparation, duplicate scheduling and Resonance retired.
  - **Broader acceptance.** [Analytical completion](#everyday-analytical-completion)
    separately covers statistical, as-of, daylight-saving, parameterized
    CTE, batch-transform and safe-refresh workflows. Prove existing support
    before extending it. Preserve the [resource, recovery, publication and
    platform requirements](#required-contracts-and-scheduled-investigation-owners).
    The older four-query reference and the external Full43, allocator and
    post-unification PGO screens have separate evidence requirements. Do
    not reopen the dropped finite PGO test. Portable host and Foundry
    enrollment, deeper traversal after Foundry, optional AI handoffs and
    [CG-1 through CG-23](#competitive-engine-track) retain their own gates.
    Neither a placeholder output nor a local readback establishes hosted
    acceptance. [Optional breadth](#optional-breadth-backlog) stays separate.
  - Source and current state: the [request traces and research decisions](request-costs-2026-12-17.md)
    identify the owners. Every traced action ran a single plan.
    Keep the observed delivery clock and full result checks. The maintainer
    removed delivery from the optimization queue on December 21.
    The numbered observations below refer to the earlier intake.
  - Intake and scope: extend the existing join, reader, ordered output
    and public request work. Correctness and ownership are
    `required_for_v1`. Speed changes are `v1_candidate_pending_feasibility`.
    Preserve CG-5, CG-6, CG-19, CG-20 and CG-21 requirements.
  - ShardLoom technique review: use source demand, selected coordinates
    and Vortex encodings before conversion. Keep Capillary credit until
    consumption. PulseWeave advice needs an applied grant and evidence of
    imbalance. Preserve separate diagnostic, engine and public clocks.
  - The [overall Parquet workload](../benchmarks/overall-workload-2026-12-22/README.md)
    now sets the performance decision for this work. Use one call per case
    and reuse the saved local competitors. Keep other formats on hold.
    - [x] Freeze all 111 cases, verify the 17 file hashes and independent
      answers, and separate registration, SQL, collection and Arrow export.
    - [x] Resolve the TPC-H errors through shared type binding, decimal
      arithmetic, date functions, derived aliases and encoded intake.
    - [x] Bring the six local deadline failures and Q21 memory failure
      within the existing limits. Preserve exact SQL, multiplicity, nulls
      and error behavior. Include join ordering and early reduction.
    - [x] Validate both cast semantics at half boundaries. Preserve the
      user-visible contract and exclude non-equivalent results from ratios.
    - [x] Retain the [ordered join and decimal changes](../benchmarks/overall-workload-2026-12-22/ordered-ranges/README.md)
      by the December 22 maintainer decision. Compare all 111 verified
      ShardLoom calls from SQL declaration through Arrow return. Preserve
      the 89 and 110 as diagnostics and the 109 as the four-engine comparison.
    - [ ] Reduce common work in fanout and star joins, grouped keys and
      wide Top-K. Explain movement in the original 89 and score all 111.
  - The [same-file Parquet comparison](../benchmarks/parquet-arrow-2026-12-21/README.md)
    adds a registered SQL-to-Arrow clock and two larger populations.
    Keep this evidence separate from first-use and public collection.
    Keep CSV, TSV and Avro testing paused by maintainer request.
    - [x] **Ordered groups.** [Bound exact integer state by the complete key](../benchmarks/parquet-arrow-2026-12-21/bounded-key-sums/README.md).
      The 26-query engine sum fell from 1,214.600 to 626.703 ms.
      Keep the preceding 489 workflow reference. Setup increased
      0.349480 s despite lower engine time on both main cohorts.
    - [x] **First use and worker measurements.** The [unscored diagnostic](../benchmarks/parquet-arrow-2026-12-21/shared-costs/README.md)
      verified 60 public actions and 16 range traces. Source compilation
      accounted for 71% of fresh DataFrame setup. Declaring another frame
      on the same client averaged about 0.1 ms. No phase waited for a
      worker limit or memory grant. Keep PulseWeave defaults. Investigate
      ordered consumption for Top 100 and input readiness for joins.
    - [x] **Covered dictionary domains, dropped.** The [Parquet trial](../benchmarks/parquet-arrow-2026-12-21/covered-domains/README.md)
      reused 2.75M field rows on the 5M two-key query. Both complete
      engine totals rose. Keep the ordered grouping build. Require a
      different mechanism before revisiting coverage.
    - **December 21 maintainer order.** Finish the following two shared
      items before resuming the individual operator trials. Numbers in
      parentheses refer to the maintainer's six-item queue.
    - [x] **Shared contracts (6).** The [scalar declaration trial](../benchmarks/parquet-arrow-2026-12-21/deferred-scalars/README.md)
      reduced setup but lost the complete workflow on identical binaries.
      Keep the current declarations. The [range ownership fix](../benchmarks/parquet-arrow-2026-12-21/range-ownership/README.md)
      keeps task credit through ordered consumption. Preserve the separate
      payload owners. All 400 public controls passed and both retained
      writer probes passed persisted byte and readback checks. Keep the
      earlier scale reference alongside this corrected build.
    - [ ] **Source-aware execution (5), second.** Trace selected positions,
      generation, dictionary identity and live ownership through FileKernel,
      Chrysalis and Vortex into joins, set operations, groups and windows.
      Verify nulls, duplicate counts, stable ordering, eviction and errors
      at the shared consumer before changing how much data it reads.
      - [x] [Dictionary validation](../benchmarks/parquet-arrow-2026-12-21/complete-domain-validation/README.md)
        covers complete and sliced join ranges. Reject live invalid codes
        before provider access. Retain the correction and the separate
        scale losses.
      - [x] [Shared set inputs](../benchmarks/parquet-arrow-2026-12-21/indexed-set-input/README.md)
        use the same IPC directory for binding and ordered reading. The
        [first trial](../benchmarks/parquet-arrow-2026-12-21/held-set-consumption/README.md)
        stays excluded. Retain the complete change after checking all 833
        answers. All 36 set requests with fewer delivered rows improved.
      - [x] [Rank completed counts](../benchmarks/parquet-arrow-2026-12-21/ranked-key-sweep/README.md)
        with the exact integer keys already held by the final two scan
        owners. Retain the change. All five 5M counts improved and a
        losing group still reports overflow.
      - [x] [Window partition histograms](../benchmarks/parquet-arrow-2026-12-21/window-partition-histogram/README.md)
        lowered engine time and missed the original workflow decision.
        Leave this version out.
    - [x] [Scale and source reuse](../benchmarks/parquet-arrow-2026-12-21/scale-review/README.md).
      Separate added time and relative gap growth. All 96 answers
      matched at fixed sizes, group widths and primer identities.
      Preserve the original scored observations and the unchanged controls.
    - [x] [Borrowed text and literal ranges](../benchmarks/parquet-arrow-2026-12-21/borrowed-text-predicate/README.md)
      reduced the 5M prefix engine time from 95.389 to 18.225 ms.
      Drop the combined change. The 489 workflows regressed.
    - [x] [Exact intervals](../benchmarks/parquet-arrow-2026-12-21/exact-source-intervals/README.md)
      tested literal prefixes and dense integer membership together.
      The 26 scale probes improved. The 489 workflows regressed.
      The maintainer retained `e0eab4b06` by explicit exception. Keep this
      observation separate from the later combined test below.
    - [ ] [Shared execution priorities](../benchmarks/parquet-arrow-2026-12-21/scale-review/exposure.md).
      Use the [acceptance checks](../benchmarks/parquet-arrow-2026-12-21/scale-review/README.md#execution-queue-and-acceptance-tests)
      in order. Check both first use and prior coverage above the resident cap.
      - [x] **String DISTINCT.** The [dictionary handoff trial](../benchmarks/parquet-arrow-2026-12-21/dictionary-consumption/README.md)
        restored codes on first use. Retain it by maintainer decision.
        The 489 workflow rose. Both 1M and 5M improved.
      - [x] **Prefix filtering and Top-K.** The [combined trial](../benchmarks/parquet-arrow-2026-12-21/scale-intervals-and-ordering/README.md)
        included dense integer membership. Retain it on top of the
        dictionary build. All [three workloads](../benchmarks/parquet-arrow-2026-12-21/workloads.md)
        improved. The 5M filter and Top 100 used 83.73% and 33.51%
        less engine time respectively. Both still owe key inspection.
      - [x] **Join input reuse.** Keep [held probe batches](../benchmarks/parquet-arrow-2026-12-21/held-probe-pages/README.md).
        Each Vortex input used 1,707 batches instead of 6,770 across 25
        requests. Preserve ordered match frames, memory grants and all
        [selected fields](../benchmarks/parquet-arrow-2026-12-21/scale-review/join-fields.md).
        Fewer batches did not guarantee fewer reads. Field omission
        still requires an exact proof for that source and logical type.
      - [x] **Mixed grouping.** Retain [the mixed dictionary intake](../benchmarks/parquet-arrow-2026-12-21/mixed-group-intake/README.md)
        by exception. All eight target requests improved. The original
        workflow score rose 0.40% across the three workloads. The two
        large SQL profiles have no mixed-key case.
      - [x] **Ordered text payload.** Drop [the trial](../benchmarks/parquet-arrow-2026-12-21/ordered-dictionary-payload/README.md).
        Top 100 improved at both sizes. The combined workflow score
        rose 1.09%. Keep the mixed grouping parent.
      - [ ] **Shared field demand.** Continue through the shared engine.
        When format timing resumes, use [the same twelve
        requests and two file layouts](../benchmarks/parquet-arrow-2026-12-21/scale-review/vortex-demand.md)
        to separate field demand, physical access and operator costs.
        1. Follow join and subquery demand through the shared binder.
           The December 22 maintainer decision permits omitting unused
           raw fields from a lazy DataFrame join. Preserve explicit
           selections, SQL wildcards, typed outputs, predicates, keys,
           calculations, masks, matched error order and late failures.
           Keep existing validation for every remaining obligation.
        2. Carry the stable Top-K winner bound into Vortex payload demand.
           Read only eligible winner values. Check losing rows wherever
           a payload error can still change the result.
        3. Submit nearby sparse ranges together under one source owner.
           Test useful bytes, completed reads, worker submissions and
           live backing independently. Preserve broad reads, cancellation,
           generation checks and admission. A smaller gap alone already
           [lost](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#local-read-gaps).
      - [ ] **Grouping.** Compare partial reduction with the state
        bytes and final merge it creates for each worker. Include
        nullable counts and high-cardinality integer pairs.
      - [ ] **Scans and filters.** Carry clustered or fragmented selections
        and validity into reductions without assembling unnecessary payload.
      - [ ] **Locality and workers.** Vary key layout and work assignment
        independently. Confirm the executing owner applies each change.
      - [ ] **Windows.** Test growing partitions and reuse compatible
        partition and peer order across frames.
    - Reuse saved comparisons. Preserve every failed observation and
      report both sizes and the original decision cohorts separately.
  - Supporting evidence by area, in the order of the original intake.
    - **Source-aware execution.** Follow a selection through FileKernel,
       the Vortex provider and the consuming join, group or window.
       The [selected-code change](../benchmarks/native-requests-formats-2026-12-19/first-use/selected-codes/README.md)
       removed 8,037 gathered codes per selection in the match fixture.
       Its prepared join time fell while direct join time rose. The
       [layout check](source-aware-execution-review-2026-12-13.md#outer-joins-with-missing-build-positions)
       found the same label payload encodings and different zone metadata.
       Nullable build selections now use that field's prior proof for
       present coordinates. The sealed index now supplies unique build
       positions without constructing duplicate iterators. The
       [shorter key sample](../benchmarks/native-requests-formats-2026-12-19/first-use/key-admission/README.md)
       reduced repeated probes but missed the 489 workflow decision.
       Keep the original cache admission rule. The
       [larger dictionary trial](../benchmarks/native-requests-formats-2026-12-19/first-use/label-domains/README.md)
       avoided gathering labels in the join fixture but increased the
       489 workflows by 0.084979 s. Retain the existing label proof.
       [Visiting integer keys once per batch](../benchmarks/native-requests-formats-2026-12-19/first-use/integer-batches/README.md)
       improved nine of twelve high-cardinality counts in the engine.
       Keep the existing group update. All 489 workflows together rose
       by 0.155337 s. Require a different mechanism before revisiting it.
       [Direct key comparison and hashing](../benchmarks/native-requests-formats-2026-12-19/first-use/relational-key-values/README.md)
       saved 0.184596 s across the 489 workflows. Preserve that earlier
       observation. The December 21 order above tracks subsequent parents.
       For shared sets, preserve first occurrence, NULLs, validation and
       every occurrence owed by `UNION ALL`.
    - **Shared request setup.** Follow the
       [first-use breakdown](../benchmarks/native-requests-formats-2026-12-19/first-use/setup-profile/README.md).
       The [shared declaration change](../benchmarks/native-requests-formats-2026-12-19/first-use/thin-declarations/README.md)
       reduced first use. The [typed window and binding change](../benchmarks/native-requests-formats-2026-12-19/first-use/window-declarations/README.md)
       cut work inside first collection. [Deferred operations](../benchmarks/native-requests-formats-2026-12-19/first-use/lazy-operations/README.md)
       then reduced setup across all seven inputs. Keep the first CLI
       observation in the total and show it separately. Its variation
       remains unexplained even on a byte-identical executable.
       Check source and installed imports, class construction and the
       distinction between new and cached bindings.
    - **Typed declarations.** Reuse known expression identities with the
       existing Rust binder where a new frame repeats SQL fragment work.
       Factory window keys, bounds and aliases now reach Rust. The
       [named join trial](../benchmarks/native-requests-formats-2026-12-19/first-use/join-declarations/README.md)
       saved 13 SQL calls per format but lost 0.235171 s on the full 489.
       Keep the original join binder. Revisit joins only with a different
       way to avoid work before binding. The
       [shared fragment trial](../benchmarks/native-requests-formats-2026-12-19/first-use/fragment-facts/README.md)
       tested that approach. Fewer lexical passes did not improve setup.
       The [shared member declarations](../benchmarks/native-requests-formats-2026-12-19/first-use/shared-members/README.md)
       reduced first-use source by 20,051 bytes and improved 453 of
       459 DataFrame setups. Keep the same deferred implementations.
       Moving [report and command dependencies](../benchmarks/native-requests-formats-2026-12-19/first-use/report-owners/README.md)
       behind their first use removed one module and 10,044 source bytes
       from the scan and join declaration. Setup improved on 458 of 459
       DataFrame requests. Preserve the native reference and the
       distinction between plain reads and explicitly requested reports.
       [Deferred frame actions](../benchmarks/native-requests-formats-2026-12-19/first-use/frame-actions/README.md)
       improved 456 of 459 DataFrame setups. Keep the current owners.
       The full 489 rose with a slower first CLI launch. Preserve all
       controls and investigate first-use work before splitting more methods.
       Keep raw SQL on its admitted binder and preserve name resolution,
       error order, source identity, grants and cancellation. Check the
       same physical work across SQL, CLI, typed and DataFrame requests.
    - **Scheduling, memory and writers.** The [shared ORC range reader](../benchmarks/native-requests-formats-2026-12-19/orc-stripes/README.md)
       improved all 53 requests with a second reader and reduced engine
       time by 2.310114 s over 159. Preserve the 106 unchanged worker
       counts and their slower total as controls. The
       [shared worker change](../benchmarks/native-requests-formats-2026-12-19/first-use/worker-grants/README.md)
       enforces a narrower operation grant inside the existing pool.
       Opt-in counters separate empty sleeps, full queues and queued
       work blocked by grants. The 489 workflows fell 0.115396 s.
       The four supplementary inputs rose a combined 0.304919 s.
       [Test-only observations](request-costs-2026-12-17.md#ordered-worker-results)
       split each successful join at job return and track the reserved
       bytes until receipt release. Measure after pruning before changing
       PulseWeave placement or Capillary grants. The
       [writer controls](../benchmarks/evidence/native-request-costs-2026-12-17/README.md#separate-writer-observations)
       cover complete ingest and independent readback of all 20 real
       Vortex payloads per revision. Keep both probes.
    - **CSV and TSV, paused.** The [calendar checks](request-costs-2026-12-17.md#checking-calendar-fields-during-discovery)
       saved 12.576715 seconds across 159 CSV workflows. Discovery bytes,
       data reads and batch counts stayed fixed. Preserve the small-input
       regression and measure remaining parsing work separately from I/O.
    - **Avro, paused.** [Short omitted lengths](request-costs-2026-12-17.md#checking-omitted-avro-byte-lengths)
       improved engine time on 155 of 159 requests with unchanged reader
       counters. Preserve branch checks, original cursor errors and block
       credits for any further work on omitted fields or decompression.
  - Execution checklist:
    - [x] **Attribute the hidden conversions.** The [separate field trace](request-costs-2026-12-17.md#which-values-converted)
      reconciles all 6,898 calls in join 791. One build label accounts
      for 2,015 of them and 911.473 ms of active conversion. Limit reuse
      to that immutable column and the positions actually proved.
    - [x] **Validate selected hidden values in place.** A proof [per take](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#selected-onpair-text)
      lost. The [directory of token runs](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#hidden-vortex-token-runs)
      shares physical evidence across frames of one immutable build
      column. Request 791 fell from 1.310147 s to 0.622285 s. Retain
      checks for unproved values, changed owners, unmatched rows,
      cancellation, memory refusal, UTF-8 seams and first errors.
    - [x] **Collapse redundant join declarations.** [Batching adjacent calls](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#adjacent-dataframe-declarations)
      lost. The [shared stage builder](request-costs-2026-12-17.md#binding-named-join-outputs)
      keeps the join scope and names its outputs in the same statement.
      The three typed stages remain and SQL calls fall from three
      to two. Check all three interface triples, one action, fields, rows,
      parameters, alias errors, resource overrides and one-shot ownership.
      The first-use comparison below includes this change.
    - [x] **Separate validation from retained output.** The [14 top-k traces](request-costs-2026-12-17.md#what-the-top-k-copies-did)
      reconcile every copier call. In 792, checking rich records took
      430.665 ms and gathering the changed prefix took 147.885 ms.
    - [x] **Check rich records before reading keys.** The
      [complete decimal and list proofs](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#resident-decimal-and-list-validation)
      preserve validation before prefix comparison. All four prepared
      top-k requests improved. Reusing validated integer keys in the
      ordering binder [lost on both totals](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#validated-ordering-keys).
    - [x] **Defer optional client and frame work.** [Workflow declarations](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#shared-frame-declarations)
      and [optional methods](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#optional-client-and-frame-methods)
      now load at the operation that needs them. Both changes reduced
      setup for all 459 fresh DataFrame requests. The native executable
      and extension stayed byte-identical across these comparisons.
    - [x] **Defer optional expression and context work.** [Typed set declarations](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#typed-set-declarations-and-optional-reports)
      now bind without starting a native session. All 47 controls produced
      the same normalized operations. The full workflow improved for 466 of
      489 requests, with identical native binaries.
    - [x] **Check additional native inputs.** The [four-format record](../benchmarks/native-requests-formats-2026-12-19/README.md)
      covers 636 requests. Keep the direct Vortex window failure and its
      separate post-fix check. The original 489 observations still stand.
    - [x] **Choose missing local resources at execution.** Keep construction
      lazy. [One Rust resolver](required-execution-resources-2026-10-10.md#december-19-decision-for-local-execution)
      sizes omitted fields for local SQL, DataFrames, CLI and embedded calls.
      The public input tests cover CSV, Avro, ORC and both forms of Vortex,
      including recovery after a rejected override. Managed allocations,
      explicit environment loading and benchmark settings remain strict.
    - [x] **Reduce repeated reader work.** Reuse CSV field bindings, Avro
      headers and the ORC reader across selected stripes. The
      [reader checks](request-costs-2026-12-17.md#reader-work-at-the-format-boundary)
      cover hidden fields, nullability, serving limits and source order.
      Built-in text adapters bind to the inventory's held descriptor for
      query and preparation. Optional content digests reuse discovery bytes.
      Binary fingerprints reuse a bounded buffer. The same read limits cover
      streaming adapters and complete ranges. Selected and skipped Avro
      integers share width checks. The Deflate reader accepts the three-byte
      suffix produced by fastavro 1.13.1 only when every byte matches the
      decoded block's checksum. Deflate and Snappy share validation across
      callers. Projected files and manifest buffers retain their original
      cursor and parsed Avro header.
    - [x] **Check direct Vortex projection ownership.** Local imports and
      column projections use the bounded native table writer when eligible.
      The [direct Vortex checks](request-costs-2026-12-17.md#direct-vortex-imports)
      verify narrower reads after reopening files from five public surfaces.
    - [x] **Fix direct Vortex top-K and reduce repeated input work.** The
      [complete comparison](../benchmarks/native-requests-formats-2026-12-19/shared-inputs/README.md)
      checks all 1,125 answers on each build. Shared ordering validates in
      page order and compacts once per admitted scan batch. Contiguous
      decimal validation remains selection-aware. The reader owns delimited
      boundaries, checked discovery pages and Avro block framing. Both
      record formats use the existing ordered workers. The
      [contract and checks](request-costs-2026-12-17.md#checking-work-at-input-boundaries)
      cover generation, first errors, bounded retention and cancellation.
    - [x] **Preserve dictionary reuse across short direct imports.** The
      [direct Vortex comparison](../benchmarks/native-requests-formats-2026-12-19/direct-dictionary/README.md)
      checks all 159 direct slots after changing only the writer. The
      scale join has 62 independently addressed value segments on both
      Vortex inputs. Preserve the bounded fragment controls and the
      existing refusal for unproved dictionaries.
    - [x] **Bound the handoff of declared CSV and TSV columns.** The
      [reader checks](request-costs-2026-12-17.md#reusing-declared-csv-and-tsv-columns)
      cover demand under grouping, ordered limits and windows, exact
      values, partial page refusal, repeated execution and one or two
      workers. The [CSV comparison](../benchmarks/native-requests-formats-2026-12-19/csv-handoff/README.md)
      checks 159 answers and both sets of reader counters. Keep the
      bounded pages.
    - [x] **Share validation across declared delimited pages.** Use
      [one framing cursor](request-costs-2026-12-17.md#checking-declared-records-on-the-admitted-workers)
      and the session's existing workers. Check error order, credit,
      observed nulls, prefix replay and public entry points. The
      [CSV comparison](../benchmarks/native-requests-formats-2026-12-19/declared-pages/README.md)
      reduced engine time across all 159 calls in aggregate. Each public
      collection improved. Retain the change and record the 23 engine increases.
    - [x] **Share checked columns across declared inputs.** Bound joins,
      repeated leaves, row identity and nullable list children under one
      session allowance. The [CSV branch check](../benchmarks/native-requests-formats-2026-12-19/declared-pages/branches/README.md)
      matched all answers, projections and discovery bytes. Retain the
      reduction on 60 reads. Track the increase in work outside the
      engine separately.
    - [x] **Check declared cells before constructing values.** Keep the
      [CSV change](../benchmarks/native-requests-formats-2026-12-19/declared-pages/cells/README.md)
      after 159 matched answers and identical reader counters. Every
      public collection improved. Preserve the remaining 56.138 seconds
      outside engine execution as a separate investigation.
    - [x] **Validate hidden calendar cells without constructing values.** The
      [CSV pass](../benchmarks/native-requests-formats-2026-12-19/reader-validation/calendar/README.md)
      matched all 159 answers and reader traces. Retain the workflow gain
      and the higher engine observation. TSV shares correctness coverage.
    - [x] **Size Avro batches from admitted blocks.** Preserve the shared
      [decoder limits](request-costs-2026-12-17.md#sizing-avro-batches),
      ordered errors and incremental growth under pressure. The
      [Avro comparison](../benchmarks/native-requests-formats-2026-12-19/avro-blocks/README.md)
      verifies 159 answers on identical files and fewer handoffs on 156.
    - [x] **Separate the remaining input costs.** The [offline check](../benchmarks/native-requests-formats-2026-12-19/input-work/README.md)
      reconciles Avro blocks, decoded sizes and projected fields with 159
      requests. It separates physical offsets from completed Vortex reads
      on four pairs of files. These are work counts only.
    - [x] **Check Avro projection against the integrated reader.** The
      [integer and list trial](../benchmarks/native-requests-formats-2026-12-19/avro-buffer/README.md#projected-integer-and-list-validation)
      increased total engine time by 1.018364 s on the same 159 requests.
      Keep the scalar cursor tests and borrowed blocks. Drop the trial.
    - [x] **Bound omitted Avro strings and byte arrays.** The
      [byte length comparison](../benchmarks/native-requests-formats-2026-12-19/reader-validation/avro-bytes/README.md)
      saved 1.224212 seconds on the full 159 workflows. Keep the small
      profile increase and preserve the earlier integer trial separately.
    - [x] **Check nested coordinate widths and record validation.** The
      [shared Vortex writer](request-costs-2026-12-17.md#narrowing-nested-vortex-offsets)
      keeps masks and owners through serialization. Both
      [regenerated inputs](../benchmarks/native-requests-formats-2026-12-19/offset-width/README.md)
      returned all 159 typed answers. Retain the combined reduction and
      record the prepared regression separately. The
      [record tests](../../shardloom-vortex/src/local_primitives/native_payload_validation_tests.rs)
      check missing parents, masks and released credit independently.
    - [x] **Check declaration inputs and resource inheritance.** The
      [first-use check](../benchmarks/native-requests-formats-2026-12-19/first-use/README.md)
      compares 343 declarations. A filter chain now checks the effective
      ceiling of its prefix once per append. Keep sources in SQL order
      through window edits, including source-free grants. Check public
      exports, typed plans, errors and clean wheel installation.
    - [x] **Measure first use on the integrated reader build.** The
      [paired comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/README.md#decision-on-the-integrated-reader-build)
      retains the Python changes under the [workflow rule](../skills/benchmarking.md#python-setup-on-the-frozen-request-series).
      The 489 paired workflows saved 0.532421 s on identical native
      binaries. Keep both engine increases, the earlier native references
      and the 636 additional candidate observations separate.
    - [x] **Check imports through explicit row delivery.** The
      [two comparisons](../benchmarks/native-requests-formats-2026-12-19/first-use/row-delivery.md)
      drop the version that moved UUID setup to export. Keep the
      combined constructor, column name and report changes. The original
      489 workflows improved with and without the interface controls.
      Preserve the two native references.
    - [x] **Separate first use from binding.** The [request binding trial](../benchmarks/native-requests-formats-2026-12-19/first-use/request-binding/README.md)
      reduced setup but lost on all 489 workflows together. Keep the
      earlier build. The [focused controls](../benchmarks/native-requests-formats-2026-12-19/first-use/setup-profile/README.md)
      verified 132 complete answers and six declaration-only cases.
      They identify different costs for source compilation, installed
      class creation and repeated SQL work. They carry no score.
    - [x] **Share scoped readers and SQL declarations.** The
      [retained comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/thin-declarations/README.md)
      preserved all 343 declaration controls and 1,125 complete answers.
      Setup fell 1.607980 s and workflow fell 0.768946 s on the 489.
      Keep the higher engine totals, first CLI launch and the additional
      cost inside DataFrame collection visible. Retain the separate
      native references under CG-5, CG-6 and CG-21.
    - [x] **Keep unrelated operations out of common calls.** The
      [shared Python change](../benchmarks/native-requests-formats-2026-12-19/first-use/lazy-operations/README.md)
      kept the worker build's native binaries and all 343 declarations.
      Setup fell on 485 of 489 requests and the complete sum fell
      0.424078 s. Across 1,125, setup fell 2.155878 s while public
      collection rose 0.055466 s. Keep the native reference.
    - [x] **Keep hidden field evidence across missing build matches.** The
      [outer join comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/nullable-matches/README.md)
      cut left-join gathers from 8,192 to 2,048 on the repeated fixture.
      Both the matched 318 and prepared 159 improved in execution.
      Across 489 requests engine time fell from 12.909533 to 12.688864 s
      and workflow from 25.644295 to 24.810008 s. Keep the separate
      CLI launch control and slower CSV and Avro workflows in the record.
    - [x] **Check shared declaration validation.** The
      [fragment trial](../benchmarks/native-requests-formats-2026-12-19/first-use/fragment-facts/README.md)
      kept both binaries fixed. The same 343 declarations reached
      binding. The smaller tokenizer count did not carry into setup,
      which rose 0.014126 s on the original 489. Workflow rose
      0.076248 s there and fell 0.260078 s across 1,125. Drop the change
      and retain the outer join build.
    - [x] **Measure the final integer count merge.** The
      [aligned count trial](../benchmarks/native-requests-formats-2026-12-19/first-use/aligned-counts/README.md)
      visited the overlapping slots once. All three large counts
      improved and the twelve count queries saved 0.064774 s in
      execution. Other workflows added 0.107705 s. Keep the existing
      merge and the outer join baseline. A new count design should
      also avoid scanning empty slots.
    - [x] **Group the Python adapter declarations by owner.** The
      [retained comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/shared-members/README.md)
      kept both binaries and all 343 declarations. Across the 489,
      setup fell 0.418167 s and workflow fell 0.328398 s. Engine time
      rose 0.073774 s. Preserve the native references, the CSV increase
      and both dropped trials against the same retained parent.
    - [x] **Use the stored first row of a unique build key.** The
      [paired join comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/unique-positions/README.md)
      saved 0.070856 s across 489 workflows and 0.000652 s in their
      engine total. Keep the exact unique position lookup and the
      skipped hot-group inspection. The 102 original joins added
      0.039289 s of engine time despite 81 faster requests. Preserve
      both Vortex regressions and the differing read counts.
    - [x] **Check plain reads through the reporting boundary.** The
      [dependency comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/report-owners/README.md)
      improved setup on 458 of 459 DataFrame calls and saved 0.327803 s
      across the 489 workflows. Keep the native reference and the two
      higher engine observations on byte-identical native binaries.
    - [x] **Check conclusive group key samples.** The
      [admission trial](../benchmarks/native-requests-formats-2026-12-19/first-use/key-admission/README.md)
      preserved the last direct-key error and checked all 1,125 answers.
      The 102 original joins saved 0.058617 s in the engine. The 489
      workflows added 0.026581 s. Drop the candidate and retain the
      report dependency control for the next test.
    - [x] **Check resident dictionary size and selection density.** The
      [larger label proof](../benchmarks/native-requests-formats-2026-12-19/first-use/label-domains/README.md)
      kept first errors and avoided opening cold values. Both versions
      of join 791 improved. All 1,125 answers matched. The complete
      original cohort missed the workflow rule, so drop this change.
    - [x] **Borrow validated keys.** The [joint comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/relational-key-values/README.md)
      checked all 1,125 results. Joins, groups and sets saved 0.291239 s
      in the engine on the original inputs. All 1,125 workflows together
      rose 0.315075 s. Preserve the CSV regression and both reader controls.
    - [x] **Test shared operator work.** The [results](operator-experiments-2026-12-17.md#results-on-the-retained-build)
      map all thirty proposals to their trials or inspection evidence.
      Stable integer placement avoided comparisons across shuffled
      windows. The [match-position experiment](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#borrowed-match-positions)
      did not justify retaining a second position cache.
    - [x] **Check the remaining shared costs.** The [caller checks](request-costs-2026-12-17.md#checks-at-the-shared-callers)
      distinguish group remaps from intern calls, complete frame blocks
      from partial reuse, and held results from worker waits. Keep file
      generation checks and the single footer per open. Test report
      ownership and writer decisions against explicit exports and real
      file readback. No timing decision follows from these controls.
    - [x] **Record all thirty operator decisions.** The
      [offline verifier](../benchmarks/native-requests-source-reuse-2026-12-16/verify.py) reconciles
      each change with its retained parent, the two cohort totals,
      work counters, six public families and individual regressions.
  - Next outcome and verification: count work at its owner and compare
    ordinary DataFrame, Python SQL and typed calls. Run the [focused checks](request-costs-2026-12-17.md#verification)
    and workspace gates. For the frozen 489, compare complete workflow
    totals with the retained parent after correctness and resource checks.
    Preserve both engine cohorts and keep ingest separate. Trace durations
    cannot establish a gain.
  - Boundaries: all surfaces use the same admitted plan, Vortex-native
    operators and sink. Require `fallback_attempted=false` and
    `external_engine_invoked=false`. Do not change benchmark declarations,
    trust a type as a validity proof or suppress errors on discarded rows.

At intake, windows, joins and grouped aggregates accounted for 66.06% of the
[same-file public collection gap](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#public-collection)
on `4cfb042b7`. Sum the differences between the public calls for
those three families and divide by the total difference for all 318
requests. The [retained comparison](operator-experiments-2026-12-17.md#results-on-the-retained-build) puts the same three at 59.65%.
Those operator trials used the two complete engine cohorts. Item 20
uses the complete workflow on the affected requests, preserving all
engine observations. The [trial record](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#what-the-trials-tested)
lists the measured preconditions and negative controls. Keep discarded
mechanisms retired unless an input or ownership condition changes.

1. **Exact joins.** Prepared request 791 took 1.300 s of the
   6.863 s prepared total. Its 4,901,137 matches in
   2,442 batches required 63,714,781 logical validations.
   Use the debug counters for UTF-8 checks, gathered rows and proved
   rows after binding each key view.
   Across [25 joins with equal match counts](../benchmarks/native-requests-operator-trials-2026-12-16/README.md#what-the-join-checks-count),
   prepared Vortex recorded 129,782,786 additional logical checks
   compared with either file format in the earlier record. The
   [field trace](request-costs-2026-12-17.md#which-values-converted) resolved
   those ten hidden fields. Prove validity on the owning input before
   reuse. Do not scan unselected rows for proof or change when
   an error becomes visible. Check both input orders, unmatched rows,
   residuals and duplicates. A changed generation invalidates proof.
2. **Window partitions.** The two five-million-row rolling sums took
   0.696 s together on the matched files and the corresponding
   prepared window took 0.325 s. Each returned 31 rows.
   [Whole-partition workers](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#whole-window-partitions)
   passed both totals after preserving a short sequential tail.
   [Borrowing frame observations](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#borrowed-frame-observations)
   lost on the prepared total. Check skew before changing assignment.
   Count partition assignment, movement of retained input, arithmetic
   and comparison work separately. Preserve the first error even on a
   losing row, peer ties, NULL order, signed zero and retreating bounds.
   Single-word updates passed the exact arithmetic controls but lost
   both complete totals. Require a count of wide and narrow operations
   on the actual request before changing the coefficient storage.
3. **Grouping, sets and rank selection.** Request 742 emitted
   3,934,515 partial groups and finished with 3,161,324
   groups for a 31-row result in the earlier trace. It now takes
   0.255 s. The [first count batch](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#first-count-batch)
   and [bound keys](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#bound-integer-group-keys)
   are retained. Trace remapping and ranking through partial merge.
   Across the matched files, 12 intersections and differences took
   0.435 s and the six median reductions took 0.220 s.
   Keep the batch-local membership proof and count the remaining misses.
   Require exact interpolation, deletion and order after a sparse outlier.
   The prepared NULL-aware anti join in request 729 took 0.295 s.
   A separate range check improved all nine negated cases but missed
   both engine totals. In the million-row case 22,405 of 139,241 keys
   inside the endpoints missed the set. Before reconsidering the index,
   identify how many full probes the shared operator actually performs.
   Preserve three-valued logic and holes in a bounded domain.
4. **Source-aware reads.** Requests 521, 541, 602, 614 and 759 took
   0.603 s on the retained revision. Check the cost of ending
   a weak filter early against the extra rows sent to the operator.
   Follow one field request from the logical plan to the file reader,
   through the owned selection and into the final consumer.
   The [observed layouts](../benchmarks/evidence/native-request-costs-2026-12-17/hidden-layouts.csv)
   distinguish direct probe fields from a repeated build owner.
   Preserve that distinction and separate dictionary values from zone
   metadata. The declined FSST change requires new evidence.
   The [physical inventory](../benchmarks/native-requests-operator-trials-2026-12-16/README.md#selected-fsst-validation) records presence only.
   A narrow projection must still account for compressed lengths,
   validity and the decoder workspace of every selected field.
5. **Acceptance.** Keep both complete engine cohorts, original failures,
   individual regressions and explicit correctness repairs. Check the
   same request on the public interfaces and verify retained native
   Vortex values after the input closes. Preserve refusals, cancellation
   and reuse under the original grant. No delegated execution is allowed.
   CG-5 and CG-6 remain prerequisites for a competitive claim.

#### Repeated input to set operations

Each of the 36 frozen set requests uses a whole input on the left
and a filtered projection of the same input on the right. On
`1fb9cf5e0`, the 24 matched requests took 1.108757 s. Their local
[replay counters](../../shardloom-cli/src/public_resident_relational.rs)
reported 8,832,800 rows and 256,737,816 bytes copied into the first
compact buffers. This excludes downstream allocations and spill.
The 12 prepared requests took 0.392525 s. Each reported two scans
of a single source. In request 718, those scans delivered 348,776
and 1,000,000 rows. The certificates do not show that repeating the
work accounts for either entire subtotal.

First identify the shared generation, predicate, projection, ordering
and lifetime in the [bound set operator](../../shardloom-vortex/src/local_primitive_prepared_relational.rs).
For a deterministic, reusable source, count how much key and selection
state could replace the [recorded payload](../../shardloom-vortex/src/local_primitive_relational_batch_replay.rs).
For `INTERSECT`, test marking the right ordinal when it first appears
on the left. For `EXCEPT`, test admitting a first left miss into the
existing index. Require exact equality, the left representative,
left order, duplicate and NULL semantics, validation of later losers
and unchanged memory refusal. A filtered subset can contain a later
copy of a key whose first occurrence determines its order. Preserve the
existing replay and effect limits on one-shot inputs.
`UNION ALL` still owes every occurrence.

The [December 21 set trial](../benchmarks/parquet-arrow-2026-12-21/held-set-consumption/README.md)
proved the whole and subset counts on four input forms. All six IPC
union requests retained replay. The [retained change](../benchmarks/parquet-arrow-2026-12-21/indexed-set-input/README.md)
uses the exact extent of a held IPC file. It covers source replacement,
unindexed streams, memory pressure, nullable counts and parallel admission.

#### When a text filter can consume a dictionary directly

A filter illustrates the difference between kernel work and result
ownership. On `1fb9cf5e0`, prepared request 785 evaluated the length
of a text column against an integer cutoff. Its local certificate
reported 14,652 dictionary kernel calls for 5,000,000 rows and
5,000,000 copied codes. The Parquet and IPC requests (755 and 758)
each evaluated 5,000,000 rows and copied no dictionary codes. See the
[archived requests and packet hashes](../benchmarks/native-requests-operator-trials-2026-12-16/masked-build-text/observations.csv).
The dictionary counters come from the original packets and count work
per batch. They do not measure distinct values across a whole file.

The [dictionary implementation](native-dictionary-domain-2026-11-14.md)
deliberately gives a derived column its own codes. Preserve that
ownership when a column can escape. If a Boolean result is consumed
immediately by the [existing filter](../../shardloom-vortex/src/local_primitives/native_relational_expression_selection.rs),
test whether its dictionary decisions can feed the same Vortex mask
while the input is still held. Retain complete validation, original
error order, NULL codes and values, capacity refusal, cancellation and
the late error in an existence query. Verify code copies and selection
bytes separately. Limit the experiment to this boundary unless the
same ownership pattern appears in larger contributors.

#### The cost of a public request

For current first-use priorities use the
[retained Python comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/lazy-operations/README.md)
and the [earlier setup measurements](../benchmarks/native-requests-formats-2026-12-19/first-use/setup-profile/README.md).
A first declaration on a checkout, a first call in an installed
application and a second declaration in that client have different
costs. The earlier counts below describe their own revisions.

Use the [two clocks for the retained build](../benchmarks/native-requests-operator-trials-2026-12-16/README.md#time-inside-the-public-call)
to separate work inside the engine from the rest of a public call.
On the caller participation build, 94 of 98 small matched calls spent
more time outside execution than inside it. A direct Python SQL request
constructs its plan before collection and reads its report afterward.
The [DataFrame declaration](../../python/src/shardloom/_connected.py)
joins typed stages on the live graph and still renders some stages as
SQL. It finishes binding and
[builds the report](../../python/src/shardloom/_native_backend.py)
inside the call. Compare like requests before assigning a cost to
either step. Never shift work across a clock boundary to claim a gain.

A separate untimed control on `680768354` used a fresh native client
with two lanes and 256 MiB. An IPC input with columns
`a = [3, 1, 2, 1]`, `b = [7, 8, 3, 9]` went through
`filter(a > 1)`, projection of both columns, ascending sort by
`a` and limit one. Both collections returned `(2, 3)`.
Counting Python call and native method events inside `collect`
showed one source binding, four typed stages and two calls to
`Session.plan` on first use. The second collection reused the graph
and skipped all three kinds of work. Both actions still called
`resolve_resources` three times, `Plan.check_action` and `Plan.collect`
once apiece and `_field_value_to_str` 293 times. The interpreter also
compiled `_connected.py` on first use in this source checkout.
Installed packages and reused processes can behave differently.
These counts do not assign a duration to any step.

1. The client check identified above was consolidated in `5ba6a4372`.
   The [terminal action](../../python/src/shardloom/query.py) still combines
   frame resources with overrides. The [client](../../python/src/shardloom/client.py)
   resolves the allocation against its current deployment ceiling once
   for both collection and batches. It passes the grant to the selected
   backend. A caller bringing an outside grant to `_native_backend_for`
   still needs [independent validation](../../python/src/shardloom/execution_resources.py).
   Preserve [fresh checks](../../python/tests/test_workflow_resource_composition.py)
   for stricter limits, conflicting overrides, replacements and aliases.
2. When a sequence still crosses the Python boundary for every
   operation, give the existing Rust binder a typed batch of the
   same declarations. Keep SQL and typed operations under one
   capability check. Retain graph identity, captured parameters,
   input lifetimes, error order and cancellation. A second executor
   or a second optimizer policy would invalidate the change.
3. When a result report is rebuilt, retain a single set of native
   values through the Python envelope. Verify the same fields,
   diagnostic order, certificate, resource evidence, ownership and
   explicit export. Include delivery in the review so deferred
   conversions remain visible. Do not omit fields or move required
   validation to an accessor.

#### Applying the existing components

Follow the
[component review](source-aware-execution-review-2026-12-13.md) and the
[resource and adaptation decisions](native-execution-design-review-2026-12-11.md#make-resource-ownership-and-adaptation-real).
Use the same plan for SQL, DataFrame and CLI requests.

| Evidence to collect | Change to test | Stop condition |
| --- | --- | --- |
| Candidate visits, equality comparisons and payload checks | Use the Rust join index's proven positions to identify still-repeated reads on the same physical owner. Keep dictionary identity, outer NULLs and validity attached. | A gap, changed mask or changed order ends reuse. Reject changes to duplicate chains, outer tails or first error. |
| Rows retained per partition, frame updates and bytes copied | Use order evidence from the source to measure whether an entire permutation or retained payload can be avoided. | A bound on the final result cannot skip a late winner or an invalid loser. Check rewind, spill, exclusions and nonfinite policies. |
| Group ordinals inserted, reused and moved between partials | Separate reindexing of a growing integer domain from collision checks and final ranking. Share storage only after proving the exact physical coordinates. | Preserve a separate NULL position, signed extrema, sparse outliers and first-seen order. Keep both generations charged during replacement. |
| Read, decoded, excluded and forwarded rows alongside bytes per range | Trace FileKernel demand through Parquet key selection and IPC ranges into the same partial aggregate. Reuse Chrysalis coverage only for the exact generation, fields and covered rows. | A sparse selection cannot certify its full column. Reject more I/O, uncharged materialization or skipped errors. |
| Admitted and busy workers, blocked handoffs and retained bytes during skew | Test Order 7 only if imbalance persists. Keep Capillary credit until consumption. Apply PulseWeave limits through the existing pool and work sizer. | Never widen the grant. Require ordered merges, cancellation and credit return with a slow consumer. |
| Repeated selective misses on one source generation | Reopen Order 6 only with that evidence. Keep Scout and Vortex layout advice at explicit ingestion or preparation. Measure the write, first use and reuse separately. | Keep the original layout if full scans or the complete lifecycle lose. Keep speculative preparation and declined Resonance work retired until their preconditions change. |

For each material candidate, record the revision, parent, admission and
affected work before comparing the two complete cohorts. Preserve
every failure and slower result. Retain required correctness repairs
independently of any speed claim. Advance the performance reference
only when both totals fall. Report public collection separately.

- [x] **Shared execution from source to result (item 20)**
  - Source and scope: the December 11 design direction and the
    [analytical program](#everyday-analytical-completion). First close differences
    in supported operations, then advance capabilities through the same owners.
    Keep source-specific read strategies behind the native relational binder.
  - Current state and intake review: the local changes below address observed
    differences under the maintainer's one-path rule. Only surface
    syntax, transport and I/O adapters vary at the edges. Existing parallel
    workers stay inside one physical execution. Preserve prior experiment
    decisions and separate hosted integration requirements.
  - V1 scope classification: `required_for_v1` covers correctness and ownership
    of supported requests. New optimization mechanisms are
    `v1_candidate_pending_feasibility`. Published package scope is unchanged.
  - ShardLoom technique review: propagate sink demand to metadata and encoded
    providers. Trace Capillary work units and dynamic admission to actual work.
    Keep PulseWeave proposals separate from applied scheduling, use existing
    certificate tiers and keep engine measurements on matching clocks.
  - Execution checklist:
    - [x] Correct integer windows, eliminate duplicate Python action serialization
      and relation preparation, inspect bound inputs and narrow eligible mixed
      joins. Verify values, hidden-field validation and readback locally
      (PERF-04, PERF-10, CG-5, CG-19, CG-20).
    - [x] Use one bound action for native Python inspection and execution.
      Cover a registered relation joined to a file, one-shot producers,
      pending metadata and resource checks, and refused policies and targets.
    - [x] Carry published aggregate names through composition, HAVING and
      ordering. Remove text-based alias reconstruction and the eight-operation
      Python cutoff. Keep computed fields in their own scope.
    - [x] Register portable memory inputs and lower declared operations through
      shared CLI and embedded workflow preparation. Verify repeated use of a
      range and keep explicit primitive payloads distinct from advisory SQL.
    - [x] Exercise a mixed daily report through all five interfaces. Check
      actual column demand, NULLs, tie order, held batches, failed publication,
      one execution with two outputs, independent reopen and a second query.
    - [x] Respect the active compute pool grant during morsel assignment and
      preserve overlapping restrictions on release. Verify assignment and
      peak active workers. Preserve the prior advisory ingest decision.
    - [x] Correct constant-only projection cardinality in the benchmark-only
      Polars adapter. Keep the original observation and failed rows intact.
    - [x] Use one syntax decision for source discovery and declaration. Track
      lexical dependencies, captured parameters, transitive replay and schema
      admission. Compare first diagnostics across the five public interfaces
      (PERF-02, PERF-10, CG-11, CG-12, CG-21).
    - [x] Compare the mixed report's bound tree, grant and actual operators
      on all five interfaces. Eliminate extra naming projections, preserve
      masked validation and test both physical widths, changed generations,
      shifted keys and restored demand (CG-1, CG-2, CG-7, CG-13, CG-15).
    - [x] Trace [both dimension orders](native-execution-design-review-2026-12-11.md#when-a-later-join-may-filter-an-earlier-one).
      Reuse the held Vortex file's exact finite-domain proof to admit safe
      later probes. Preserve duplicate multiplicity and earlier errors under
      missing facts, generation changes and nonfinite values.
    - [x] Trace sparse count state, bounded ordering, join and window pressure,
      explicit preparation, reuse invalidation, cancellation between commits
      and real Vortex payload readback in a fresh process. See the
      [owner checks](native-execution-design-review-2026-12-11.md#december-12-shared-execution-checks)
      (CG-3, CG-4, CG-8, CG-14, CG-16, CG-17, CG-19).
    - [x] Record the [Order 6 and 7 decisions](native-execution-design-review-2026-12-11.md#make-resource-ownership-and-adaptation-real).
      Retain the grant correction. Defer layout and scheduling changes until
      attributable repeated reads or worker constraints justify them.
    - [x] Remove separate writer validation for explicit primitive options.
      Reject incomplete payloads alongside SQL before inference. Verify that
      advisory text cannot change selection, bound a collect or drop the
      replay grant for a three-output write (CG-11, CG-12, CG-21).
    - [x] Verify installed interfaces and held-out complete workflows, including
      unsupported inputs and release after failure. The [installed wheel checks](native-execution-design-review-2026-12-11.md#reproducing-the-local-checks)
      passed all 521 cases on macOS with Python 3.13.
    - [x] Check structured SQL sort and aggregate payloads against the typed
      declaration. Preserve the authorized spill policy and SQL limit. Deny
      conflicting order, offset, limit, measure or alias before input.
    - [x] Compose typed selection, filtering, ordering and range stages on
      their bound parent. Keep SQL syntax where name resolution requires
      the grammar. Compare complete schemas, first errors, physical plans
      and hidden-field demand on the [same actions](native-execution-design-review-2026-12-11.md#how-typed-stages-and-results-share-ownership).
      Resolve joined fields before pruning. Preserve unique suffixes,
      ambiguous-key errors and renamed fields across branches and pivots.
    - [x] Use one prepared result for primitive collection, export and replay.
      Check metadata counts, filters, projections, tie order, state pressure,
      delivery failure and real Vortex readback.
    - [x] Treat [each collection as one input](native-execution-design-review-2026-12-11.md#one-collection-one-prepared-action).
      Bind the member order once per action, reject lossy names, validate
      before narrowing and release the listing and file handles. Check footer
      sums against native scans and deny value access when only cardinality
      is available.
      Require both finite bounds for a strict floating extremum and retain
      validation of hidden fields during set alignment. For
      [constant table projections](native-execution-design-review-2026-12-11.md#when-a-table-needs-no-physical-field),
      preserve positions, physical overrides and hidden delete keys without
      reading an unrelated column (CG-1, CG-8).
    - [x] Preserve both failed observations. Leave new comparisons paused.
      Keep engine time and the public `collect()` call separate for a future
      evaluation. No missing engine clock may be inferred (PERF-12, CG-5, CG-6).
  - Scope after this batch: the [ownership review](native-execution-design-review-2026-12-11.md#where-to-remove-parallel-decisions)
    records the retired routes. Keep delivery, transport and file rules at
    the edges. Any further capability should use the same binder, operator
    compiler, admission and result delivery, including previous validation
    and multiplicity controls.
  - The [December 12 ledger](phased-execution-completed-ledger.md#recent-completed-session-ledger)
    records the 19 engineering checks merged in
    [PR #1733](https://github.com/depsilon/shardloom/pull/1733) at `c4a3ad108`.
    [Seven follow-up changes](native-execution-structural-research-2026-12-12.md#decisions-in-order-of-value)
    apply the same contract inside those owners.
  - Operator follow-up checklist:
    - [x] Carry full, empty and [single-run selections](native-execution-design-review-2026-12-11.md#selections-from-ranking-and-filtering)
      through filters and ranked payloads without per-row indices.
      Keep original positions across Parquet pruning. Avoid the identity
      index when set alignment still needs a validated copy (CG-2, CG-7).
    - [x] Share completed, whole session segments with the scan under both
      memory limits. Keep the charge through the last slice and check
      failed publication, eviction and replacement. Count each pending
      schema once in the [shared output buffer](native-execution-design-review-2026-12-11.md#batching-completed-records-under-a-shared-grant)
      and reserve the full cost of gathering while inputs stay live. Keep
      resident, spill and retry controls at their original grants (CG-4, CG-14).
    - [x] Probe the existing unique integer directory without build ordinals
      when no build field is needed. Forward only complete, correctly ordered
      and independently credited integer buffers. Resolve [declared join outputs](native-execution-design-review-2026-12-11.md#mixed-join-validation-contract)
      before narrowing either ordinary or as-of joins. Test hidden invalid
      fields, duplicate aliases and the 24-level boundary (CG-2, CG-5, CG-13).
    - [x] Reduce lossless widening comparisons to direct column predicates
      at binding. Retain mixed-sign, narrowing, NULL and first-error controls.
    - [x] Limit sparse text dictionary remapping to selected positions while
      preserving code width, first-use order and selected-value validation.
    - [x] Skip the body of an Iceberg manifest only with explicit zero counts
      and proven field identities. Carry [table visibility](native-execution-design-review-2026-12-11.md#table-visibility-and-predicate-evidence)
      by Vortex mask. Prune on resolved constants only when every consumer
      agrees. Keep snapshot, alias, required-field and delete checks.
    - [x] Combine adjacent resolved counts while preserving overflow state,
      source positions and repeated groups. Share ordered numeric updates
      across direct and joined inputs. Keep group retirement behind the
      existing global order proof.
    - [x] Check [window order and partition membership](source-aware-execution-review-2026-12-13.md#reusing-exact-partition-membership)
      on the original rows. Keep stable ties, restore source order and
      charge the retained positions through the last consumer.
    - [x] Carry [verified integer order through stable partitioning](source-aware-execution-review-2026-12-13.md#carrying-order-through-stable-partitioning).
      Size membership and gather positions from the source extent.
      Preserve ties, descending order, late inversions, missing values,
      grant refusal and global ordinals (CG-1, CG-5, CG-20, CG-21).
    - [x] Share [bounded publication with completed windows](source-aware-execution-review-2026-12-13.md#sharing-bounded-output-with-completed-windows).
      Visit every frame and preserve finalizer diagnostics. Compare
      against full stable output for multiple functions and both null
      placements (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Carry [bounded order into completed groups](source-aware-execution-review-2026-12-13.md#carrying-a-bounded-order-into-completed-groups)
      after the final merge. Require safe count outputs and integer keys.
      Preserve stable ties, offsets, null placement and full publication
      under optional memory pressure (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Apply [bounded ordering](source-aware-execution-review-2026-12-13.md#applying-a-limit-after-evaluating-a-projection)
      only after checking the requested expressions. Carry selected
      positions into [typed output](source-aware-execution-review-2026-12-13.md#copying-selected-values-into-owned-records)
      with validity, precision, cancellation and memory limits intact.
    - [x] Keep [semi and anti membership as probe positions](source-aware-execution-review-2026-12-13.md#keeping-membership-as-probe-positions)
      through grouped consumption. Check duplicate witnesses, null keys,
      mixed chains, hidden errors, pressure and the five public interfaces
      (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Share [earlier join validation](source-aware-execution-review-2026-12-13.md#checking-fields-before-moving-a-later-join-filter)
      across ordinary output and grouped positions. Test hidden probe
      keys, both payloads, residual errors and retained finite-file
      pruning (CG-1, CG-2, CG-5, CG-20).
    - [x] Keep [terminal outer joins](source-aware-execution-review-2026-12-13.md#completing-grouped-outer-joins)
      in the same grouped consumer. Verify preserved probes, explicit
      nulls, unmatched build tails, duplicate multiplicity, hidden
      errors and earlier joins (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Preserve [exact match positions](source-aware-execution-review-2026-12-13.md#keeping-exact-matches-through-grouping)
      through joined grouping. Reuse only verified coverage and exact
      groups. Exercise unmatched and repeated keys and hidden fields.
    - [x] Use the [same duplicate selector](source-aware-execution-review-2026-12-13.md#reusing-exact-keys-during-duplicate-selection)
      for admitted prepared scans and composed input. Cover hidden keys
      and weights, last and unique winners across batches, invalid late
      values, and exact equality through the public interfaces.
      These controls verify behavior and work counts. The December 14
      comparison measures the earlier source tree.
    - [x] Carry the [bound projection](source-aware-execution-review-2026-12-13.md#from-a-bound-scan-to-a-prepared-projection)
      into the held reader and verify the returned type before execution.
      Check aliases, reordered fields, changed predicates, nullable
      parents and unchanged Vortex selection views. Separate
      [executed work](source-aware-execution-review-2026-12-13.md#what-an-ordinary-request-can-use)
      from recommendations and conditional admission (CG-1, CG-2, CG-5, CG-20).
    - [x] Share [consecutive build keys](source-aware-execution-review-2026-12-13.md#sharing-consecutive-build-keys-with-the-scan)
      with the scan and the exact join. Check first occurrences in both
      directions, duplicate lists, signed limits, NULLs, gaps, order
      changes, aliases, memory pressure and unmatched rows (CG-2, CG-5).
    - [x] Reuse [bounded integer pairs](source-aware-execution-review-2026-12-13.md#using-bounded-integer-pairs)
      across grouping and window consumers. Charge each batch, isolate
      dictionary identities and check NULLs, late outliers and denied
      reservations against exact results (CG-2, CG-5).
    - [x] Bind [aggregate file inputs](source-aware-execution-review-2026-12-13.md#one-file-binding-through-aggregate-execution)
      once for the declared schema. Carry the same demand
      through worker admission, retry, typed delivery and explicit spill.
      Check repeated partitions, projection order, changed schemas,
      excluded inputs, generation aliases and cancellation after
      finalization (CG-1, CG-2, CG-5, CG-20).
    - [x] Carry [ordered Vortex positions](source-aware-execution-review-2026-12-13.md#reading-ordered-vortex-rows-through-one-provider)
      through the same scan, segment owner and typed result gather.
      Check filtered and mixed inputs, hidden keys, interleaved files,
      same-call ownership, changed generations, cancelled work and
      independent Vortex readback (CG-1, CG-2, CG-3, CG-5, CG-20).
    - [x] Use [borrowed ordering keys](source-aware-execution-review-2026-12-13.md#selecting-positions-before-copying-sort-candidates)
      to select local candidates before copying and trim each merged prefix.
      Check cancellation, hidden row ids, stable ties, input domains,
      text ownership and exact widths (CG-1, CG-2, CG-5, CG-20).
    - [x] Keep [prepared partition ownership](source-aware-execution-review-2026-12-13.md#keeping-the-admitted-files-through-the-last-consumer)
      through the shared count, aggregate, bounded order and delivery.
      Check repeated inputs, independent handles, logical ties, field
      alignment, credit, final generation validation and native readback
      (CG-1, CG-2, CG-3 payload checks, CG-5, CG-20, CG-21).
    - [x] Bound [duplicate selection and scan ownership](source-aware-execution-review-2026-12-13.md#keeping-only-the-state-the-duplicate-policy-needs)
      by the policy and consumer. Check ordered late winners, exact masks,
      counts, charged state, cancellation and metadata-only file operations
      (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Keep a [bounded ordering prefix after file projections](source-aware-execution-review-2026-12-13.md#keeping-a-bounded-prefix-after-computing-file-values)
      with the existing expression order. Verify late failures, hidden keys,
      reusable position storage, exact offsets and cancellation across the
      native operator and public consumers (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Carry [bound file expressions](source-aware-execution-review-2026-12-13.md#keeping-the-physical-scan-expressions-with-their-owner)
      across session reads, providers, range workers, spill passes and
      evidence. Check new runtime predicates, exact exclusions, changed
      generations, no-statistics controls and final reader release
      (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Check [each Vortex footer](source-aware-execution-review-2026-12-13.md#checking-each-footer-with-the-bound-scan-predicate)
      with the bound predicate. Preserve pre-rewrite statistics proofs,
      caller memory ownership, missing-statistics behavior and provider
      provenance (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Use [one scan loop](source-aware-execution-review-2026-12-13.md#reading-one-file-and-ordered-partitions-in-the-same-loop)
      for immediate reads, prepared files and partition sequences.
      Check repeated inputs, cross-file prefixes, physical schema changes,
      generation replacement, ranking and cancellation under the caller's
      grant (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Give [query and preparation one file inventory](source-aware-execution-review-2026-12-13.md#binding-local-files-once-for-query-and-preparation)
      and one Parquet row-group decoder. Check framing, metadata byte counts,
      physical and mapped fields, layout ownership, selected rows, empty
      inputs and release of table controls under the same memory grant
      (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] [Check bound keys before ordered operations](source-aware-execution-review-2026-12-13.md#checking-bound-keys-before-ordered-operations)
      in one batch owner. Separate valid values from non-null positions,
      preserve row and group failure order, and keep selected payload
      obligations intact (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Keep [temporal ordering after a projection](source-aware-execution-review-2026-12-13.md#bounded-ordering-with-temporal-keys)
      bounded across admitted domains. Check stored dictionary output,
      hidden keys, offsets, ties, nulls, mixed domains, late value errors
      and constrained memory (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Carry the [checked source positions](source-aware-execution-review-2026-12-13.md#keeping-selected-coordinates-through-the-output-copy)
      through payload validation and copying. Reuse the original bounds
      and identity check across join matches, expressions, window gathers
      and selected Parquet keys. Cover raw positions, validity, late errors,
      changed lengths and independent output ownership (CG-1, CG-2, CG-5,
      CG-20, CG-21).
    - [x] Keep [typed groups and dictionary pairs](source-aware-execution-review-2026-12-13.md#grouping-on-plain-fields-and-dictionary-pairs)
      in the shared aggregate, set and window operators. Exercise exact
      group membership across independent codebooks, typed reductions
      and filters, ordinary stored inputs and all five public interfaces
      (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] [Bind text names once for discovery and replay](source-aware-execution-review-2026-12-13.md#binding-text-names-once-for-discovery-and-replay)
      and apply declared JSON conversions only to resolved fields.
      Keep syntax checks, schema error order, partial declarations
      and independent reader grants (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] [Reuse wide Parquet projections within the session grant](source-aware-execution-review-2026-12-13.md#reusing-wide-parquet-projections-within-the-session-grant)
      while keeping generation checks, byte and fragment limits,
      mandatory delivery and cleanup under pressure
      (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Share the [unary binding for wide file and relation inputs](source-aware-execution-review-2026-12-13.md#sharing-one-binding-for-wide-unary-operations)
      under the schema grant. Preserve visible names, hidden keys,
      typed admission, cancellation and refusal before allocation
      (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Preserve [separate dictionaries in one scan batch](source-aware-execution-review-2026-12-13.md#keeping-separate-dictionaries-inside-one-scan-batch)
      through native key preparation. Validate each codebook before
      combining views, then verify grouping, expression work and bounded
      order across physical chunk sizes (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Carry [dense group intervals](source-aware-execution-review-2026-12-13.md#emitting-complete-group-ranges)
      from the group directory to output. Check selected keys, count
      slots, cancellation and final column ownership across page and
      segment boundaries (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Use [one resident frame traversal](source-aware-execution-review-2026-12-13.md#moving-values-through-a-resident-window)
      for single and compatible windows. Preserve arithmetic order,
      check departing observations against their exact positions and
      charge nullable output through final delivery (CG-1, CG-2, CG-5,
      CG-20, CG-21).
    - [x] [Finalize exact window totals](source-aware-execution-review-2026-12-13.md#finalizing-exact-window-totals)
      from populated intervals. Retain full-width cancellation and
      nearest-even floating results through departures, exclusions and
      merges. Check both public plan forms (CG-1, CG-2, CG-5, CG-20).
    - [x] Keep [payload validation with the file that supplied it](source-aware-execution-review-2026-12-13.md#validating-hidden-fields-on-their-own-file)
      through joins and partitioned reads. Prove exact decimal
      coefficients for each generation and retain unproved text and
      numeric checks before returning a result (CG-1, CG-2, CG-5,
      CG-20, CG-21).
    - [x] Bind checked reader text to the exact source. Protect
      earlier probe keys from later filters and [reuse exact join coordinates](source-aware-execution-review-2026-12-13.md#reusing-exact-join-coordinates)
      only while the original directory or segment proof holds. Check
      both star orders, malformed text, collisions, resize and denial
      before publication (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] Validate [selected dictionary codes](source-aware-execution-review-2026-12-13.md#validating-dictionary-codes-before-discarded-text)
      before gathering discarded text. Check the original domain,
      independent nulls, validity of referenced values, cancellation,
      release and error order (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] [Check native offsets on discarded fields](source-aware-execution-review-2026-12-13.md#checking-native-offsets-on-discarded-fields)
      through the existing list and variable-width owners. Preserve
      both parent and child nulls, errors in selected order, pressure
      and cancellation (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] [Check selected records and lists in place](source-aware-execution-review-2026-12-13.md#checking-selected-records-and-lists-in-place)
      using the same checked list extents for streamed and indexed
      values. Preserve nulls, failure order, release and owned output
      for repeated positions (CG-1, CG-2, CG-5, CG-20, CG-21).
    - [x] [Validate discarded views in their original buffers](source-aware-execution-review-2026-12-13.md#validating-a-discarded-selection-without-gathering-it)
      only after binding the full selection. Keep source and result
      ordinals distinct in diagnostics, skip masked values and preserve
      independent output ownership (CG-1, CG-2, CG-5, CG-20, CG-21).
  - Acceptance follows the [design review's exit tests](native-execution-design-review-2026-12-11.md#acceptance-and-retirement)
    and the existing common acceptance contract. Require
    `fallback_attempted=false` and `external_engine_invoked=false`.
    A real Vortex payload must reopen independently. A placeholder path
    cannot satisfy CG-3. Lower work counters establish no performance gain.
    Keep new comparisons paused. Scheduling, new layouts and atomic
    publication across independent destinations retain their evidence and
    authority requirements. No competitive gate or release closes here.

The direct Parquet aggregation concurrency, durable aggregate-state lifetime,
and early key-first runtime-filter propagation follow-on
([design note](native-direct-parquet-agg-runtime-filter-2026-11-25.md),
[benchmark record](../benchmarks/native-direct-parquet-agg-runtime-filter-2026-11-25.md))
merged in [PR #1722](https://github.com/depsilon/shardloom/pull/1722) at
`04ad4b6d1ea1f12200b6bbd9bdb82e5ad5827bf3`. Building on that merged base, the
bounded **source-aware engine performance program (`2026-11-26`)**
([architecture note](native-source-aware-engine-2026-11-26.md),
[benchmark summary](../benchmarks/native-source-aware-engine-2026-11-26.md)) has
Orders 1–5 locally retained (covering `.vortex` `FileKernel` projection unwrap
& pushdown, Hive/`union_by_name` Parquet Stage-1 `RowSelection` & Chrysalis
flat-buffer gate, `RowSet` `EpochDomainMap` & `RowIndex::entry_hash` reuse,
borrowed `DistinctMeasureRows` & `canonical_slots`/`numeric_reuse`, and the
shared source and operator worker controller, parallel probe and multi-measure
`join_aggregate`). The [current match and grouping contract](source-aware-execution-review-2026-12-13.md#keeping-exact-matches-through-grouping)
uses one retained join for the caller and its workers. A unique build can lend
positions to the ordinary aggregate under the same validation rules.
[Orders 6 and 7](native-execution-design-review-2026-12-11.md#make-resource-ownership-and-adaptation-real)
have December 12 decisions to defer further changes pending evidence. This
scoped work leaves November 16 retired campaigns, Chrysalis (`PR #1699`), closed
Resonance, deferred finite `PulseWeave` feedback, and separate
portable-serverless/Foundry acceptance unchanged.

- [x] **Direct join aggregate — hosted integration**
  Status: Complete — [PR #1696](https://github.com/depsilon/shardloom/pull/1696)
  merged as `8969fc817` after all 58 PR checks passed. Exact-main CI and all
  54 required checks pass; Cloudflare Workers retains the existing maintainer exception.
  The [unique inner-dimension stage](native-join-aggregate-2026-11-16.md) is
  [locally retained](../benchmarks/native-join-aggregate-2026-11-16.md). All 630
  requests pass; complete engine time is 94.178862655 → 91.576505630 seconds.
  Its 40 activated requests change 5.718050585 → 5.596205335 seconds; both
  original large star requests regress. No causal or large speedup is established.
  Execution checklist:
  - [x] Complete source, installed-package and complete-result acceptance.
  - [x] Complete hosted review, CI, merge and exact-main verification.

- [x] **Native spatial values — hosted integration**
  Status: Complete — [PR #1697](https://github.com/depsilon/shardloom/pull/1697)
  merged as `6688dd9b9` after 57 required PR checks passed and review was clear;
  Cloudflare Workers retains the existing maintainer exception. Exact-main CI
  and all 54 required checks pass.
  The [spatial unit](native-spatial-values-2026-11-16.md) supports 15 expressions
  over native 2D Point, LineString and Polygon values. All 462 installed tests
  pass without skips.
  Execution checklist:
  - [x] Complete source, runtime, installed-package and documentation acceptance.
  - [x] Complete ready-PR review, CI, merge and exact-main verification.

- [x] **Deep-traversal groundwork — PR checkpoint**
  Status: Complete (checkpoint closed) — [PR #1698](https://github.com/depsilon/shardloom/pull/1698)
  merged as `abf1198a7` after all GitHub Actions PR checks passed (including
  CodeQL, Python tests, Release readiness reports, Native test partitions, and
  Native Python wheel acceptance; Cloudflare Workers retains the existing
  maintainer exception). Keep full deep-traversal acceptance open; public
  nesting limits remain unchanged.
  The [checkpoint and deferred scope](native-deep-traversal-checkpoint-2026-11-17.md)
  distinguish tested internal robustness from the still-unproven complete user workflow.
  Execution checklist:
  - [x] Complete current source/provider validation and package metadata; retain
    full hosted native/platform/package checks as separate required evidence.
  - [x] Open the ready PR and address review/check failures within this checkpoint.
  - [x] Leave remaining deep traversal after Foundry integration.

- [x] **Shared native capability incorporation**
  Status: Merged (#1699, `aa8407d6f`) — the [November 18 result](native-shared-combined-acceptance-2026-11-18.md)
  passes source, complete-workflow and installed-package checks, and required
  hosted CI checks passed in PR #1699. The bounded performance screens admit no
  new finite-feedback control; actual feedback stays deferred pending material
  owner evidence. This item retains the November 17 priority and item 20/F ownership.
  The [incorporation contract](native-shared-capability-incorporation-2026-11-17.md)
  extends item 20 and PulseWeave investigation F through existing admitted-operation,
  source, resource, operator and result owners. Item 23's completed adaptive
  execution is reused; Chrysalis and Resonance consume this foundation later.
  - Intake review: accept shared lifecycle/control and composition gaps; reuse
    existing adaptive execution, keys/windows and output replay/fanout; keep
    advisory capabilities report-only and removed investigations removed.
  - V1 scope classification: `v1_candidate_pending_feasibility` for new performance
    mechanisms, explicitly prioritized; existing supported-path correctness and
    resource obligations remain required. No new phase or CG identifier.
  - ShardLoom technique review: connect PulseWeave, Capillary Units, FlowInventory,
    ScarcityLedger, EndoPulse and ProofBound to actual owner controls; preserve
    metadata-first execution, dynamic admission, timing boundaries and evidence
    tiers. Coordinate with existing adaptive sizing inside caller ceilings.
  Execution checklist:
  - [x] Map every named capability to current owners, callers, operative controls,
    observation types, legal domains and remaining integration gaps in the
    [source-backed owner map](native-shared-capability-owner-map-2026-11-17.md).
  - [x] Correct pure planning/application claims and preserve role checks;
    v2 evidence keeps unobserved lifecycle and memory quantities unavailable.
  - [x] Complete the declared numeric/UTF8 target screens and record no admitted
    finite-feedback candidate without reviving removed experiments.
  - [x] Extend the shared Capillary lifecycle through completed results, downstream
    retention, refusal, cancellation, drain and final-owner release.
  - [x] Record the no-change feedback disposition; preserve current applied sizing
    and keep new finite PulseWeave application explicitly deferred.
  - [x] Verify compatible source/population facts, prepared keys/expressions and
    native representations in the declared existing and composed controls.
  - [x] Prove complete source-to-delivery ownership and reconcile all seven intake
    families with executed, justified-decline or explicit unobserved dispositions.
  - [x] Record the shared-contract dependencies for later Chrysalis and Resonance work.
  - [x] Complete local correctness/resource checks, bounded performance dispositions,
    public-interface, source and installed-package acceptance.
  - [x] Complete required hosted review/checks and merge; keep audit gates blocking.
  - Next outcome and scope: hosted closeout proceeds independently while Chrysalis
    and Resonance use the locally accepted shared ownership foundation. The seven
    families bind 107 distinct executed tests, not blanket propagation coverage.
  - Acceptance and verification: real application at eligible physical opportunities,
    specific declines, truthful missing observations, unchanged semantics and
    ownership through delivery; exact owner tests, complete workflow controls,
    required Rust/native/package gates and a frozen scoped comparison as defined
    in the contract. Do not substitute capability labels for execution evidence.
  - Boundaries: ordinary execution needs no durable preparation; requested output
    semantics and Vortex-native I/O remain. No removed campaign, Full43/full10k,
    package publication, external engine or competitive claim is authorized here.
    Preserve `fallback_attempted=false`, `external_engine_invoked=false` and
    `claim_gate_status=not_claim_grade`; CG-1 through CG-23 remain independent.

- [x] **Combined rich-data and analytical acceptance**
  Status: Merged (#1699, `aa8407d6f`) — [complete mixed and analytical workflows](native-shared-combined-acceptance-2026-11-18.md#combined-user-workflows)
  pass all 466 installed tests without skips, and required hosted CI checks
  passed in PR #1699.
  Verify the mixed workflow in the [rich-data contract](native-rich-data-lifecycle-2026-10-24.md)
  and remaining [analytical program](native-broad-query-program-2026-10-26.md).
  Execution checklist:
  - [x] Reconcile existing-depth item-19 and item-20 obligations with accepted evidence;
    carry the deferred deep-traversal lifecycle after Foundry integration.
  - [x] Verify complete mixed values, resource pressure and ownership across public interfaces.
  - [x] Record scoped acceptance, the existing remote-refresh deferral and remaining
    independent competitive gates; do not mark all of items 19/20 complete.
  - [x] Complete the enclosing batch's hosted acceptance.

- [x] **Chrysalis Cells and Map**
  Status: Merged (#1699, `aa8407d6f`, locally retained) — [RFC 0045](../rfcs/0045-partial-native-source-coverage.md),
  the [prospective comparison report](../benchmarks/native-chrysalis-partial-coverage-2026-11-21.md)
  and the [portable evidence packet](../release/evidence/chrysalis-partial-coverage-2026-11-21/README.md)
  bind local source, resource, `NativeSession::close()` optional reclamation, release
  build and isolated installed-wheel acceptance (`468/468` installed tests without skips),
  and required hosted CI checks passed in PR #1699.
  The frozen 18-request sequential comparison records `150.509625 → 149.794248 ms`
  engine time (`-0.48%`, with `numeric-overlap` `16.194250 → 12.276124 ms` and
  `text-overlap` `54.002292 → 52.303834 ms`, while all eight non-reusing control groups
  regress `+4.901207 ms` and `public_query_terminal_nanos` changes `169.037209 → 170.560665 ms`).
  No large or general causal speedup, durability or competitive-gate closure is claimed.
  The [shared-source extension](native-chrysalis-resonance-cells-2026-11-16.md)
  governs the following Resonance investigation.
  Execution checklist:
  - [x] Complete the targeted RFC and existing-provider review.
  - [x] Implement the admitted bounded scope and complete-workflow acceptance.
  - [x] Complete the enclosing batch's hosted acceptance.

- [x] **Resonance Cells and Leases**
  Status: Closed (not retained — attribution negative, merged [#1711](https://github.com/depsilon/shardloom/pull/1711), `91fbee00212e2b4267505ed1b0f63eb68110ce6e`) — [RFC 0046](../rfcs/0046-resonance-cells-and-leases.md)
  completed the Vortex-first provider review and pre-implementation attribution screen
  ([benchmark report](../benchmarks/native-resonance-attribution-screen-2026-11-21.md)).
  The frozen 6-scenario matched two-consumer comparison over `131,072` rows recorded
  `164.593625 → 166.171249 ms` total engine time (`+1.577624 ms`, `+0.96%`), with 5 of 6
  scenarios regressing (`utf8_high_card_overlap` `-4.03%`, `utf8_compound_overlap` `+5.58%`,
  `numeric_overlap` `+4.18%`, `mixed_limit_overlap` `+0.38%`, `disjoint_control` `+3.94%`,
  `single_consumer_control` `+2.63%`). Under RFC 0046's retain/drop gate, zero Resonance
  runtime code was retained and prototype source files were reverted cleanly after verifying
  the 9 isolation/cancellation/limit/resource-release unit tests passed. No phase or
  CG-1–CG-23 gate closes; no speedup is claimed.
  Execution checklist:
  - [x] Complete the targeted RFC and existing-provider review.
  - [x] Verify shared preparation, cancellation, resource ownership and final release.

- [ ] **Portable serverless execution**
  Status: Deliveries 1–2 and local Delivery 4/5 foundations verified — headless Rust worker,
  durable preparation/result manifests, canonicalized selective-column durable preparation
  (`projected_columns` / `prepare_columns`), cost-aware routing policy (`PrepareIfReuseJustifies`),
  5-cohort local execution proof (`cold_direct`, `cold_prepare`, `warm_prepared_reuse`,
  invalidation, concurrent reuse), explicit `live_host_verified=false` / `billed_usage_available=false`
  reporting, isolated attempt cleanup, atomic commit fencing and retained-owner pinning implemented
  under [RFC 0047](../rfcs/0047-portable-serverless-worker-and-durable-artifacts.md);
  real managed serverless host deployment, live-host billed telemetry and remote object-store
  selective range reads remain open pending live host access.
  Use the [portable worker and durable-artifact contract](native-serverless-execution-2026-11-08.md).
  Execution checklist:
  - [x] Complete portable worker, artifact and policy foundations.
  - [x] Use one admitted SQL declaration for direct and prepared files. Require
    complete column demand before narrowing and preserve the original schema.
    Validate [v2 durable manifests](../rfcs/0047-portable-serverless-worker-and-durable-artifacts.md#local-worker-integration-contract),
    pinned readers, process exit, competing attempts and retry integrity locally.
  - [ ] Prove one explicitly selected host and selective-access stages.

- [ ] **Foundry integration**
  Local scope under RFC 0044 and RFC 0036, CG-18/20/21/23.
  The [native Conda recipe](../../packaging/conda/shardloom-native/meta.yaml)
  follows the workspace version and checks the installed extension, CLI and
  Parquet readback. The [transform adapter](../../python/src/shardloom/foundry.py)
  resolves one declared view and uses the shared reader, native plan and writer.
  The [installed-wheel tests](../../python/tests/test_foundry_native_adapter.py)
  cover multi-file joins, exact file sets, explicit read modes, schema and
  row-count receipts, resource limits, failed handoffs and source changes.
  Local checks also cover matching declarations across aliases, nested file
  additions, loss of a resolved snapshot and replacement of a staged part.
  Incremental fixtures exercise typed Vortex state, exact grouped changes,
  competing pending records and recovery after a host commit. Native spill grants, cleanup receipts,
  quota refusal, Arrow exchange budgets and cancellation before publication
  are checked for local jobs. Live enrollment, target Linux verification, actual
  managed transaction readback and platform cancellation remain open.
  Follow the [item-21 delivery contract](native-foundry-integration-2026-10-25.md).
  Foundry hosts the job; ShardLoom computes through its native public interfaces.
  Execution checklist:
  - [x] Exercise local installed-package handles and native state recovery.
  - [x] Verify declared file scope, host-attested pins, range-specific reuse,
    original selected files and checkpoint changes during staging and commit
    in the [local transform tests](../../python/tests/test_foundry_native_adapter.py).
  - [x] Use the [same local package check](../../packaging/conda/shardloom-native/run_test.py)
    in the native Conda recipe and wheel jobs. Require cross-file grouping,
    independent Parquet readback and withdrawal after a declined write.
  - [ ] Prove the pinned installed native package and actual transform/output readback
    in the target Foundry enrollment.
  - [ ] Complete scalable multi-file adapter and failure-safe native writer acceptance.
  - [ ] Complete the selected incremental and managed-Iceberg workflows.

- [x] **Resource-admitted deep traversal**
  Status: Merged and hosted-accepted ([#1711](https://github.com/depsilon/shardloom/pull/1711), `91fbee00212e2b4267505ed1b0f63eb68110ce6e`) — public payload depth-24 ceiling empirically retained; local and hosted acceptance complete (57/57 GitHub Actions + CodeQL checks green on #1711, including `Patched Vortex providers`, `Native test partitions (0..3)`, and `Native Python wheel` acceptance). The [PR checkpoint](native-deep-traversal-checkpoint-2026-11-17.md)
  preserves completed groundwork; public nesting limits and full-item gates
  remain unchanged. Establish the concrete user benefit before expanding this work.
  This will close the remaining depth obligation in the
  [rich-data lifecycle](native-rich-data-lifecycle-2026-10-24.md). The depth-24
  boundary remains until provider serialization, value traversal and final-owner
  cleanup are covered together. Schema, array and scalar cleanup now pass
  8,192-level small-stack tests, including detached/concurrent owners and panic
  ordering. Equality, hashing and extension nullability also pass 8,192-level
  small-stack checks, with recursive-reference hash compatibility and lazy parse
  order verified. The iterative FlatBuffer writer preserves existing bytes and
  metadata callback order and passes the same deep write test. Eager logical
  reads preserve lazy caches, callback/error order and pending extension contexts;
  8,192-level internal success/failure parsing passes on a small stack. Ordered
  physical verification now preserves the original malformed-input errors and
  exact depth/table/byte thresholds; explicit test-only deep options pass on the
  same small stack while public defaults remain unchanged. Schema Display keeps
  original bytes with iterative continuations; schema and scalar Debug have
  explicit bounded expansion. Scalar clone/equality/hash/ordering and validation
  pass the same deep-stack checks, with original shallow hash feeds, validation
  errors and callback order preserved. Typed/raw scalar Display now preserves
  original output, lazy/callback order and failed-sink boundaries on the same
  deep-stack checks. Defaults/zero construction, zero inspection and approximate
  size estimates also pass, preserving nullable widths, lazy short circuits,
  validation callback order and failed partial cleanup. Native array writing now
  preserves byte output, provider wire substitutions, callback order, shared
  buffers and partial failures through flat owners and continuations. Physical
  ArrayNode verification preserves malformed-data errors and configured limits;
  8,192-level writing, failure cleanup and explicit-option verification pass on
  small stacks. All 5,856 array-provider tests pass
  (one existing ignored test), and strict provider lint passes. The two native
  schema JSON writers now share admitted borrowed continuations, preserving
  exact bytes, write-failure boundaries, callback order and 8-MiB limits.
  Deep writing, denial, cancellation and refund checks pass. The native
  workspace passes all 7,356 tests (42 existing opt-in tests ignored), strict
  lint and formatting at this checkpoint; final whole-unit acceptance remains
  required. Native protobuf schema conversion and temporary protobuf ownership
  now pass the same deep conversion/failure/cleanup checks; shallow bytes,
  malformed-object errors, lazy evaluation and extension callbacks match the
  original converters. Scalar-value conversion now preserves all leaf policies,
  one-layer extension unwrapping, lazy field order and repeated validation
  callbacks through the same deep conversion and failure-cleanup checks.
  Protobuf root clone/equality now use ordered continuations; independently
  retained generated containers share them. Original generated references verify
  shallow bytes, malformed objects, floating-point equality and diagnostic flags.
  The 32-owner-edge diagnostic boundary and 8,192-level trait/cleanup checks pass
  on 128-KiB stacks. Protobuf writing and length measurement now use borrowed
  continuations and a flat writing plan. Independent original-model fixtures
  verify exact bytes, capacity refusal and unchanged default decoding, including
  malformed errors, input consumption, groups and partial merges. Complete
  fixture grammar checks cover 8,192-level writing on the same small stacks.
  All 5,872 provider tests and strict provider/native lint pass at that checkpoint.
  The pinned Prost 0.14.4 patch now supplies checked delimited-message/depth
  continuations and iterative unknown-group skipping. Both default and optional
  unlimited-default configurations pass all 418 codec tests; explicitly supplied
  bounds remain enforced in either configuration. Strict checks, both no-standard-
  library builds and native workspace lint pass. Nine provider graphs select the
  same-version patch without other lock changes; the older ORC graph is unchanged.
  Protobuf model decoding now uses ordered owned continuations with original
  optional/same-variant partial updates, repeated/replacement commit rules,
  box reuse, exact error context and input consumption. Original generated
  models verify malformed and interrupted inputs without read replay.
  Explicitly bounded 8,192-level schema/value decoding, refusal and cleanup pass
  on 128-KiB stacks. All 5,876 provider tests and strict provider/native lint pass
  at this checkpoint. Logical array loading now has an explicit continuation
  path that preserves conditional/repeated child requests, caught errors,
  metadata/validation/statistics order and foreign descendants. Migrated core,
  FSST, Zstd and DateTimeParts decoders share their original bodies with the
  unchanged synchronous entrypoints. Six focused tests and 8,192-level real
  nested-array/opaque-chain checks pass on 128-KiB stacks, including error,
  panic and retained-owner cleanup. All 5,882 array, 127 FSST, 96 Zstd and 138
  DateTimeParts provider tests pass, with two existing ignored tests in total,
  plus strict lint. The remaining nine registered codec source patches now pass
  all 1,713 standalone tests and strict lint. Nineteen native fixtures cover
  complete values, physical graphs, legacy versions, conditional child failures
  and malformed metadata; a standalone OnPair continuation test covers its five
  children and nullable values. Sequence's unchanged no-child decoder is included.
  Native workspace strict lint passes. Same-version intake, original-body
  comparisons, six upstream golden fixtures, standalone lock identity and license
  checks pass. Native memory prepayment, value traversal and complete deep-workflow
  acceptance remain open; default decode and public depth limits are unchanged.
  Terminal native JSON now uses an admitted flat view arena and ordered write
  continuations. Five focused tests preserve original output, scalar/copy counts,
  failed-write prefixes and cancellation boundaries; 8,192-level Struct,
  FixedSizeList and mixed views pass construction, interrupted writing and
  cleanup on 128-KiB stacks. Wide siblings, memory refusal and final-owner
  release also pass. The complete native workspace passes all 7,363 tests
  (42 existing opt-in tests ignored), strict lint and formatting with the codec
  and terminal-JSON changes together. Typed native counter layout and array
  construction now use admitted ordered continuations. Four focused tests
  preserve original values, logical/copy sizes, errors and default expansion;
  8,192-level Struct/List/FixedSizeList/mixed construction, partial failure,
  allocation-panic cleanup and memory refusal pass on 128-KiB stacks. All 13
  existing typed-source and 17 variable-tensor tests pass, as do strict native
  workspace lint and formatting. Typed JSON parsing now uses ordered
  continuations and a parsed-value owner with prepaid iterative cleanup. Four
  focused tests preserve original numbers, full values, duplicate/error order,
  depth boundaries and exact diagnostics; 8,192-level success/failure/unwind,
  partial-container refusal and width-independent cleanup pass on small stacks.
  All 221 typed-boundary tests pass, including real spill and writer/reopen
  cases, together with strict native workspace lint and formatting. These are
  source checkpoints. JSON-to-native schema conversion now uses admitted
  ordered continuations, preserving all native leaf/extension schemas, exact
  errors and metadata/child validation order against the original converter.
  Four focused tests cover 8,192-level conversion, detached children, late
  failure, allocation refusal and cleanup on 128-KiB stacks. The complete
  native test population passes all 7,375 tests across source-identical bounded
  runs (42 existing opt-in tests ignored), with strict lint and formatting.
  Preserve the original workspace deadline failure: its sole unfinished
  calendar cleanup test and remaining integration/example targets passed in
  separate bounded runs. Native payload copying and scratch estimation now use
  admitted ordered continuations. Nine frozen original function bodies verify
  shallow schema/wire output, encodings, scalar counts, retained bytes and
  errors across copy policies, wrappers and shredded Variant inputs. Private
  8,192-level default construction and prepared-identity validation pass on
  128-KiB stacks, including deep/late errors, denied growth, allocation panic,
  cancellation and escaped-owner refunds. All 243 payload-related tests and
  strict native workspace lint pass at this checkpoint. Preserve the original
  unprepared-source stack failure as an original observation. The following
  optimizer checkpoint replaces that recursive driver with ordered native
  continuations. Frozen original methods verify rule/trace order, sharing,
  graphs, values, statistics, marking, exact errors and rewrite limits.
  Unprepared 8,192-level compound arrays, rewritten descendants and deep
  error/panic cleanup pass on 128-KiB stacks; the native copier now passes its
  deep identity validation without preparing fixture layers. All 5,885 array
  provider tests pass (one existing opt-in test ignored), together with strict
  provider/native workspace lint, formatting and provenance/license checks.
  Explicit buffer owner links and a shared native credit chain now replace
  recursive allocator/buffer wrappers. Shallow original-wrapper comparisons
  preserve pointer identity, views and release order; 8,192-link allocation,
  freeze, external reservation, shared/weak/concurrent owners and one-panic
  cleanup pass on 128-KiB stacks. All 285 buffer-provider tests and 19
  documentation tests pass, alongside 198 native credit and 243 payload tests,
  strict provider/native workspace lint and provenance/license checks. Preserve
  the original lint failures and the guard's refusal of an overlapping check.
  The pinned Parquet Variant byte reader now fully validates container children
  through borrowed ordered continuations. Four frozen original methods preserve
  complete values, malformed-error order, inherited panic behavior, lazy views
  and validated no-ops. Raw 8,192-level object/list/mixed validation and deep/late
  failures pass on 128-KiB stacks. All 160 reader tests, eight upstream
  interoperability tests and 59 documentation tests pass, alongside 38 native
  Variant and 243 payload tests and strict provider/native workspace lint.
  Same-version archive, all 61 upstream fixture identities, lock and license
  checks pass. Preserve the original compile/lint/corpus failures and eight
  connector-altered binary fixture observations; corrected fixture bytes match
  every recorded Git blob.
  Native raw framing/duplicate-name inspection and typed/shredded Variant
  validation now use ordered continuations. Seven frozen original functions
  preserve complete shallow results, first errors and raw cancellation/panic
  callback order. Raw frames remain inside the existing byte-work grant with
  checked capacity overlap; typed parents retain raw buffers, complete list
  coordinate owners and shell credits until their children finish. Private
  8,192-level object/list/mixed validation, denied growth, late errors,
  cancellation and inherited decoder-panic cleanup pass on 128-KiB stacks.
  All 42 Variant tests and 245 payload regressions pass; the final extended
  fixtures and strict native workspace lint pass on the current sources.
  The inherited out-of-range provider date panic is preserved, not corrected
  by this continuation work. Variant workspace sizing now uses credited ordered
  continuations for physical storage, expanded raw values and typed shells.
  Nine frozen original functions and five unchanged helpers preserve sizing,
  partial credit and error order; 8,192-level small-stack controls prove costs,
  denied growth, cancellation and panic cleanup. All 44 Variant tests, 245
  payload regressions and strict native workspace lint pass on the same sources.
  Six native payload-presence classifiers now share the admitted borrowed schema
  cursor. Frozen original predicates and exact transformations at all 16 callers
  preserve family decisions, ordering and rejection messages. Shallow eager/lazy
  parity, early-match lazy-field suppression, 8,192-level small-stack traversal,
  denied growth, shared-subtree work bounds and cancellation/unwind cleanup pass.
  The focused three tests, 538 nearby regressions and strict native workspace
  lint pass; one existing release benchmark remains ignored. The initial
  invalid nonnullable-Null fixture failure is retained.
  Native preparation for Arrow export now uses one credited traversal for
  ordinary arrays, Variant wrappers and shredded values. Eight original
  functions verify prepared bytes, encodings, expansion counters, first
  errors and callback order. Deep structs, lists, mixed values with UUID
  leaves and Variant wrappers pass at 8,192 levels on 128-KiB stacks.
  Retained offsets, denied growth, cancellation and panic cleanup pass.
  All 542 selected regressions pass with one existing release benchmark
  ignored. Both focused tests and strict native workspace lint pass on the
  final sources. Arrow Variant intake now follows dictionary keys iteratively,
  validates shredded lists at their original offsets and holds each object's
  raw validation credit through its final field check. Three original functions
  verify selected rows, null handling, first errors and callback order. Borrowed
  8,192-level structs, lists and mixed trees pass on 128-KiB stacks, including
  denied growth and cancellation/panic cleanup. All 556 selected regressions
  pass, with one existing opt-in benchmark ignored. Strict native workspace lint
  and all three focused write-only configuration tests pass. The write-only
  build also exposed two tests missing their local-execution feature conditions.
  Native binary-object discovery now shares the borrowed schema cursor.
  Descriptor traversal uses credited continuations with the operation's source,
  memory and cancellation owners. Two frozen functions confirm lazy field and
  callback order, including selected list ranges and null ancestors. All four
  focused tests pass, including 8,192-level mixed values on a 128-KiB stack and
  denied capacity replacement after partial traversal. The 413 selected
  native regressions, strict native workspace lint and binary-object feature
  checks pass. Six opt-in tests remain ignored in the selected native sweep.
  Nested relational keys now bind into a credited child-before-parent arena;
  comparison, validation, hashing and exact identity use borrowed continuations.
  Seven frozen original methods and eleven unchanged key methods preserve
  values, ordering, hash bytes, first errors and writer/cancellation behavior.
  Deep 8,192-level native keys pass on 128-KiB stacks, including partial binding,
  denied growth, writer failure, panic cleanup and exact credit refunds.
  The shared continuation stack keeps four frames inline before credited heap
  growth. This repairs the original 4-MiB output-compaction pressure regression
  without increasing the grant or changing copier leaf/enter/resume behavior.
  All sixteen focused key, copy, stack and output controls pass on the final
  sources, together with strict native workspace lint and the complete selected
  regression sweep: 1,490 passed, zero failed and eleven existing opt-in checks
  ignored. The earlier incomplete sweep, reproduced capacity denial and test-only
  lint failure remain preserved. Public depth admission still waits for Arrow
  schema and final owners, provider export and compute, native memory prepayment
  and complete deep-workflow acceptance.
  Arrow schema ownership/structural operations, descriptor cleanup/clone,
  validation/slicing/alignment and typed descriptor export are implemented at
  this checkpoint. Focused provider suites pass 180 schema, 61 descriptor and
  788 array tests, with one existing array ignore. Native conversion, actual
  caller prepayment, provider compute and the complete deep workflow remain
  unaccepted. These tests do not authorize deeper public input or a performance claim.
  The November 21 completion closes the remaining iterative provider slice/pushdown
  work and 128-KiB stack audit (`deep_traversal_provider_128k_stack_audit` at depths
  64, 512 and 2,048), adds the complete depth-24 end-to-end nested workflow with
  native spill, `.vortex` write, fresh reopen, detached batch retention,
  pre/mid-stream cancellation and `64-KiB` budget refusal
  (`deep_24_end_to_end_nested_workflow_spill_vortex_arrow_and_cleanup`), and records
  the empirical 42-cell depth-boundary matrix and permanent regression
  `deep_24_all_seven_format_boundaries_and_32_limit_probe` retaining ShardLoom's
  public payload depth-24 ceiling without overriding `VORTEX_MAX_LAYOUT_DEPTH` or
  FlatBuffers `max_depth`. Local November 21 validation passes `arrays` (26
  commands), `io` (8 commands) and `formats` (20 commands), workspace tests
  (`3,352` passed across `108` targets), `deep_traversal_tests` (`3` passed),
  `check_python_license_bundle.py` (`421` registry and `30` vendored packages)
  and the native Python `core` shard (`test_count=1356`, `1,338` executed, `0`
  failures/errors, `11` skipped), as recorded in the
  [November 21 checkpoint update](native-deep-traversal-checkpoint-2026-11-17.md#november-21-completion-update);
  hosted acceptance remains pending.
  Execution checklist:
  - [x] Inventory schema, value, transport and provider ownership boundaries.
  - [x] Add a memory-admitted iterative schema cursor and focused regressions.
  - [x] Share fallible provider child traversal with result-schema admission.
  - [x] Add intrinsic schema, array-slot and scalar cleanup with retained-owner proof.
  - [x] Make native schema equality, hashing and extension nullability stack-safe.
  - [x] Replace recursive native schema writing while preserving FlatBuffer bytes.
  - [x] Replace eager logical schema reading while preserving lazy views and errors.
  - [x] Make physical schema verification iterative with unchanged checks and limits.
  - [x] Complete native provider serialization, value traversal and cleanup.
  - [x] Verify deep import, retain, filter/join, spill, write, reopen and export.
  - [x] Complete source, installed-package and hosted acceptance.

- [ ] **AI data workflows**
  Status: Core native module, 5-workload acceptance, and mixed-dataset / tight-memory /
  separate-process `.vortex` reopen / adversarial verification completed locally and wired into
  [`scripts/prove_native_python_wheel.py`](../../scripts/prove_native_python_wheel.py) —
  [`python/src/shardloom/ai.py`](../../python/src/shardloom/ai.py) and
  [`python/tests/test_ai_data_workflows.py`](../../python/tests/test_ai_data_workflows.py) deliver
  model-ready typed CPU batches over `__arrow_c_stream__`, generation-checked streaming and
  strictly-increasing-read indexed dataset adapters, persisted fitted feature preparation
  (`shardloom.ai_fitted_feature_pipeline.v2`), deterministic group/time splits, availability-time
  `join_asof`, exact filtered native vector retrieval with late payload fetch, lexical BM25/hybrid
  search, evaluated opt-in int8 compact-vector comparison (recording upstream
  `vortex-turboquant` 0.74.0 is omitted and `exact_globally=false`), empty-dataset / repeated-index /
  mutation-isolation / partial-publication rollback safety, and mixed scalar+vector+media+nested-struct
  `.vortex` reopen across separate processes. The [optional installed-wheel handoff](../../python/tests/ai_consumer_handoff.py)
  passed with real PyTorch and Hugging Face Datasets clients on macOS arm64. Shared projection,
  bounded shuffle, indexed buffer accounting, spawned workers, early close and worker errors
  have local coverage. One-shot grouped splits preserve null keys and row
  order. Both clocks in a historical feature lookup are enforced by the
  shared as-of join, including persisted ordered runs. Rebuild group splits
  created with the previous Python hash before combining populations.
  [Feature fitting](native-ai-data-workflows-2026-10-24.md#fit-once-and-apply-the-same-feature-state)
  now reduces one training stream into one native result. Typed vocabularies
  use the shared DISTINCT directory and ordinary left joins. Refit v1 state
  before using these mappings.
  [Shared retrieval](native-ai-data-workflows-2026-10-24.md#retrieval-over-one-eligible-population)
  carries source positions through filters and computed ordering keys.
  The native plan checks eligible IDs and fuses vector scores with lexical hits.
  [Opt-in affine conversion](native-ai-data-workflows-2026-10-24.md#explicit-affine-comparison-contract)
  compares both rankings on one input. The [native lexical index](native-ai-data-workflows-2026-10-24.md#native-lexical-integration-contract)
  shares expression, reduction, ranking and memory owners. Rebuild earlier
  indexes for the v3 Vortex layout. File freshness uses the same selected
  source inventories as execution. Scale and timing evidence remain open.
  Follow the [item-22 package](native-ai-data-workflows-2026-10-24.md), preserving
  typed model-ready batches, source generations, ownership and retrieval semantics.
  Execution checklist:
  - [x] Complete typed batches, loaders and persisted fitted feature state.
  - [x] Verify optional CPU consumers against an installed wheel.
  - [x] Verify single-read splits with missing groups and both feature time constraints.
  - [x] Move remaining fitted-statistic and category work into shared plans.
  - [x] Complete exact filtered retrieval and the selected lexical/hybrid workflows.
  - [x] Verify mixed workflow fidelity, resources and feature-specific acceptance.
  - [x] Check computed ordering, row identity and explicit Int8 round trips.
  - [x] Move lexical tokenization, posting counts and scoring into shared native operations.
  - [x] Verify source scope, index ownership and bounded publication with the native index.
  - [ ] Measure consumer and retrieval costs under the frozen quality and resource controls.

#### Reconciled E2E Queue Before Version 1.3.0

Reconciles the revised 17-item end-to-end execution queue (`E2E-FIX-01` through `E2E-PYO3-01`)
onto the current `v1.1.0` codebase ahead of **Version 1.3.0 source milestone** (see
[v1.1.0 queue reconciliation](e2e-v110-queue-reconciliation-and-r3-inventory-2026-11-21.md)).
Items and sub-items already delivered on `v1.1.0` (`#1543`, `#1711`, `#1713`) are checked `[x]`
with verified repository evidence; genuinely remaining items stay `[ ]` in exact execution order
with `CG-1` through `CG-23` open and `claim_gate_status=not_claim_grade`.

- [x] `E2E-FIX-01` complete exact `i128` integer `SUM`/`AVG` accumulators (C7 JSON, Python materialization guards, and Timestamp units already landed in `v1.1.0`).
  - Queue identifier only: `E2E-FIX-01` executes remaining pre-optimization correctness repairs under canonical `PERF-04`, `PERF-08`, and `CG-5`/`CG-20` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [x] C7 whole-file JSON typed construction shipped prior to `v0.4.0`.
    - [x] Python `_bounded_materialization_report` / `_bounded_schema_report` (`python/src/shardloom/query.py:6923-6962`) delegate directly to `self.collect(...)` without early-return dead guards.
    - [x] Four-unit Arrow `Timestamp` (`Second`, `Millisecond`, `Microsecond`, `Nanosecond`) normalization landed under `NATIVE-TIMESTAMP-PROVIDER` (`#1543`).
    - [x] Replaced lossy `f64` integer `SUM`/`AVG` accumulators (`> 2^53` precision truncation) across `shardloom-vortex` (`NumericAggregateSum::ExactInteger(CompactI128)`, `BoundNumericCell`, direct/compact/fused/encoded/footer/relational paths) while keeping `NumericAggregateSum` 24 bytes / 8-byte aligned and preserving the `DType::Primitive(PType::F64)` output schema, with exact `> 2^53` cancellation, `average(count)`, and overflow-promotion tests.
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [ ] `E2E-VERIFY-01` establish same-commit baseline, offline independent differential correctness oracles, and CI perf-smoke ahead of kernel rewrites.
  - Queue identifier only: `E2E-VERIFY-01` groups canonical `PERF-01` same-commit baseline work and `RFC 0015` / `PERF-12` independent oracle infrastructure ahead of `E2E-PERF-00`–`06`, with relevant competitive gates `CG-5`, `CG-6`, `CG-15`, `CG-16`, and `CG-20` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [ ] Capture a same-commit `PERF-01` exclusive-span baseline (`Full43` + `100M` ingest stage attribution, CPU user/sys split, page faults, Peak RSS) once the external `100M` `hits` dataset and offline DuckDB oracle environment are mounted (protocol and automated evaluator frozen in `docs/benchmarks/e2e-perf-baseline-protocol-v110.md` and `scripts/evaluate_perf_ship_drop.py`).
    - [x] Aligned independent DuckDB SQL oracle (`scripts/clickbench_independent_reference.py`) with `E2E-FIX-01` exact `HUGEINT` accumulation, documented frozen baseline/retain/drop contract (`docs/benchmarks/e2e-perf-baseline-protocol-v110.md`, `scripts/evaluate_perf_ship_drop.py`), and preserved offline unit tests (`scripts/test_clickbench_independent_reference.py`, `scripts/test_evaluate_perf_ship_drop.py`).
    - [x] Added seeded deterministic property/fuzz differential Rust suites covering `> 2^53` cancellation, nulls, Zipf skew, ties, selective predicates, and constrained forced spill (`shardloom-vortex/src/local_primitives/differential_oracle_tests.rs`) plus bounded-fixture CI perf-smoke (`scripts/run_ci_perf_smoke.py`, `scripts/test_ci_perf_smoke.py`).
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] `E2E-VERIFY-02` add paired warm resident-session benchmark lanes alongside cold per-process CLI spawns ahead of `E2E-PERF-01`.
  - Queue identifier only: `E2E-VERIFY-02` closes `PERF-01`/`PERF-02`/`PERF-12` warm-vs-cold timing-surface measurement ahead of session optimizations (`E2E-PERF-01`), with relevant competitive gates `CG-2`, `CG-5`, `CG-6`, `CG-17`, and `CG-21` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [x] Extended `scripts/run_clickbench_query_uat.py` with `--lane warm_resident_session` / `--lane paired` and `--concurrent-workers` (`timing_surface` separation across `cold_process_cli`, `warm_resident_session`, and `warm_resident_concurrent`, separate `worker_startup_seconds`, and `verify_zero_answer_cache` enforcement verified in `scripts/test_clickbench_query_uat.py`).
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] `E2E-ARCH-01` reconcile canonical queue owners and finish R3 modularization & typed evidence bags (`shardloom-bench` extraction, `run_all_checks.py`, typed `serde` evidence structs, and R3 thin-facade splits landed).
  - Queue identifier only: `E2E-ARCH-01` groups structural queue cleanup, compile/binary decoupling, and R3 cleanup (`AGENTS.md`, `RFC 0024`, `PERF-01`, `PERF-10`), with relevant competitive gates `CG-2`, `CG-5`, `CG-6`, and `CG-20` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [x] Remove `shardloom-vortex/src/traditional_analytics.rs` (`56.5K` LOC) from `shardloom-vortex`, land `DocumentReadCache` + `scripts/run_all_checks.py` (`#1711`), and publish the R3 module-boundary & public-symbol inventory (`e2e-v110-queue-reconciliation-and-r3-inventory-2026-11-21.md`).
    - [x] Split inline test suites and report dataclasses out of the largest monoliths via thin re-export facades (`local_primitives/inline_tests.rs`, `ingest/vortex_ingest_inline_tests.rs`, `routing/public_workflow_route_tests.rs`, `sql_syntax_tests.rs`, and `python/src/shardloom/_query_reports.py`, extracting ~40K LOC with zero public symbol or envelope changes; remaining production-body splits continue incrementally on touch under `E2E-PERF-01`..`06` and `E2E-ARCH-02`).
    - [x] Replaced the remaining internal `Vec<(String, String)>` evidence bags in `shardloom-core` (`execution_resources.rs`, `output.rs`, `security.rs`, `feature_footprint.rs`, `schema.rs`) and `shardloom-exec` (`lib.rs`, `pulseweave.rs`) with typed `serde` structs (`ExecutionResourcesEvidence`, `OutputKeyValueField`, `ExecutionModeSelectionEvidence`, `CrateVersionEntry`, `SchemaMetadataEntry`, `WorkspaceSafeLocalWriteEvidence`, `PulseWeaveEvidence`, and typed `ShardLoomExecutionInlineArtifact`) preserving `evidence_schema_registry.rs` and `typed_envelope_compatibility_lock.rs`.
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [ ] `E2E-PERF-00` land engine-wide cross-cutting wins (global allocator RFC, hot `SeqCst` removal, runtime reuse, lazy JSON, opt-in `sync_all`).
  - Queue identifier only: `E2E-PERF-00` executes cross-cutting runtime wins under canonical `PERF-01` and `PERF-03`, with relevant competitive gates `CG-2`, `CG-5`, `CG-6`, and `CG-8` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [x] Published [RFC 0048](../rfcs/0048-cli-global-allocator-mimalloc.md) and MIT/Apache-2.0 provenance review ([mimalloc review](../dependencies/mimalloc-dependency-review.md)) isolating optional `cli-mimalloc` strictly to `shardloom-cli/src/main.rs` while keeping `unsafe_code = "forbid"` in all library crates, and landed optional non-default `cli-mimalloc` (`mimalloc = "=0.1.52"`, `Cargo.lock` + `python/THIRD_PARTY_LICENSES` intake) plus local `scale_rows=12000` TPC-H/SSB Vortex screen (`cold_process_cli` returned `drop` and `warm_resident_session` reconciled to `blocked` under the hardened OS-resource gate prior to `os.wait4` worker resource capture, keeping `cli-mimalloc` non-default; see [TPC-H/SSB screen](../benchmarks/tpch-ssb-multi-table-suite-2026-11-24.md)); external `100M` ClickBench Full43 allocator screen remains open below.
    - [ ] Execute `E2E-VERIFY-01` paired `100M` ClickBench Full43 `cli-mimalloc` screen once the external dataset is mounted.
    - [x] Replaced the remaining workspace production `Ordering::SeqCst` (`native_local_selection_observation.rs`) with `AcqRel`/`Release`; confirmed `exact_distinct_pairs.rs:493`, `native_numeric_accessor.rs:269`, and `compound_count_partial.rs:525` are `#[cfg(test)]` injectors.
    - [x] Converted `prepared_source_binding::local_preparation_identity_controlled` to reuse thread-local `CurrentThreadRuntime` (and exposed `local_preparation_identity_with_runtime`); remaining production callers (`ingest_runtime.rs:35`, `local_primitives.rs:2622`, `resident_session.rs:688`, `vortex_ingest.rs:14493`) align with `E2E-PERF-01` session reuse.
    - [x] Eliminated redundant parse-back JSON synthesis in `count_where_report` (`local_primitives.rs`), leaving the remaining `16` production `serde_json::json!` sites in `local_primitives.rs` to lazy `explain`/`publication_proof` deferral alongside `E2E-PERF-06` owned-batch envelopes.
    - [x] Keep durable synchronization on for production writes. The only caller of `NativeSinkPlan::with_durable_sync(false)` is the [sink test](../../shardloom-vortex/src/local_primitive_native_sink_tests.rs). The setter is compiled only in tests. Generation-verified commits stay durable.
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] `E2E-PERF-01` preserve file-keyed resident sessions, `LayoutReader` cache, metadata/zone pruning, descriptor de-unpacking, and gated coalesced byte-range I/O (absorbing `E2E-ARCH-03`).
  - Queue identifier only: `E2E-PERF-01` maps to canonical `PERF-01`, `PERF-02`, `PERF-07`, and `PERF-10`, with relevant competitive gates `CG-1`, `CG-2`, `CG-5`, `CG-6`, `CG-7`, `CG-17`, and `CG-20` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [x] Land Slice 1 exact Vortex footer metadata aggregate completion (`shardloom-vortex/src/local_primitive_footer_aggregate*.rs`, PR `#1713`), partitioned multi-file metadata completion (`footer_aggregate::complete_partitioned`, `merge_partition` metadata tracking), and selected file statistics in `local_primitive_native_writer.rs:132`.
    - [x] Keep `reader_generated_encoded_kernel_inputs_from_vortex_chunk` as a test oracle. [Physical storage classification](../../shardloom-vortex/src/native_array_storage.rs) reads the encoding ID of one array without unpacking it. Resident transfer and direct join admission check child storage, support and ownership separately.
    - [x] Eliminate `execution_session.clear()` resets via cross-query `PublicExecutionSession::prepared_sources` + resource-envelope rebind + truthful `footer_opened_this_call`, add persistent `ResidentLayoutSlotPool` + per-slot `LayoutReaderContext::storage_allocator` (`vendor/vortex-layout`, `vendor/vortex-file::has_cached_layout_reader`, `resident_execution_context.rs`, `resident_session.rs`) preserving `LayoutReader` / `ZonedLayout` caches across queries and concurrency stress tests, and preserve `order_conjunction_predicates` + `SortRows` `And` pushdown (`row_idx`) + `AlwaysFalse`/`And` short-circuit (`local_primitives.rs`) + `BinaryOp::Or -> InList` folding (`local_primitive_relational_provider_plan.rs`; `runtime_utilization.rs` stays honest).
    - [x] Expand footer/`ZonedLayout`/pruning coverage (`local_primitive_file_pruning.rs`: `F32`/`F64` with `NaNCount == 0`, `Bool`, `Utf8`, `InList`, constant `NotEq` with `NullCount == 0`, `IsNull`/`IsNotNull`, constant `StringContains`, recursive `And`, `file_stats().is_none()` soundness, partitioned files) and land `resident_segment_prefetch.rs` (`SegmentPrefetchPolicy`, `plan_coalesced_byte_ranges`, `collect_projected_segment_ids`, `BoundedPrefetchSegmentSource`, `PrefetchScanGuard` wired into wide sort late materialization over `SegmentSource` with `ReadWork` accounting; absorbed `E2E-ARCH-03`; 100M mounted-dataset screen deferred to baseline capture).
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] `E2E-PERF-02` unify `ComputePool` vs. `MorselScheduler`, recycle `Q34`/`Q35` scratch tables, close `R10`, and eliminate remaining `Vec<StatValue>` / scalar kernel bottlenecks.
  - Queue identifier only: `E2E-PERF-02` maps to canonical `PERF-03`, `PERF-04`, `PERF-05`, `PERF-10`, and `PERF-INTAKE` `R10`, with relevant competitive gates `CG-2`, `CG-5`, `CG-6`, `CG-8`, `CG-14`, and `CG-15` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [x] Land `ComputePool` targeted wakeups & `OneshotSlot`, `Copy` static row kernels (`SimpleRowKernel`/`CompactRowKernel`), and `O(1)` compensated `add_integer_repeated` (`#1711`).
    - [x] Unify `ComputePool` / `MorselScheduler` / `AggregateChunkJobs` / `IngestRuntime` onto one lazy session-persistent `PulseWeave`-throttled pool (`RuntimeOwner::shared_compute_pool`, `ComputePool::scope_active_worker_limit`, `AggregateChunkJobs::for_operation_with_pool`, `execute_vortex_morsel_scheduler_with_pool`, `IngestRuntime`), keeping per-query `Dedicated` ingest paths `#[cfg(test)]`-only.
    - [x] Recycle `LiveMemoryPool`-bounded `Q34`/`Q35` worker-local scratch buffers (`CountSlotScratchPool`, `count_string_chunk_with_scratch`, `SingleCountWorkers`) and close `PERF-INTAKE` `R10` via rotated `try_lock` Pass 1 / blocking Pass 2 partition routing (`StringCountPartitions::reduce_with_scratch`) while keeping test-only `string_count_owner_scheduling.rs` / `compact_string_state.rs` non-default.
    - [x] Eliminate `Vec<StatValue>` chunk materialization in `RollingWindowRows` (`rolling_window_values_from_primitive`, `rolling_window_values_from_chunk`) and general aggregate fallback loops (`SimpleAggregateStates::update_general_from_accessors`, `GroupedAggregateStates::update_general_fallback_from_accessors`) and vectorize `encoded_numeric_reduction.rs` (typed `ends` slices, 4-lane integer `RunEnd`, and numeric `Dict` multiplicity/ordered reduction under `unsafe_code = "forbid"`).
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] `E2E-PERF-03` close the `1.0×`-core Full43 tail, lift `CountWorkers` schema/nullability/`HAVING` cliffs, and close `PERF-INTAKE` `R2.a`–`R6.c`.
  - Queue identifier only: `E2E-PERF-03` maps to canonical `PERF-04`, `PERF-05`, `PERF-10`, `PERF-12`, and `PERF-INTAKE` (`R2.a`, `R2.b`, `R3.a`, `R3.b`, `R4`, `R6.c`), with relevant competitive gates `CG-2`, `CG-5`, `CG-6`, `CG-15`, and `CG-20` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [x] Admit nullable group keys, nullable struct roots, post-merge `HAVING`, multi-measure aggregates, `4+` keys, `Dict` integer chunks, and footer `DType` physical-policy dispatch inside parallel `CountWorkers` (`GeneralGroupWorkers`, `SingleCountWorkers`, plus `StorageAllocatedSegmentSource` in `DictReader.values` and `ZonedReader` zones; `Q28` `1.03×` -> multi-core).
    - [x] Parallelize scalar/grouped `COUNT(DISTINCT)` and `DistinctRows`/`DropDuplicateRows` (`ScalarDistinctWorkers`, `NumericDistinctPartitions`, `parallel_distinct_rows.rs`), parallel `SortRows` Top-K (`parallel_sort_topk.rs`), unordered `GROUP BY ... LIMIT K` (`Q18`), and zero-reopen late materialization (`opened_files` + `deliver_partitioned`, `Q33` single-pass directory release via `into_retained_candidates` + conservative Pass-2 `InList` pushdown).
    - [x] Offline-verified `PERF-INTAKE` screens retaining `R2.a`/`R2.b`/`R3.a`/`R3.b` and dropping `R4`/`R6.c` (paired 100M `E2E-VERIFY-01`/`02` ship/drop packets await mounted dataset).
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] `E2E-PERF-04` govern Universal Ingest parallelism under one memory controller, eliminate `VarBinView` canonical inflation & `copy_batch` copies, and modernize readers.
  - Queue identifier only: `E2E-PERF-04` maps to canonical `PERF-03`, `PERF-08`, and `PERF-09`, with relevant competitive gates `CG-1`, `CG-3`, `CG-5`, `CG-6`, and `CG-14` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [x] Unclamp `IngestCpuLanes::pipeline` and govern `NumericDataStrategy`, `DictionaryPreservingStrategy`, and bounded concurrent `BoundedIngestLayout` under `LiveMemoryPool` headroom (`ingest_cpu_lanes.rs`, `vortex_ingest_numeric_encoding.rs`, `vortex_ingest_dictionary_preservation.rs`, `ingest_bounded_layout.rs`, `vortex_ingest_column_layout.rs`).
    - [x] Encode `VarBinView` and `VarBin` leaves directly via `vendor/vortex-zstd` without canonical inflation or `compact_buffers`, and admit owned reader buffers zero-copy via `ArrowOwnershipPolicy::ControlledOwnedReader` with aliased/oversized fallback copy (`ingest_arrow_ownership.rs`, `resident_memory_arrow.rs`, `ingest_source.rs`, `demanded.rs`).
    - [x] Reconcile `PERF-08` write-time streaming SHA-256 verification via `publish_vortex_prepared_olap_single_artifact_state_with_receipt` (`vortex_ingest.rs`) and modernize CSV/JSONL/JSON/IPC/Parquet readers with content-driven `FirstBatchProfile` (`universal_format_io/first_batch_profile.rs`), retiring hardcoded ClickBench column-name heuristics.
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] `E2E-PERF-06` complete universal `OwnedVortexResultBatch` sinks, zero-serialization composition, binary Python Arrow IPC worker, and lean hot-path envelopes.
  - Queue identifier only: `E2E-PERF-06` maps to canonical `PERF-02`, `PERF-07`, `PERF-11`, `PERF-12`, and `CLICKBENCH-PRODUCTION-COLUMNAR-RESULT-DATAPLANE-1`, with relevant competitive gates `CG-3`, `CG-4`, `CG-5`, `CG-6`, `CG-20`, `CG-21`, and `CG-23` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [x] Remove `cli_output::emit_timed` and enable Snappy compression in `local_primitive_columnar_compat_sink.rs` (`v1.1.0`).
    - [x] Extended `OwnedVortexResultBatch` direct sinks (`write_to_path`, `write_arrow_ipc_stream`, `into_owned_array_source`, `PreparedVortexCollect::execute_native_result`, streaming `completed_result::write_completed_controlled`), upgraded `PreparedVortexNativeSink` to BtrBlocks + `ZonedStrategy` + `RepartitionStrategy` + stats (preserving `output_payload.rs` `real_vortex_payload=false`), and lifted default/ceiling limits in `local_primitive_columnar_compat_sink.rs` (`DEFAULT_COMPAT_BATCH_ROWS=8192`, `MAX_COMPAT_BATCH_ROWS=65_536`, `CompatibilityLimits::default()` 1M rows / 1 GiB).
    - [x] Wired `OwnedArraySource` per-split zone-map pruning and relational routing (`ScanSource::OwnedArray` / `VortexRelationalPreparation::register_owned_array_source`), added length-prefixed binary `arrow_ipc` worker framing (`rows_ipc` / `batch_ipc`, `with_arrow_ipc_batch_inputs`, lazy-`pyarrow` `ResultBatchIterator(..., wire_format="arrow_ipc")`) alongside backward-compatible JSON framing, and eliminated per-field `.to_ascii_lowercase()` / `format!` allocations and O(N) scans in `typed_envelope.rs` (`FieldIndex`, `needs_inline_artifact_pass` `hot_runtime` fast path) and `cli_output.rs` (`fill_unobserved_fields`).
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] `E2E-ARCH-02` approve via RFC and integrate one Apache-2.0 pure-AST SQL parser crate ahead of relational convergence, retiring handwritten SQL splitters.
  - Queue identifier only: `E2E-ARCH-02` maps to `RFC 0011`, `RFC 0021`, `RFC 0022`, `PERF-02`, and `PERF-10`, positioned right ahead of `E2E-PERF-05A`/`05B`/`05C`, with relevant competitive gates `CG-2`, `CG-5`, `CG-16`, `CG-20`, and `CG-21` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [x] Author and approve a parser RFC (`docs/rfcs/0049-pure-ast-sql-parser-and-plan-binder.md`, `docs/dependencies/sqlparser-dependency-review.md`, `docs/architecture/rfc-phase-traceability.md`, `python/THIRD_PARTY_LICENSES`) and Apache-2.0 provenance audit (`Cargo.lock` verified `sqlparser = "=0.64.0"` + `log` only, isolated in `shardloom-plan`, zero DataFusion/DuckDB/Spark/Polars/Velox crates) for one pure-syntax SQL AST parser crate.
    - [x] Implement one canonical `SQL AST -> shardloom-plan` logical and expression binder (`shardloom_plan::sql_binder` with `ShardLoomSqlDialect`, `RFC 0012` deterministic diagnostics, `BoundSqlPlan::to_native_plan_document`, `inspect_sql_json`) and retire handwritten splitters across `sql_syntax.rs`, `sql_relation_scopes.rs`, `sql_native_parameters.rs`, `public_workflow_route.rs`, `sql_local_source_runtime.rs`, `shardloom-python` (`_native.inspect_sql_json`), and `python/src/shardloom/_sql_ast.py` / `query.py`.
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] `E2E-PERF-05A` wire canonical `shardloom-plan` execution, compiled columnar expression evaluation, `vortex_middle` pushdown, and full SQL/`LazyFrame` native hash-join convergence.
  - Queue identifier only: `E2E-PERF-05A` splits the first relational convergence slice under canonical `PERF-02` and `PERF-10`, with relevant competitive gates `CG-2`, `CG-5`, `CG-6`, `CG-16`, `CG-20`, and `CG-21` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [x] Foundational native columnar joins landed in `NATIVE-JOIN-PRESSURE`.
    - [x] Wired `E2E-ARCH-02`'s canonical `shardloom_plan::sql_binder` into live SQL relational preparation (`shardloom-cli/src/sql_canonical_plan_lowering.rs`, `sql_native_relational.rs`, `sql_native_relation_declaration.rs`) with flat N-way SQL hash-join convergence (`INNER`, `LEFT`, `RIGHT`, `FULL`, `LEFT SEMI`, `LEFT ANTI`, `CROSS`, CTEs, subqueries, `GROUP BY`/`HAVING`, `DISTINCT`, hidden-key `ORDER BY`, `LIMIT`/`OFFSET`, `:param`), compiled columnar chunk/batch expression evaluators (`shardloom-core/src/expression_batch.rs`, `native_relational_expression_chunk.rs`, `native_relational_predicate_block.rs`), pushed conservative post-join `AND` conjuncts and direct text projected decoding (`local_primitive_relational_transform.rs`, `sql_local_source_runtime/direct_text.rs`), and pushed build-side min/max + `InList` + 3-bit Bloom runtime filters with empty-build short-circuit (`native_relational_probe_filter.rs`, `local_primitive_prepared_relational.rs`, `local_primitive_relational_scan.rs`) across Vortex, Parquet, and `OwnedArraySource` probe scans.
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] `E2E-PERF-05B` converge native partitioned analytic windows, set operations, CTEs, and decorrelated subqueries onto AST-bound native execution.
  - Queue identifier only: `E2E-PERF-05B` splits the second relational convergence slice under canonical `PERF-02` and `PERF-10`, with relevant competitive gates `CG-2`, `CG-5`, `CG-6`, `CG-16`, `CG-20`, and `CG-21` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [x] Foundational native windows, subqueries, and set ops landed (`NATIVE-WINDOW-PRESSURE`, `NATIVE-SCALAR-SUBQUERIES`, `NATIVE-STREAM-SETS`).
    - [x] Converge arbitrary AST-bound windows, uncapped set operations, reusable materialized CTEs (`Plan::Materialized` retained-relation replay with `AS NOT MATERIALIZED` override, `OwnedArraySource` zone-map scan pruning on non-spilled resident CTEs, and native spill replay preservation), and decorrelated semi/anti/scalar subqueries onto native `shardloom-vortex` execution, retiring `sql_local_source_runtime.rs` `MAX_LIMIT_ROWS = 10_000` (`line 103`) row-map fallback paths.
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] `E2E-PERF-05C` broaden and optimize high-throughput native Vortex query spill (`16K–64K` blocks, higher merge fan-in, streaming digests).
  - Queue identifier only: `E2E-PERF-05C` splits the spill modernization slice under canonical `PERF-06` and `PERF-10`, with relevant competitive gates `CG-2`, `CG-5`, `CG-6`, and `CG-14` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [x] Bound [sort geometry](../../shardloom-vortex/src/local_primitive_sort_spill.rs) by the merge grant, up to 65,536 rows per block and 32 readers. Smaller grants can select blocks down to 1,024 rows and two readers. The [run writer](../../shardloom-vortex/src/local_primitive_query_run_writer.rs) records SHA-256 for the first 4 KiB and last 64 KiB of successfully written data. The [run store](../../shardloom-vortex/src/local_primitive_query_run_store.rs) validates the held generation and those ranges on reopen. This gives bounded verification without claiming a whole-file digest.
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] `E2E-VERIFY-03` implement multi-table TPC-H and Star Schema Benchmark (SSB) oracle and cold/warm benchmark suites.
  - Queue identifier only: `E2E-VERIFY-03` executes the multi-table benchmark and differential verification portion of `PERF-01`/`PERF-12`/`CG-5`/`CG-6` right after `E2E-PERF-05A`/`05B`/`05C`, under `docs/architecture/local-development-storage.md` non-synced storage guards (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Execution checklist:
    - [x] Add reproducible multi-table TPC-H (`8` tables, `8` queries) and SSB (`5` tables, `6` queries) generator, dual independent offline oracles (`python_reference` + `sqlite3_sql`), and paired `cold_process_cli` / `warm_resident_session` suites (`scripts/tpch_ssb_workloads.py`, `scripts/run_tpch_ssb_suite.py`, `scripts/test_tpch_ssb_suite.py`) under non-synced local storage guards, verifying `14/14` exact parity across Parquet and Vortex (`scale_rows=12000`; see [TPC-H/SSB report](../benchmarks/tpch-ssb-multi-table-suite-2026-11-24.md)).
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [ ] `E2E-PGO-01` execute post-unification `PERF-13` PGO training corpus, hot-symbol coverage gate, and paired ship/drop promotion screen.
  - Queue identifier only: `E2E-PGO-01` places `PERF-13` PGO evaluation strictly after unified hot kernels (`E2E-PERF-01`–`06` and `E2E-VERIFY-03`), with relevant competitive gates `CG-5` and `CG-6` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `v1_candidate_pending_feasibility`.
  - Execution checklist:
    - [x] Upgraded `scripts/pgo_local_experiment.py` with non-ClickBench `multi-family` training corpus (`seed=19991231`), `llvm-profdata show --topn=250` hot-symbol coverage gate (`100,738` functions, `48` `shardloom_vortex` / `34` `shardloom_runtime` hot symbols), and executed held-out ThinLTO `control` vs `profile-use` local screen (`scale_rows=12000` TPC-H/SSB Vortex: `cold_process_cli` returned `retain` under `binary_complete_cohort` [`-4.68%` engine time, OS resources within bounds] and `drop` under preserved `perf01_thresholds` on Q1 `+27.74% > 5%`, while `warm_resident_session` [`-5.37%` engine time] reconciled to `blocked` under the hardened OS-resource gate prior to `os.wait4` `worker_resource_usage` capture; `38/38` `rows=8192` operator cells passed; `default_release_profile_changed=false`; see [PGO screen](../benchmarks/pgo-post-unification-screen-2026-11-24.md)).
    - [ ] Execute paired `profile-use` Full43 cold/warm and `100M` ingest ship/drop screens against portable ThinLTO once external `100M` datasets are mounted.
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] `E2E-PYO3-01` optional `PyO3` Arrow PyCapsule in-process Python bindings and `abi3` wheel matrix (`v1.1.0` shipped baseline).
  - Queue identifier only: `E2E-PYO3-01` records that `shardloom-python` (`PyO3 =0.29.3`, `abi3-py310`), `capsules.rs` (`__arrow_c_stream__`), GIL-released `NativeSession`, `unsafe_code = "forbid"` across core crates, zero-dependency `python/pyproject.toml`, and 3-platform CI wheel acceptance shipped on `v1.1.0` (`CG-1` through `CG-23` remain visible and open); adds no new canonical phase ID.
  - V1 scope classification: `required_for_v1`.
  - Claim boundary: `claim_gate_status=not_claim_grade`.
  - Fallback boundary: `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] **Version 1.4.0 source milestone**
  - Scope covers local resource selection, native input inspection, Arrow IPC
    snapshots, shared source demand and reusable join state since `v1.3.0`.
    The [release notes](../release/v1.4.0-release-notes.md) describe the limits.
  - [Local acceptance](../release/evidence/v1.4.0-source-milestone-2026-12-24/acceptance.json)
    covers the workspace, CLI and packages. [Publication verification](../release/v1.4.0-publication-verification.md)
    records the GitHub, TestPyPI, PyPI and Homebrew installs and checks.
  - Existing CG-1 through CG-23 obligations remain in force. No new performance
    or production claims. `claim_gate_status=not_claim_grade`,
    `fallback_attempted=false` and `external_engine_invoked=false`.

- [x] **Version 1.3.0 source milestone**
  Status: Complete — source milestone (`9c6b6f55e727a92f86490dd143f92f9425745c6e`), GitHub `v1.3.0` pre-release assets, TestPyPI, PyPI, and `depsilon/homebrew-tap` packages published and verified ([publication verification](../release/v1.3.0-publication-verification.md)).
  This source milestone PR does not itself publish packages.
  Execution checklist:
  - [x] Reconcile accepted scope, version sources and release evidence.
  - [x] Complete the separately governed package/channel readiness checks.

### Current decision notes

The November 17 [shared incorporation decision](native-shared-capability-incorporation-2026-11-17.md)
places that item first after the deep-traversal PR checkpoint, ahead of the
unfinished item 20 remainder. The later November 17 reprioritization stops
expansion of active deep traversal and moves its remaining acceptance after
Foundry integration; it does not mark item 19 complete. Absorbed item 20/F
obligations execute within the incorporation plan; all unabsorbed item 20
capability, workflow, performance and acceptance work follows it. Remaining
items keep their relative order. This extends item 20/F and
the existing source-to-delivery owners, preserves completed item 23, and makes
the later Chrysalis/Resonance designs consume the shared contracts. Historical
sequence notes below do not override the Current execution checklist.

The resident-join/copy change is merged in PR #1694 and the
[dense integer join directory](../benchmarks/native-dense-integer-joins-2026-11-16.md)
in PR #1695; all 54 exact-main checks pass for each. Scoped resident-join cleanup
is complete. Dense joins pass all 630 requests, with engine time
102.926667930 → 94.178862655 seconds.

Keep required correctness and CI checks and original observations while reducing
optional packaging/report ceremony. New performance work needs credible material
removable work in saved evidence. Prioritize input/intermediate volume, repeated
scans/builds, sorting and spill only when actual exposure and cost justify it.
Do not add speculative accessor/bookkeeping tuning. There is no fixed numeric
material threshold, no requirement to drop useful retained work merely because
its measured gain is small, and no change to frozen decisions. Duplicate
multiplicity reduction remains separately proved scope, not a prerequisite
before the required feature sequence. Chrysalis and Resonance remain item-20
shared-source extensions, not new phase IDs or claims of existing capability.

The latest November 16 [queue disposition](native-optimization-pruning-2026-11-16.md)
removes the remaining blanket Vortex demand/encoding campaign, earlier join
source pruning (D), further scan/build reuse (13), full-sort experimentation (J)
and spill-performance investigations (11/12). None currently demonstrates
material removable work or a separate necessary feature. These are removed
from the active queue, not waiting prerequisites before rich-data acceptance.
Retain supported-path correctness/resources and original experiment decisions.
Reopen only for concrete new workload evidence or a named required capability.

The separately requested [one Polars pass](../benchmarks/polars-propagation-once-2026-11-16.md)
on the exact 11,579 historical propagation requests is complete: 11,489 pass
and 90 retain a constant-projection benchmark-adapter mismatch. No query is
retried and no new native pass is added. The passing-subset collect timing is
available with explicit clock, input-format and memory-observation boundaries;
there is no accepted complete-set competitive total. Reuse the saved evidence
while selecting material work, preserving the original historical native gate
failure and the impact-relevant cohort policy.

The November 13 coverage records below preserve delivered work and historical
contracts. The November 16 sequence and pruning decision supersede their former
blanket completion obligation. Historical A–N/recommendation labels do not
authorize additional experiments. Reuse compatible saved evidence.

- **November 13 optimization coverage — umbrella retired November 16.** The
  earlier request sought complete optimization coverage across the supported engine. The
  [coverage contract](native-optimization-coverage-2026-11-13.md) starts with
  mechanism/opportunity inventory and equivalent-pipeline integration gaps,
  then closes verified omissions through existing item-20/RFC-0044 owners.
  Planning-only features, missing evidence and unimplemented mechanisms remain
  uncovered. Preserve existing semantic/resource gates, rejected candidates and
  the invalid direct COUNT baseline. PR #1683 merged as `72680743a34a5db9`.
  The first six integration fixes at `9f4580c72` pass the original 10,000-case
  corpus and the separately requested 347-case cohort; the
  [source-bound observations](../benchmarks/native-optimization-coverage-2026-11-13.md)
  do not establish complete optimization coverage. Shared Sort demand is
  retained at `cac86e8b0`: 606 complete cases, with 98 newly narrowed inputs.
  Cardinality and unary demand are retained at `c79f27a82`: 213 complete cases,
  with 96 newly narrowed inputs. These disjoint, separately measured cohorts
  close all 194 excessive-column observations in the Parquet/IPC dependency
  audit; they are not a new full-corpus observation. The
  [mechanism inventory](native-optimization-inventory-2026-11-13.md) records
  existing owners, exact test evidence and remaining unknowns. The new scope
  removes blanket Vortex demand/encoding and per-opportunity completion work;
  this does not claim those unknowns are covered. The bounded-sort audit reproduces skipped
  hidden/outside-prefix payload validation in the file shortcut; its admission
  correction is now covered by a source-bound 388-case cohort at
  `4d5fa4a46268380a634e78f057abba087f4042f5`. It removes all 21 prior file-Sort
  shortcuts while retaining all 36 other file-kernel cases. The candidate's
  337.804658081 engine seconds correct omitted mandatory validation; separate
  historical groups are not combined and do not establish speedup or optimized
  Vortex demand. Answers, schemas, certificates and clocks pass independent
  replay, with native-pipeline/no-fallback and resource checks. The
  [portable evidence packet](../benchmarks/evidence/native-sort-payload-validation-2026-11-13/README.md)
  preserves the source-bound validation. Item 19, item 20, RFC 0044 and CG-1
  through CG-23 remain open.
  The bounded implementation dispositions are retained:
  - [x] Integrate the November 15 [propagation follow-on](native-optimization-propagation-2026-11-15.md):
    dictionary selection, grouped COUNT through pure projections and the bounded
    matcher lifetime are retained under the useful-behavior instruction. Further
    ordered-spill, physical-reader and blanket scale/encoding investigations are
    removed by the November 16 scope decision.
    The completed 11,579-request comparison preserves its original not-admitted
    decision: all answers pass, but 60 selected-dictionary work witnesses fail
    and both complete engine totals increase. The maintainer separately permits
    retaining useful behavior and requests the bounded selection fix, a cohesive
    PR when verified, then continued development. Future investigation cohorts
    are impact-relevant, not default repeats of that population. The bounded
    selection gap now closes with all 60 previously missing witnesses, final
    source/installed checks and [portable replay](../benchmarks/native-optimization-propagation-2026-11-15.md).
    Its focused 2,190-request performance gate still drops (99.601052609 to
    100.161598045 engine seconds); useful-behavior integration is a separate
    judgment under the maintainer's instruction, not a speedup. The subsequent
    [54-request resident attribution and 403-request variable-copy comparison](native-resident-join-attribution-2026-11-16.md)
    pass local and relocated portable verification at `ffe0d077a`. The complete
    engine total decreases 60.778284678 → 60.597904154 seconds, with all 186
    individual regressions retained; this approximately 0.3% result is small.
    PR #1694 is merged; all 54 exact-main jobs pass and scoped cleanup is complete.
    Dense integer lookup is merged in #1695; the subsequent direct join-aggregate
    unit is locally retained with the limits recorded above. Future work
    must meet the material-potential priority. The older join-family total remains
    complete-query time. The former broader coverage queue is retired.
  - [x] Retain the [shared Sort prefix connection](native-sort-prefix-validation-2026-11-13.md)
    at `788a8925e`: complete validation, default/native/package checks, all 388
    answers and unchanged pipeline counts pass; the same-baseline engine total
    decreases from 337.804658081 to 327.589944482 seconds. Portable replay and
    all 26 negative/refusal controls pass; this does not establish broader coverage.
  - [x] Complete the bounded Vortex scan reporting/decision unit: executed
    logical contracts, completed positional reads and admitted whole-file
    projection pruning. Missing physical per-column/decode counts and complete
    per-opportunity coverage are recorded limitations, no longer an active campaign.
  - [x] Connect eligible direct-source COUNT and file-backed cyclic semi-join
    opportunities through shared owners and versioned complete evidence.
    The complete COUNT subgroup is slower; no independent COUNT speedup is
    admitted by the coherent unit's gain.
  - [x] Implement the first native runtime-filter, skew and cross-query reuse
    owners under their existing RFC contracts: post-key-validation membership
    filters, stable heavy-duplicate ranges and held-generation immutable segment
    retention. Further source-filter pushdown and join-build/result reuse are removed
    from the active queue under the November 16 decision.
  - [x] Validate these connected owners with complete multi-window,
    correlated-membership, melt/pivot, seeded-sampling and rich expression
    compositions across the public surfaces. The
    [November 14 activation acceptance](../benchmarks/native-optimization-activation-2026-11-14.md)
    at `f414d9dd3` passes default/native/installed checks, every result in the
    7,498-case comparison and five two-call lifecycles, complete portable replay
    and all fifty corruption/refusal controls. Fresh-session engine time falls
    from 1267.114826002 to 1263.682737384 seconds; the complete lifecycle total
    also falls. All 5,189 individual regressions and slower subgroups remain
    recorded. This advances the accepted baseline for the next unit without
    establishing complete optimization coverage.

- **November 13 metadata and encoded-consumer investigation record.** The
  November 16 material-potential and queue-pruning decisions govern any further
  candidate; the historical program is not a blanket completion requirement.
  The maintainer's supplied
  research is incorporated as major investigation and implementation work in the
  [follow-on contract](native-metadata-encoded-consumer-investigations-2026-11-13.md).
  Recheck actual source/provider activation, develop the missing shared engine
  connections, and retain changes only after their semantic, resource, ownership,
  no-fallback and complete-operation evidence passes. Reading the research or
  adding counters alone does not complete an item. Existing item-20 owners and
  item-19 spatial obligations remain canonical; these are not new phase IDs.
  Follow the [dependency order](native-metadata-encoded-consumer-investigations-2026-11-13.md#sequence-and-deliverables)
  below. Each experiment retains its own decision; shared preparation does not
  combine independent speed claims. The accepted November 14 activation source
  now satisfies this queue's baseline prerequisite. The
  [per-measure experiment is complete and dropped](native-metadata-measure-completion-2026-11-14.md):
  complete results passed, but requested reads did not decrease and the 637-case
  fresh engine total increased. Its source was restored before the distinct
  [regional experiment](native-regional-aggregates-2026-11-14.md), now retained
  locally at `c9baefd00`: all 987 declarations per runtime, 40 lifecycle
  operations, ten strict read witnesses and portable replay pass. Fresh engine
  time decreases from 14.828472105 to 13.836163897 seconds, with all 429
  individual regressions preserved; the separate lifecycle total also decreases.
  The separate [constant-key experiment](native-constant-key-aggregates-2026-11-14.md)
  is complete and dropped: all 5,014 declarations per runtime, exact coverage,
  ten read witnesses and separate lifecycles pass, but the complete fresh engine
  total increases from 556.592642154 to 564.033758513 seconds. Its source and
  portable evidence remain preserved; the accepted scalar-regional code is
  restored. The subsequent [dictionary-domain N experiment](native-dictionary-domain-2026-11-14.md)
  is retained locally at `263f052ce`: all 5,530 declarations per runtime,
  80 lifecycle operations, 210 work witnesses and portable checks pass. The
  complete fresh engine total decreases from 676.301549673 to 668.884468618
  seconds, with every regression and harness-recovery observation preserved;
  separate lifecycle engine time also decreases. The subsequent
  [source-domain C unit](native-source-domain-facts-2026-11-14.md) is retained
  locally at `76f3c90c3`: all 2,786 declarations per runtime, 240 total lifecycle
  operations, 620 finite-source admission requirements, 150 encoded-dispatch
  witnesses and portable checks pass. Complete fresh engine time decreases
  from 34.706028110 to 33.876871033 seconds, with all 1,497 individual regressions
  preserved; the separate lifecycle total also decreases. The
  [pinned Bloom admission review](native-bloom-admission-2026-11-14.md) declines
  the existing unversioned provider before performance: all 28 native admission
  checks, four signed-zero counterexamples and portable verification are retained.
  The [necessary text-signature experiment](native-text-signatures-2026-11-14.md)
  has a complete drop disposition: all 9,040 declarations per runtime, 1,080
  lifecycle operations, 840 logical exclusion witnesses and portable checks
  pass, but complete fresh engine time rises from 682.167470629 to
  692.796513379 seconds. The accepted source is restored. The
  [survivor admission screen](native-survivor-admission-2026-11-15.md) declines
  unconditional callback batching before performance: eight complete requests,
  preparation/ownership witnesses, semantic counterexamples and portable replay
  pass. The existing batch contract remains in force for FSST. Broader I,
  the predicate-summary parent
  and broader constant-key support remain open.
  - Historical exposure preparation: B/C/N/I retain their exact accepted owners
    and evidence. The blanket missing-encoding/selectivity campaign is removed
    November 16; required feature tests remain attached to their own work unit.
  - [ ] Complete individually proved aggregate measures from metadata, then
    exact regional partials and constant-group-key completion through the same
    state/finalizer. Keep each semantic admission distinct; missing region
    coverage proof must not block a separately complete per-measure result.
    The November 14 per-measure experiment has a complete drop disposition,
    and exact scalar regional partials have a complete local retain disposition.
    The fixed constant-key candidate has a complete drop disposition with
    semantic and read-avoidance proof. Wider constant-key support remains open;
    this parent stays open and does not request a repeat of the rejected experiment.
  - [x] Extend existing N with dictionary-domain text transforms retained into
    filter/group/distinct consumers and compatible shared outputs. The
    [finite November 14 unit](native-dictionary-domain-2026-11-14.md) is retained
    with complete comparison, lifecycle, ownership and portable evidence.
  - [x] Extend C with only the exact source/domain facts required by the named
    ALP/FastLanes predicate consumer. Reuse compatible aggregate proofs; preserve
    typed comparison and failure semantics without a speculative fact framework.
    The [finite November 14 unit](native-source-domain-facts-2026-11-14.md) is
    retained with complete comparison, lifecycle, ownership and portable proof.
  - [ ] Evaluate predicate-specific zone evidence: the existing unversioned
    native Bloom provider has a complete finite admission decline before performance.
    The finite necessary text-signature candidate has a complete drop
    disposition with logical-exclusion, separate read/construction and portable
    evidence preserved. This parent remains open; spatial summaries follow
    the exact spatial execution contract below.
  - [ ] Extend existing I with separately observed pruning/read/consumer units
    and survivor-driven batching. Settle its retained or declined batch/lifetime
    contract before tuning per-batch FSST matcher lifetime or codec choices.
    The finite unconditional-adapter screen is complete and declined with
    portable evidence; the existing batch contract is retained. Broader
    attribution and a separately admitted narrow route remain open.
  - [x] Investigate the conservative FSST candidate prefilter on the accepted
    consumer path. The [finite November 15 unit](native-fsst-consumer-2026-11-15.md)
    is retained with complete fresh/lifecycle comparison, untimed dispatch,
    source/package checks and portable proof; all regressions remain explicit.
    PR #1692's active-slice correction has separate source-bound correctness
    checks; the original measured runtime and its observations remain unchanged.
  - [ ] Separately evaluate bounded [exact-table FSST matcher lifetime](native-fsst-matcher-lifetime-2026-11-15.md) on the
    accepted prefilter/consumer path, with charged identities/allocations,
    selective/dense and hardware controls and its own complete decision.
    The finite implementation/portable proof is complete within the propagation
    bundle and retained under the separate useful-behavior instruction; the
    combined performance gate remains not admitted. No independent matcher
    speedup or broader hardware acceptance is established.
  - [ ] Advance item-19 spatial execution through native coordinate/offset
    arrays, conservative bounds and exact surviving-candidate kernels, then
    evaluate optional persisted spatial summaries. Required spatial support does
    not depend on a successful FSST, codec or CPU-fusion optimization.
    The [finite 2D spatial delivery](native-spatial-values-2026-11-16.md) passes
    local runtime, resource/lifecycle and installed-package acceptance.
    Persisted summaries and spatial indexes are separate, unadmitted work.
  - [ ] Assess codec/consumer choices with the accepted consumer and batch
    contracts. Investigate distinct bounded CPU expression fusion last, only
    after attributing work left by the accepted upstream reductions and preserving
    the prior dropped candidate.
  Preserve all prior FSST, text-zoning, fusion and layout observations. Extend
  the fixed 10k with versioned encoding/metadata/selectivity controls where it
  lacks exposure. No speculative codec default, duplicate N/I/spatial queue,
  broad unmeasured rewrite, new fallback engine or competitive claim is admitted.

- **Item 20 shared-pipeline and operator-state investigation record — November 10–11.**
  The November 16 sequence owns active work. Reconcile delivered outcomes into
  B/C/I/N without duplicate implementation. D/J/11/12/13 are explicitly removed
  below; accepted post-validation membership and immutable segment reuse remain.
  Other historical hypotheses require a concrete material opportunity or named
  required feature before activation. Preserve original acceptance records.
  - Scope: `v1_candidate_pending_feasibility`; the
    [shared execution contract](native-shared-pipeline-investigations-2026-11-10.md)
    records the initial seven research candidates in existing RFC 0044 owners.
    The later November 10 maintainer addition below preserves that program and
    changes the immediate order: complete the
    [dictionary repair's hosted integration](native-dictionary-execution-repair-2026-11-10.md)
    following the current-runtime observation (dictionary PR #1677, Variant and
    UUID hosted checks now pass), investigate recommendations 8 and 9 independently, then evaluate
    recommendation 10 under its separate resource objective. The November 11
    [structural-work intake](native-structural-work-investigations-2026-11-11.md)
    adds H–N. The complete 10,000-declaration exposure audit for H/I/J is recorded;
    physical activation and removable-work attribution remain prerequisites to
    their independent experiments. A is closed; B's original invalid baseline
    remains preserved, while its corrected bounded connection is retained in
    the November 14 activation unit without an independent COUNT speedup claim.
    H/I retain historical structural contracts subject to the current material
    opportunity rule; J is removed. K/L retain separate semantic gates, M remains
    topology research and N is dictionary-activation-gated. Select later extensions from
    demonstrated exposure and value; keep managed-object growth separate. Required useful
    spatial support and resource-admitted deep traversal remain in item 19.
  - Execution checklist:
    - [x] Implement the November 12 requested
      [single native pipeline](native-pipeline-consolidation-2026-11-12.md)
      before further performance investigations. The frozen
      [original 10,000-case observation](../benchmarks/native-pipeline-consolidation-2026-11-12.md)
      passes every complete result. The November 13 correction admits minute
      EXTRACT/DATE_TRUNC SQL through the shared compiler with separate tests;
      it postdates that measured runtime. Hosted PR integration remains separate,
      and item 19, item 20 and CG-1 through CG-23 remain open.
    - [x] Complete hosted integration of the dictionary callback repair. PR #1677
      merged as `037b6801320aa0bfe939ba10aed9304198b77a5a`; all 58 PR and 55
      exact-main checks passed, review was clear and verified retirement/replay
      completed. Its separate frozen 517-case cohort passes. Preserve the failed
      original 10,000-case observation and its 96 failures.
    - [x] Audit frozen declarations for H/I/J: no scalar-correlated COUNT;
      1,046 filtered-expression aggregate requests, 580 join chains and 68
      single fixed-width sorts without an immediate LIMIT parent. Preserve
      all matching IDs and counter gaps in the [exposure record](native-structural-work-investigations-2026-11-11.md#frozen-declaration-exposure-audit).
      These are syntactic candidates, not measured activation or cost.
    - Historical hypothesis inventory: preserve the original fifteen candidates,
      H–N additions and accepted/rejected observations. The November 16 disposition
      removes further spill, repeated-build and blanket encoding exposure work;
      no inventory-completion prerequisite blocks the required capability queue.
    - [x] 8: evaluate one compact metadata layout for the shared native hash
      index through complete joins, grouping and membership requests. The
      [fixed candidate is retained and integrated](native-shared-index-metadata-2026-11-10.md):
      all 2,452 cases pass; engine sum 320.508980218 → 319.977114074 seconds.
      The baseline explicitly reuses 433 repair observations and measures 2,019
      missing cases. All family regressions and the 320-byte tiny-owner cost
      remain recorded. PR #1678 merged as `a640475ae66bc36cefcae42088dc23da6776e8ed`;
      all 58 PR and 55 exact-main checks passed with review clear. Verified
      retirement and post-retirement replays completed.
    - [x] 9: evaluate compatible SUM/AVG/COUNT and variance/standard-deviation
      window traversal and state sharing independently of recommendation 8.
      The [fixed resident candidate is retained and integrated](native-shared-window-state-2026-11-11.md):
      all 1,212 cases pass; engine sum 340.599417211 → 299.797880547 seconds.
      The baseline reuses 188 exact index observations and measures 1,024 missing
      cases; 436 versioned multi-output requests have independent references.
      Default/native tests, diagnostic work and fresh release provenance pass.
      PR #1679 merged as `591fdb42f6ffcd5e9003b4a5c130324d7a34a62c` after all
      58 PR checks passed; all 55 exact-main checks, clear review, verified
      retirement and post-retirement replay completed.
    - [x] 10: complete the first bounded moving COUNT DISTINCT investigation.
      The [fixed candidate is dropped](native-rolling-distinct-2026-11-11.md):
      all 1,090 cases pass, but complete engine time rises from 310.690303040
      to 311.414365730 seconds. Its auxiliary allocated-storage bound passes
      216 cases; that does not override the throughput gate. Accepted runtime,
      tests and CI policy are restored exactly. Portable replay and all 23
      corruption controls pass. PR #1680 merged as
      `e10fc31e4ada819038711dd3a4658c3ad10a91f0`; all 58 PR and 55 exact-main
      checks passed with review clear. Verified retirement and post-retirement
      replay completed; no candidate implementation ships.
    - [x] A: evaluate unique-dimension inner/left mappings through two joins and
      top-k with real wide output. The [fixed candidate is dropped](native-join-payload-mapping-2026-11-12.md):
      all 940 cases pass, but complete engine time rises from 653.057359901 to
      739.927898219 seconds. Runtime/tests/ignored registration are restored;
      the independently verified CI cleanup correction remains. Complete
      portable replay and all 30 corruption controls pass. PR #1681 merged as
      `3a0608b12e40435fab1adc4afefbaa4173932737`; all 58 PR and 55 exact-main
      checks passed with review clear. Verified retirement and post-retirement
      replay completed. The compatible-window runtime remains accepted.
    - [x] B: connect one capability-admitted bounded direct grouped/count source
      bridge through the existing shared aggregate owner. The
      [November 12 checkpoint](native-direct-count-bridge-2026-11-12.md) retains
      its invalid baseline: 2,483 passing results and 60 harness/declaration
      mismatches among 2,543 cases, with no candidate execution at that time.
      The later versioned transport/schema corrections and complete comparison
      retain the connection within the
      [November 14 activation unit](../benchmarks/native-optimization-activation-2026-11-14.md).
      Its complete COUNT subgroup regresses from 282.761846730 to 284.152322404
      engine seconds; no independent COUNT speedup is accepted. Broader source
      capabilities and H/I/J keep their own contracts and execution order.
    - [ ] C: attribute and remove one demonstrated repeated key/order/structural
      fact reconstruction using existing native owners and compatible domains.
    - Removed November 16 — D: earlier source pruning lacks attributable
      removable-work evidence; existing post-validation filtering remains.
    - [ ] E: prove selected-domain expression sharing/query-vector invariant
      reuse, then exact scoring into bounded ranking with separate vector cases.
    - [ ] F: attribute one pipeline imbalance and compare finite PulseWeave
      feedback choices with sampling-overhead and small-query controls.
      Incorporated into the November 17
      [shared capability contract](native-shared-capability-incorporation-2026-11-17.md);
      this is the same investigation, not a parallel queue or an applied-control claim.
    - [ ] G: verify managed-object insertion/capture costs and compare credited
      amortized metadata growth with deduplication, publication and cleanup proof.
    - Historical H/I/J exposure audit is preserved. J's full-sort experiment
      is removed November 16; H/I need a new concrete material opportunity before
      further exposure work or candidate code.
    - [ ] H: prove one same-snapshot, nonnullable fixed-width scalar COUNT
      rewrite into an existing native summary/window plus exact row attachment.
      Preserve inner population, outer demand, errors, multiplicity and order.
    - [ ] I: prove survivor-based downstream batching at one filter/join
      boundary, charging pinned backing bytes and requiring fewer actual
      consumer preparations; include dense/wide/tiny and finite-demand controls.
      The [November 15 screen](native-survivor-admission-2026-11-15.md) declines
      unconditional callback buffering before performance and preserves the
      existing batch contract. This broader item remains open.
    - Removed November 16 — J: normalized fixed-width keys/full-sort replacement
      lacks material benefit evidence. Accepted ordering/Top-K and validation remain.
    - [ ] K: evaluate physical Variant path extraction and shared prefixes
      under exact raw/typed conversion and complete selected-value validation;
      compare 1/4/16 paths, large unused subtrees and raw/shredded controls.
    - [ ] L: prove successful demand satisfaction versus owed completion for
      one pure validated native-memory route; preserve late errors, observations,
      effects, retained/recursive completion and truthful consumption evidence.
    - [ ] M: conditionally compare two legal native three-way inner-join plans
      over exact heavy/light key regions; require fewer candidate combinations,
      with all degree/split/build/reconciliation costs and uniform controls.
    - [x] N: establish active dictionary exposure, then evaluate eligible
      text transforms over values retained into group/filter consumers; preserve
      merged-value equality, cross-dictionary identity and the detached-code repair.
      The [bounded November 14 extension](native-dictionary-domain-2026-11-14.md)
      is retained locally; this closes the same finite N unit listed above.
    - Removed November 16 — 11/12: no material workload spill exposure supports
      new aggregate-state, directory or probe-grouping experiments. Supported
      spill correctness, bounded memory and cleanup remain required.
    - Removed November 16 — 13: no attributed repeated-build cost supports the
      proposed join-build reuse. Existing immutable segment reuse remains.
    - Removed November 16 — 14: the selected-RunEnd cursor and wider encoded
      retention experiment have no measured material exposure. Current supported
      encoded execution and required type/format correctness remain.
    - [ ] 15: attach an executable grouped-COUNT incremental workflow to the
      existing logical incremental/runtime queue, with a distinct workflow benchmark.
    - [ ] Measure interactions only after individual acceptance; do not add
      isolated savings or combine rolling DISTINCT and window sharing into one claim.
    - [ ] Record every retain/drop outcome, required runtime/public/hosted checks
      and artifact retirement; move completed details into the existing ledger.
  - ShardLoom technique review: extend Vortex-native array/selection/source,
    join/table/batch/ranking and aggregate owners. Use metadata-first demand,
    Capillary admission, PulseWeave feedback and hard credited lifetimes; do not
    introduce another execution family per source or user surface. Preserve route
    timing/evidence tiers and both no-fallback certificate fields.
  - Acceptance: correctness/resource/no-fallback checks precede lower complete-
    cohort engine time. Preserve the stable 10k corpus and original rejections;
    version new composed workflows separately. Counter changes alone cannot ship
    a candidate. No performance, release or CG-1 through CG-23 completion claim
    follows from queue admission.

  **Current-runtime observation and later cohort policy.** The November 10
  maintainer decision authorizes one current full10k observation, then relevant
  predefined cohorts with exact saved-case reuse. That observation at
  `8f426b3d2e774be2a9d30a731c33b8c830378d99` completed every attempt once but
  yielded 9,904 successes, 76 dictionary panics and 20 CLI no-JSON errors. It has
  no valid complete engine-time total. The separate
  [repair evidence](native-dictionary-execution-repair-2026-11-10.md) verifies
  all 96 repaired failures and 421 predefined controls. Freeze later selections
  from mechanism exposure and controls, bind the actual baseline runtime and
  exact requests, and measure missing baseline cases explicitly. Do not merge
  repaired requests into the old observation, infer an optimization gain from
  historical runtime totals, or rerun full10k routinely.

  **Historical operator-state contracts for recommendations 8–15.** These are
  preserved proposals, not active obligations, accepted implementations or new phase IDs. The supplied
  research used `0cae77b4` and the then-open UUID PR #1675; inspect the accepted
  source at each experiment start. No new timings accompany this intake.

  A read-only check of all 10,000 archived `one.stdout.json` observations in the
  [accepted shared-mechanisms evidence](../benchmarks/evidence/native-expanded-query-2026-11-03/shared-mechanisms/results.json)
  reports zero observed spill bytes, `no_spill_io`, and no requested relational
  spill throughout. The spill-byte diagnostic is reported for every case;
  narrower absent provider fields remain unavailable. All 776 window declarations
  contain one textual `OVER(...)` clause: 120 row-number, 219 LAG, 219 LEAD and
  218 rolling SUM. The original cases and subsequent window outcomes remain
  preserved. The proposed pressured spill-performance campaign is removed
  November 16. This inventory ran no query and does not attribute family engine time
  to probes, shared accumulators or spill work.

  - **8 — Shared probe metadata.** At intake, the
    [RowIndex](../../shardloom-vortex/src/local_primitives/native_relational_index.rs)
    loads a bucket's entry before checking its complete hash. Investigate compact
    occupancy/fingerprint groups while preserving stable entry identities, exact
    native equality and ordered duplicate chains. Fingerprints identify candidates
    only. Charge metadata initialization, overlapping resize storage and retention.
    Include tiny/high-cardinality tables, absent probes, skew, duplicates, strings
    and deliberate collisions. Measure bucket probes, full-entry loads, equality
    calls, resize work, peak charged memory and complete engine time; eligibility
    must pay for metadata overhead on inexpensive inputs. The retained
    [compact-metadata outcome](native-shared-index-metadata-2026-11-10.md) now
    implements bounded eligibility in this owner.
  - **9 — Compatible window execution.** Existing partition/order and peer work
    is already shared, and rolling states already advance incrementally. The
    [resident evaluator](../../shardloom-vortex/src/local_primitives/native_relational_window.rs)
    and [spill partition evaluator](../../shardloom-vortex/src/local_primitives/native_relational_window_partition.rs)
    originally evaluated framed outputs separately. The retained
    [resident candidate](native-shared-window-state-2026-11-11.md) shares
    compatible contiguous additive and moments outputs; stored/spilled outputs
    remain separate. The original investigation begins with compatible additive
    and moments families, retaining their current numerical algorithms and
    output finalizers. Require identical observed input/domain, partition/order,
    frame/exclusion, filter, null and arithmetic semantics; near matches stay
    separate. Cover empty/excluded/null frames, backward movement and observable
    error order. Attribute frame-bound evaluations, observations, state storage
    and complete output. Paired moments and exact quantile families follow only
    after their own compatibility proof.
  - **10 — Active rolling DISTINCT.** The resident
    [Distinct state](../../shardloom-vortex/src/local_primitives/native_relational_window_frame_state.rs)
    decrements occurrence counts without deleting a zero-count index/count slot.
    Introduce deletion/recycling only in a window-private owner; preserve the
    append-only index contract elsewhere. The first objective is auxiliary
    allocated slots/bytes proportional to maximum simultaneously active distinct
    values, including bounded tombstone cleanup and resize overlap. The resident
    input table remains separately retained. Test long unique partitions with
    narrow moving frames, collisions, repeated/reappearing keys, exclusions and
    denied growth/cancellation. Live-entry counts alone do not prove the bound.
    Evaluate this resource objective separately from window fusion, with frozen
    throughput controls; later SUM/AVG DISTINCT and more complex movement require
    their own proof. Timing claims still require the complete timing gate.
  - **11 — Mergeable spill states (removed November 16).** Historical contract:
    target the general aggregate path that emits
    base records, not a specialized path already reducing its inputs. Begin with
    exact counts and admitted integer MIN/MAX, preserving keys, required ordinals,
    validation and native run ownership. Define each merge algebra explicitly:
    floating accumulation and checked-integer intermediate errors cannot change
    through reassociation. DISTINCT, selectors, collections and exact quantiles
    require separate contracts. Vary low/intermediate/near-unique cardinality under
    confirmed spill; measure base/partial records, bytes, merge passes, preparation,
    finalization and complete engine time.
  - **12 — Spilled join lookup (removed November 16).** Historical contract:
    first test a charged directory of sorted-store
    hash boundaries/block identities; cover complete equal-hash ranges spanning
    blocks and retain exact key equality. Bound directory growth or admit a sparse
    form under the same grant. Then independently test bounded probe batches that
    share block reads/preparation, preserving probe/match ordinals, output order
    and residual-error visitation. Confirm actual spill with random/ordered probes,
    absent keys, skew, cross-block duplicates and narrow/wide payloads. Resident
    joins receive no attributed benefit from this mechanism.
  - **13 — Repeated immutable builds (removed November 16).** Historical contract:
    split completed native table/index/key
    identity from fresh probe match flags, cursors and output state. Start with
    inner equality joins against an explicitly materialized invariant dimension
    within one action; parameter-dependent retention and changing recursive
    frontiers remain excluded. Bind reuse to source/domain/key/schema/semantic
    identity and release after the last admitted consumer. Measure repeated
    dimension scans/builds/inserts and retained bytes in hierarchy/report workflows,
    including one-use and changed-input controls. Independent requests stay cold.
  - **14 — Encoded-run activation (removed November 16).** Historical contract:
    first identify real selected-RunEnd work.
    An increasing-selection cursor must preserve duplicate observations, sparse
    large-gap behavior, arbitrary-gather routing and ordered floating arithmetic.
    Keep the existing selection representation for this first experiment. A later
    adjacent-operator experiment may preserve Constant/RunEnd results only after a
    pinned Vortex provider check and arithmetic/diagnostic proof. Measure searches,
    value extraction and expansion through complete consumers. The previously
    rejected generic All/Range selection result remains rejected.
  - **15 — Executable logical maintenance.** Extend the already queued planning
    contracts with one native grouped COUNT workflow, then explicitly admitted
    exact sums. Bind state to the committed source snapshot, complete change
    interval, schema, semantics and output generation. Define updates as validated
    old-row removal/new-row insertion where admitted; duplicate deliveries must
    not apply twice, and gaps/replacements invalidate continuation. Checkpoint and
    state/output publication must be consistent. Deleting extrema needs extra
    state or explicit recomputation. Keep initial build, update and requested
    delivery observations distinct; whole-output requests still pay delivery.
    Reopening completed serverless artifacts does not admit arbitrary live-state
    restoration. This is a separate repeated-workflow track from cold query timing.

  PulseWeave/Capillary integration belongs at admitted work-unit and ownership
  boundaries: index, window-state family, spill partition or probe batch. Keep
  inner lookup/arithmetic loops simple. Preserve construction, delivery,
  publication and cleanup clocks in diagnostic evidence while routine comparisons
  continue to report engine time only. Instrumentation needs its own overhead
  control. No source hypothesis, counter reduction or external-system result is
  a ShardLoom performance result.

**November 5 rich-data first delivery accepted and merged in #1658.** Item 19's
[dense embedding and inline rich-column contract](native-dense-embedding-lifecycle-2026-11-05.md)
adds versioned identity over native fixed-size Float32/Float64 lists and carries
it through existing selection, relational, spill and result owners. The
[user guide](../reference/rich-columns.md) defines the admitted formats and
payload-only boundary. The complete mixed lifecycle, resource/refusal controls
and 312 installed-package tests pass locally. Managed objects, tensors,
lower precision, exact vector operations and resource-backed traversal beyond
current nesting limits remain separate item 19 obligations. Item 20, RFC 0044
and CG-1 through CG-23 retain their independent status.

**November 6 managed binary objects are accepted and merged in #1659.** The
[local ownership and persistence contract](native-managed-binary-objects-2026-11-06.md)
verifies lazy range reads, managed versus external ownership, one-file native
export, retained results/Arrow views, and failure-safe cleanup. Native/default
workspace tests pass 6,937/3,319 cases; the installed package passes all 319
tests without skips, including portable writes through all five interfaces.
Original failures and the final source/runtime identities remain preserved.
The exact merge `08175079b050b2a618978884b4fdceaaf29f00d4` passes all 55 required
main checks after all 58 PR checks pass. Generated-artifact retirement is complete.
This does not complete item 19 or authorize package publication or a performance claim.

**November 6 dependency reconciliation is accepted and merged in #1660.**
The [combined patch intake](dependency-intake-2026-11-06.md) incorporates the
three existing flate2, tonic and tonic-prost proposals with complete notices,
generated API identities, default/native checks and all 319 installed-package
tests passing. Preserve the original failed checks and three unchanged audit
warnings. All 58 PR checks pass at the accepted head, merged as
`2df6460cae18eb55b2a0d680a55721d438bc495d`. The incorporated proposals and deferred
partial Arrow 60 proposal are closed. All 55 required checks pass on the exact
signed merge; artifact retirement and complete open-PR reconciliation are done.
No new performance campaign or package publication is authorized.

**November 7 fixed-shape tensors pass local and portable verification.** The
[scoped tensor contract](native-fixed-tensor-lifecycle-2026-11-07.md) preserves
shape, names, permutation, component type and both nullability levels through
native relational payloads, streams, spill and persistence. Default/native Rust
suites pass 3,319/6,955 cases; all 350 clean installed-package tests pass without
skips, including 12 tensor and 19 context tests. The
[portable packet](../release/evidence/native-fixed-shape-tensor-2026-11-07/README.md)
passes original and relocated replay and rejects all five corruption controls.
PR #1661 merged as `740f682eb89191bdd5b85caec96cbb2e2c9abea6` after all 58 PR
checks passed; all 55 required checks passed on its exact main merge. Retirement
removed 9,995 regular files and 3 symlinks, and post-retirement replay passed.
Additional representations and exact vector expressions remain separate item 19
work.

**November 7 variable-shape tensor local and portable acceptance passed.** The
[second tensor contract](native-variable-tensor-lifecycle-2026-11-07.md) adds
fixed-rank, row-specific shapes over existing Vortex struct/list storage and
preserves dimension metadata, complete payloads and ownership across the same
native workflows. The [user guide](../reference/variable-shape-tensors.md) records
the exact storage and independent-reader boundaries. Default workspace tests
pass 3,319 cases; native workspace tests pass 6,972 with 37 existing ignored.
All seven feature configurations pass, as do 1,606 provider tests with one
existing `Map` test ignored. The installed package passes 361 tests with zero
failures, errors or skips, including 11 variable-tensor and 19 context tests.
The Python core shard reports 845 test runs among 1,210 discovered cases, with
51 optional/environment skip records and no failures or errors. The example
predicate was corrected after the native build; runtime code is unchanged. The
[portable packet](../release/evidence/native-variable-shape-tensor-2026-11-07/README.md)
binds 162 source files, 13 accepted stages and 497 evidence members, including
all 23 original failed observations. Original and relocated replay pass, and
nine controlled corruptions are rejected. PR #1662 merged as
`c47eeefa05012cce32b053f53af18583041c9f19` after all 58 PR checks passed; all 55
required checks passed on the exact main merge. Verified retirement removed
9,996 obsolete regular files and three symlinks, and post-retirement replay
passed. Sparse, quantized and lower-precision representations and exact vector
expressions remain later item 19 work; this scoped acceptance does not complete
item 19 or alter CG-1 through CG-23.

**November 7 Float16 and vector-collection local and portable acceptance passed.**
The [scoped contract](native-float16-lifecycle-2026-11-07.md) carries the existing
primitive width through numeric owners, nested values, embeddings, tensors and
capable persistence. All 65,536 representations are checked, including selected
NaN bits and signed zero. Default/native workspace suites pass 3,321/6,976 cases,
with 37 existing native ignores; strict lint, formatting and all seven feature
configurations pass. All 375 clean installed-package tests pass without skips,
including 14 Float16 tests and 19 context tests. The Python core shard reports
850 runs among 1,229 discovered cases, 54 optional/environment skip records and
no failures or errors. The
[portable packet](../release/evidence/native-float16-lifecycle-2026-11-07/README.md)
binds 71 changed runtime/test sources, 13 accepted stages and 442 evidence
members, preserving all 20 original failed or interrupted observations.
Original and relocated replay pass, and all nine corruption controls reject.
Hosted review, PR/main checks and subsequent artifact retention are complete.
[PR #1663](https://github.com/depsilon/shardloom/pull/1663) merged as
`16854483c1dc4969496a14e16241b7f3cc0c4462`; all 58 PR checks and 55 exact-main
checks passed with review clear. Verified retirement removed 19,953 regular
files and six symlinks; current inputs and the accepted Float16 runtime/wheel
were unchanged, and post-retirement replay passed. Five independent Dependabot
PRs (#1664–#1668) remain open for separate dependency review.
This Float16 acceptance does not close item 19, item 20, RFC 0044 or CG-1 through
CG-23, or authorize a benchmark or package publication.

**November 7 sparse and quantized vector local and portable acceptance passed.**
The payload representations pass local and portable acceptance
under the [scoped contract](native-vector-representations-2026-11-07.md) and
[532-member packet](../release/evidence/native-vector-representations-2026-11-07/README.md).
All 13 accepted stages pass against the same 39 source records, including one
deletion; default/native tests pass 3,321/6,988, with 37 existing native ignores.
Formatting, strict lint and all seven feature configurations pass. Python core
reports 857 runs among 1,247 discovered tests, 56 optional/environment skip
records and no failures
or errors. The clean installed wheel passes 386 tests with zero failures, errors
or skips, including 11 vector, 37 tensor/Float16 regression and 19 context tests.
The packet preserves 10 original failed observations, passes original and
relocated replay, and rejects nine corruption controls. PR [#1669](https://github.com/depsilon/shardloom/pull/1669)
merged as `a157a5ff86c50ff253300848950fed207ce3d72d`; all 58 PR checks and all
55 exact-main checks passed with review clear. Verified retirement removed
10,226 regular files and three symlinks among 11,596 entries; current inputs and
the vector runtime-r2/wheel remained unchanged, and portable replay passed after
retirement. Exact vector expressions remain an upcoming scoped contract; this does
not close item 19, item 20 or CG-1 through CG-23, and makes no arithmetic,
quantization/dequantization, ANN, fallback, performance or publication claim.
Five independent Dependabot PRs (#1664–#1668) remain open for separate
maintenance. The Float16 runtime/wheel were superseded and retired. RFC 0044
retains its independent status.

**November 8 dependency maintenance: local baseline passed; integration pending.** The
[calendar, transport and CI patch contract](dependency-intake-2026-11-08.md)
prepares #1665, #1667 and #1668 before shared exact vector expressions. It
preserves their original proposal ancestry, adds independent calendar regression
checks, and requires combined graph, notice, native/installed-package and hosted
acceptance. The original partial Vortex #1664 and Arrow #1666 proposals remain
unaccepted; the maintainer's subsequent priority below activates their coordinated
review and upgrade. This maintenance unit adds no engine capability or completion credit to
item 19, item 20, RFC 0044 or CG-1 through CG-23.

**November 8 maintainer priority: provider updates, Dependabot, then the queue.**
Finish the patch validation already running, preserving its results. The next
active implementation work reviews the Vortex and Arrow updates for useful
upstream improvements and completes a coordinated upgrade. Review every retained
provider patch, Arrow/Parquet type identity, native I/O and ownership boundary;
do not accept the original mixed graphs or retire a local invariant merely
because a version is newer. Resolve the remaining Dependabot PRs afterward, then
resume the main queue with shared exact vector expressions. This explicit order
supersedes the earlier major-provider deferral without granting capability or
competitive-gate completion from dependency versions alone.

The [coordinated provider update](native-provider-upgrade-2026-11-08.md) now
uses Vortex 0.93.0 and Arrow/Parquet 59.3.2, with retained local ownership,
temporal and statistics contracts. All fifteen standalone provider configurations
have verified test/lint evidence for their current inputs. Default/native
workspace tests pass 3,321/6,996 cases with no failures and 37 reported native
ignores. Feature, toolchain, audit and Python core checks pass; the isolated wheel
passes all 386 integration tests with no skips. The
[portable packet](../release/evidence/native-provider-upgrade-2026-11-08/README.md)
replays after relocation, rejects all 13 corruption controls and retains every
original failure record, with the earlier small-dependency baseline kept separate.
PR #1670 merged as `d29bff42c5b3aacf7a61463bf2c8f9cec2bdf216` after all 58 PR
checks passed with review clear; all 55 required exact-main checks then passed.
All five Dependabot proposals are resolved: #1665/#1667/#1668 are incorporated,
#1664 is superseded by Vortex 0.93.0, and the freshly rebased #1666 was reviewed
and deferred for a coordinated Arrow 60 consumer migration. Final search found
no open Dependabot proposals. Verified retirement removed 35,766 superseded
regular files and six environment links; current inputs/runtime/wheel remained
unchanged and post-retirement replay passed.

**Item 19 shared exact vector expressions: merged and verified.** The
[selected contract](native-vector-expressions-2026-11-08.md) covers dense-vector
dimension, value projection, element access, slicing, dot product, norm, L2
distance, cosine and normalization, plus tensor shape. Both SQL and Python use
the existing shared registry and native evaluator. Default/native workspace
checks pass 3,322/7,021 tests, with 37 reported native opt-in ignores; all 21
selected public tests and 397 isolated installed-wheel tests pass with zero skips.
Frozen numerical/rounding/identity references, wide constant retrieval,
resource ownership, raw selection, actual spill and separate-process persistence
are exercised. Feature and Rust 1.96 checks pass. The
[portable packet](../release/evidence/native-vector-expressions-2026-11-08/README.md)
retains the original failures and exact source/runtime bindings. The separate
[proof-supervision follow-up](../release/evidence/native-vector-proof-supervision-2026-11-08/README.md)
preserves both Linux Python 3.13 aggregate-deadline failures and the unchanged
core packet. Its bounded integration-only deadline change passes all 21 focused
proof/package tests and a fresh local installed run of all 397 tests with zero
skips. Package/runtime inputs and test discovery remain unchanged. PR #1671
merged as `9c4ada03e1c30ed20fd2118c78a8be3fb69b0dd8` after all 58 PR checks
passed with review clear; all 55 required exact-main checks then passed. All
three fresh PR wheel lanes passed 397 tests with zero skips. Verified retirement
removed 25,117 obsolete regular files and six environment links, preserving
current inputs, the accepted runtime/wheel and both packets. Complete replay
passed after retirement; the [closeout record](native-vector-expressions-2026-11-08.md#hosted-integration-and-cleanup)
keeps the original hosted failures and later successful outcome distinct. No
performance run or package publication is part of this unit. Sparse/quantized
arithmetic, ANN and implicit multi-vector reduction remain unadmitted. Item 19,
item 20, RFC 0044 and CG-1 through CG-23 remain open at their existing boundaries.

**Item 19 wide nested schemas: merged and verified.** The
[wide-schema unit](native-wide-schema-2026-11-09.md) replaces the former nested
width, expanded-node and metadata-estimate ceilings with operation memory
admission. PR #1673 merged as `e85e379588d8ea74a6ce6ee72e3e407ad15a3b49`
after all 58 PR checks passed with review clear; all 55 exact-main checks then
passed. Parent PR #1672 also merged, preserving ordinary single-node Foundry
transforms as the primary route and Compute Modules as optional work. Verified
retirement removed 25,652 completed regular files and six environment links;
current inputs and retained runtimes/wheels stayed unchanged and replay passed.
The frozen local packet remains historical; the subsequent exact-main
observation is retained in the Variant evidence below. Depth 24 and complete
deep traversal remain required item 19 work.

**Item 19 Variant payload preservation: merged and verified.**
The [Variant contract](native-variant-lifecycle-2026-11-09.md) preserves raw and
admitted shredded values, SQL NULL versus present Variant null, nested fields
and dictionary extension identity through ordinary SQL/DataFrame selection,
joins, bounded delivery, actual native spill, typed output and fresh-process
reopening. Explicit Arrow/Parquet export retains logical values and extension
identity. Default/native workspace checks pass 3,322/7,045 tests, with 37 existing
native opt-in ignores. All 15 selected public tests and 420 isolated installed-
wheel tests pass with zero skips. Provider, feature and supported-Rust checks
pass; the [portable packet](../release/evidence/native-variant-lifecycle-2026-11-09/README.md)
binds original failures, final source/runtime and the exact test-declaration and
generated-reference corrections. PR #1674 then merged as
`0cae77b442c07d62911a50e2dc6b78067130beca` after all 58 PR checks passed with
review clear; all 55 exact-main checks passed. Verified retirement removed
15,751 obsolete regular files and three environment links, preserving current
inputs and the Variant runtime/wheel; complete replay passed afterward. The
UUID packet below retains this separate hosted closeout without rewriting the
original Variant acceptance. That payload unit does not admit Variant comparison
or field expressions; the field-expression continuation is tracked below.
Deep traversal and useful spatial support remain required. Item 19,
item 20, RFC 0044 and CG-1 through CG-23 retain their independent obligations.
No performance run or package publication is included.

**Item 19 UUID lifecycle: finite runtime and hosted acceptance complete.**
The [UUID contract](native-uuid-lifecycle-2026-11-10.md) preserves the canonical
128-bit domain through native payload and typed key owners. All 3,322 default
and 7,052 native tests pass, with 37 native opt-in ignores. Arrow provider
tests/lint, all feature/supported-Rust checks, 19 public/schema tests and all
431 isolated installed-wheel tests pass; public and installed selections have
zero skips. The proof includes dictionary metadata, actual spill, separate-
process reopen and retained-child ownership. The
[portable packet](../release/evidence/native-uuid-lifecycle-2026-11-10/README.md)
binds unchanged preparation sources and the fresh runtime/wheel to final
acceptance. [PR #1675](https://github.com/depsilon/shardloom/pull/1675) merged as
`8df722749e3993bb27a9cdd573de8a2a3860bb34` after all 58 PR checks passed with
review clear; all 55 exact-main checks then passed. Verified retirement and
post-retirement source-bound replay passed, preserving current inputs, the
accepted UUID runtime/wheel and every original observation. The Variant
field-expression evidence retains this separate hosted closeout.
Variant field expressions, useful spatial support and deep traversal remain
independent required obligations. Item 19, item 20, RFC 0044 and CG-1 through
CG-23 are not closed by this finite verification.

**Item 19 Variant field expressions: finite runtime and hosted checks passed.**
The [field-expression contract](native-variant-expressions-2026-11-10.md) admits
literal-path `variant_get`, typed `try_variant_get` and `is_variant_null` through
the existing native binder and pinned Vortex provider. Complete default/native
workspace checks pass 3,323/7,065 tests, with 37 native opt-in ignores. Formatting,
strict lint, seven feature configurations and two supported-Rust configurations
pass. All 25 public/catalog/schema tests, including ten new public cases, and all
441 isolated installed-wheel tests pass with zero skips. These cover all five write entry points,
separate-process reopen, real spill/cancellation, computed joins/grouping/ranking,
null/type fidelity and retained output ownership. The broader Python check passes
with its optional skips retained. Final documentation and portable source-bound
evidence passed. PR #1676 merged as
`8f426b3d2e774be2a9d30a731c33b8c830378d99` after all 58 PR checks passed with
review clear; all 55 exact-main checks passed. The later current-runtime
observation exposed a separate dictionary callback defect, covered by the
[repair contract](native-dictionary-execution-repair-2026-11-10.md). Hosted checks
do not override those original failed requests. Retained runtime/input evidence
stays protected through the repair's closeout.
Original failed observations and the guarded storage stop remain preserved.
Useful spatial support and resource-admitted deep traversal remain required;
item 19, item 20, RFC 0044 and CG-1 through CG-23 remain open. The shared pipeline
and operator-state investigations above follow this unit; UUID hosted closeout
is complete.

**Native dictionary callback repair: local correctness acceptance passed.**
The provider now respects Vortex's detached `ExecuteSlot` child while preserving
the existing native dictionary metadata and credited fixed-width decoder.
Default/native workspace suites pass 3,323/7,068 tests, with 37 existing native
opt-in ignores. All 517 predefined CLI/Python requests pass, including every
original failure and all 421 controls. Independent complete-result, engine-clock,
no-fallback and input-integrity checks pass without another query execution.
The [portable packet](../release/evidence/native-dictionary-execution-repair-2026-11-10/README.md)
preserves the failed original observation separately. Hosted integration remains
required; this correctness repair makes no full10k timing or optimization claim.

**November 4 selection and public-construction disposition: dropped.** The
coordinated follow-up from merged #1656 completed one isolated original 10,000-
request pass. All results passed, but engine time increased from 1,513.095098453
to 1,613.587599075 seconds. Setup decreased while complete-request time increased,
so both acceptance rules fail. The join-selection, sort-retention, window,
expression and public-facade changes were restored to the accepted source.
Preserve their exact rejected diff, bounded diagnostics, complete results and
regressions. The accepted engine baseline remains 1,513.095098453 seconds;
no individual component is promoted from this combined observation. Item 19
remains the next lifecycle item after this investigation's evidence closeout.
RFC 0044, item 20 and CG-1 through CG-23 retain their independent obligations.
[Scope and contracts](native-selection-retention-2026-11-04.md) ·
[Complete outcome](../benchmarks/native-selection-retention-2026-11-04.md).

**November 4 shared-work source checkpoint.** All six promoted investigations
have retained or dropped dispositions in the completed ledger. One authorized
isolated pass returned all 10,000 expected results in 1,513.095098453 engine
seconds, down from 1,825.631237664 seconds. That complete observation becomes
the accepted native baseline. The source checkpoint includes the combined
A/B/C/E/F implementation, the rejected public-model prototype, actual read
ownership, all regressions and independent portable replay. Hosted review,
PR checks and main checks gate integration of the enclosing change.
[Acceptance and next attribution targets](../benchmarks/native-expanded-shared-mechanisms-2026-11-04.md).

The saved results prioritize ordinary joins, DataFrame prepared outer-join
regressions, wide prepared ranking and compatible public construction for
further performance investigation. Additional query captures require their
own justification and authorization. Item 19 follows this source checkpoint
under the existing lifecycle sequence. RFC 0044/item 20 and CG-1 through
CG-23 retain their independent obligations.

**November 3 source milestone.** The 1.1.0 source package builds from clean
revision `ff84e23d` and passes all 303 installed native integration tests.
The README, field guide and five-interface examples passed their checks before
the version changed. All 9,633 saved local I/O observations replay from the
portable packet. The original performance screens and scoped maintainer
decisions accompany their measured runtimes. Hosted integration gates the
milestone. [Source acceptance](../release/v1.1.0-release-notes.md).

Immediately after 1.1.0, the [saved-envelope optimization investigation](native-post-110-optimization-investigation-2026-11-03.md)
replayed 406 operations and ranked the five shared components. Its selected
measurement reports the first failed Arrow transfer proof, region count and
visible bytes at preparation and query intake. The historical envelopes
cannot identify safe shared allocations. Revisit transfer admission when a
future authorized capture supplies that breakdown and the required backing
proof. The retained investigation executed zero new workload queries.

**November 3 publication and query coverage order.** The 1.1.0 technical
preview completed the GitHub, TestPyPI, PyPI and Homebrew channel sequence.
[Publication verification](../release/v1.1.0-publication-verification.md).

The frozen 10,000-case campaign ran Polars first and ShardLoom second.
Polars passed 10,000 and the release runtime passed 9,995. The native
membership change recovered all five deadlines in a separate 392-case pass.
Two additional 5M prepared-source cases failed on the release. The later
operator investigation recovered high-cardinality grouping under the original
memory guard. Unfiltered wide top-k still has an open deadline failure.
The combined membership, grouping and window changes passed 55 matched
requests on each build, reducing total engine time from 82.719 to 49.195 s.
[Matched results](../benchmarks/native-expanded-operator-investigations-2026-11-03.md).
The scale preparation receipt locates most elapsed time inside the provider
encode/write stage. Keep the original results and follow-up denominators
separate. [Campaign observations](../benchmarks/native-expanded-query-2026-11-03.md).

The maintainer initially closed both full-suite runs on November 3, then
authorized one complete updated-state native pass after the investigation
batch. That pass returned all 10,000 independent expected results in
1,825.631 engine seconds. The 9,995 common-correct cases fell from
3,192.079 to 1,822.598 engine seconds, a 42.9% reduction. It established
the preceding complete native baseline. The saved Polars pass and every
earlier native observation retain their original scope. Routine validation
uses offline replay. Assess further native changes against their affected
cases and controls when independently justified.
[Complete updated pass](../benchmarks/native-expanded-updated-cohort-2026-11-03.md).

After the active join-to-aggregate decision, deliver item 19's rich-data lifecycle
and analytical acceptance, adding cases requiring those capabilities. The
November 16 [Chrysalis/Resonance addition](native-chrysalis-resonance-cells-2026-11-16.md)
then queues exact partial native coverage followed by bounded shared live work.
The November 8 [portable serverless addition](native-serverless-execution-2026-11-08.md) subsequently
queues bounded native workers and durable preparation/result artifacts, one
actual host alongside item 21's Foundry integration, deployment-policy/routing
measurements, then real selective remote access and partial preparation before
item 22's AI workflows. Foundry remains native-package and transform-first;
Compute Modules are optional and receive no preferred-host status. Preserve
the three Foundry deliverables, existing owners and all independent CG gates.
This queue addition starts no deployment, benchmark or package publication.
The post-AI version checkpoint is currently planned as 1.3.0.

**November 2 investigation and measurement sequencing correction:** finish the
five preparation/query investigations, bring the source/preparation strategy
investigation forward from after 1.1.0, and complete the resulting code and
generated-artifact cleanup before the next Full43 measurement. Current focused
and already-running correctness checks and dependency PR integration continue.
Use source evidence and finite representative comparisons to decide whether
additional shared runtime changes are justified; do not presume each candidate
ships. Freeze the final build and complete-workflow protocol only after those
dispositions and cleanup. Then run the authorized isolated fresh preparation and
single Full43 pass, followed by the combined documentation/site refresh and
1.1.0 milestone. Preserve all earlier observations and failed attempts; this
reordering does not authorize benchmark repeats or package publication.

The [complete-workflow acceptance](../benchmarks/native-preparation-contracts-2026-11-02.md)
now retains A/B/C after focused controls, complete local Rust/provider/API/license
gates, the clean release build, 303 installed integration tests and the frozen
fresh preparation/Full43 pass. Combined engine time is 83.601467538 seconds versus
84.232222712; Full43 alone rises from 40.592222712 to 44.580467538. The maintainer
accepts that tradeoff under the lower-combined-total rule. D/E are deferred for
missing ownership/domain proof.
The fourteen-execution source-strategy probe preserves explicit source choices;
it supplies no automatic preparation threshold or additional runtime mechanism.
The report-only receipt cleanup and completed test-cache retirement are done.
The subsequent documentation/site and 1.1.0 package acceptance are recorded
above. The accepted observations retain their original source-strategy and
individual-cause limits.

**November 1 completeness priority:** items 18 and 23 complete and integrate
the engine's supported capabilities. Finish both before returning to performance
optimization. Correctness, source/operator/sink reachability, ownership, user
resource ceilings, lifecycle behavior and no-fallback execution remain acceptance
gates. Keep matched timing evidence and explain format/interface costs; slight
differences across I/O formats and execution surfaces are expected. Timing-only
gain and material-gap screens are diagnostic for these two items, rather than
reasons for another optimization cycle. Preserve their original protocols and
observations, including the r8 item-18 result of 12.065099498 engine seconds
against 11.978234339; the maintainer accepts that 0.73% tradeoff for the broader
direct-read/shared-execution correction, subject to remaining coverage gates.
This supersedes the performance-blocking language in earlier item-18 handoffs.
Remote work remains deferred, and release publication retains separate approval.

**October 31 implementation batching decision:** implement the rest of item 18
as one cohesive batch, including the direct-source metadata count already in
progress, then run the combined build and acceptance checks. Preserve the
existing checks and finish PR #1633's integration and cleanup alongside that
work. Do not repeat build/package/timing cycles for each I/O subpart. Required
coverage, no-fallback/resource contracts, the Full43 hold and separate release
authorization remain in force.

**October 31 remote-workflow deferral:** the maintainer deferred selecting a
remote service/test dataset and the authenticated connector workflow. Complete
item 18's local combined implementation and five-interface/format acceptance;
retain remote read/compute/safe-refresh/readback as deferred, with no remote
completion claim or blocker on the local batch.

**October 31 adaptive-execution queue addition:** item 20 remains active.
Then finish item 18 with shared demand-aware reading as the ordinary default
across admitted formats and all five execution surfaces. Its
[acceptance gate](native-universal-io-performance-coverage-2026-10-24.md#cross-surface-and-format-acceptance-gate)
requires matched correctness, engine timing and I/O scenario coverage. The
November 1 priority makes performance tuning subsequent to completing both
integration items. Immediately after universal I/O acceptance, complete **item 23,
[engine-wide adaptive execution within user-set ceilings](#engine-wide-adaptive-execution)**.
This explicit maintainer addition promotes the missing shared runtime integration
from an advisory/reporting gap into scheduled implementation. The **1.1.0 minor
version bump follows items 18 and 23** and the November 2
[pre-refresh preparation/query investigations](native-preparation-query-investigations-2026-11-02.md), with the required
README, documentation, field-guide and website refresh, generated-surface alignment, and
documentation/site/example checks completed before the bump. The November 2
maintainer addition places the saved-envelope optimization investigation after
that milestone, then item 19 and the expanded analytical coverage campaign. Under the
November 2 maintainer update, Foundry integration (item 21) leads directly to
AI data workflows (item 22). The subsequent version checkpoint follows item 22.
Necessary format costs, unsupported combinations and unavailable measurements
remain explicit, and CG-1 through CG-23 keep their independent gates.

**October 26 Parquet continuation:** after the first source-demand adapter is
accepted and merged in #1612 at `81ab0a4d`, the maintainer makes the **347-case suite
the primary performance and acceptance target**. Complete the remaining
[Parquet source-demand work and justified shared optimizations](native-parquet-demand-completion-2026-10-26.md)
before expanding to other formats. Retain the earlier focused observations as
history and useful correctness coverage, without routinely repeating their
timing suite. Keep the existing Polars observations fixed and their input/clock
differences explicit. Use one ordinary query model; explicit durable Vortex
creation and full-source validation keep their separate guarantees. Item 20 and
CG-1 through CG-23 remain open. The [October 27 completion](../benchmarks/native-parquet-demand-completion-2026-10-27.md)
is locally accepted: all 347 cases, 12,565 complete rows, required native/workspace
checks and 185 installed-package tests pass. Engine time is 34.960427343 seconds
versus 50.877676708, with zero prospective material-regression flags. Selected
chunk reads, conservative prefixes, directory/content identity and shared typed
grouped aggregation are complete for this bounded unit; single observations do
not establish external-engine superiority.

**October 26 maintainer override:** item 17 is complete and merged in #1610 as
`c287ba45`, following #1609 as `931bf814`; all 54 and 57 respective PR checks
pass. Completed generated payload cleanup is recorded. **Item 20 is next and
has started**, expanded into the [broad query program](native-broad-query-program-2026-10-26.md).
Expand and validate ShardLoom's own surface. A later October 26 instruction permits
one Polars run per selected case to prioritize gaps; other-engine testing remains
deferred. Compare matching complete API boundaries and keep native engine clocks separate.
Preserve strong CLI SQL, embedded workflow, Python SQL, DataFrame and typed native
expression parity through shared modular implementation and test definitions.
Use targeted family tests as the main loop and retain ClickBench as an existing
regression guard. New findings belong in the next PR. Item 18's unfinished source and evidence are preserved on
`codex/universal-io` at `87b5a174`; it is not accepted or a prerequisite for item
20. Items 18 and 19 remain requested work pending resequencing. This override
supersedes the earlier immediate ordering below without renumbering item IDs,
restoring dropped mechanisms or changing no-fallback and CG boundaries.

**October 26 foundation prerequisite complete:** #1611 is merged as `4d25a06e`
after all 57 hosted checks pass at `a9cbcb67`, with an identical merge tree.
The [compression and replay corrections](compression-dependency-intake-2026-10-26.md)
and [integration evidence](../benchmarks/evidence/native-broad-query-review-2026-10-26/pr1611-integration.json)
preserve original failures and benchmark attribution. The first
[universal source-demand work unit](native-source-demand-2026-10-26.md) is now
accepted for Parquet through common planning and native batch owners, and merged
in #1612 at `81ab0a4d`; it is not released. The
[acceptance report](../benchmarks/native-source-demand-2026-10-26.md) records
the corrected 347-case checkpoint and complete validation. This does not
accept item 18, change the Arrow/Vortex major graph, waive an advisory or publish
a package.

**October 25 continuation:** PR #1605 is merged as
`167ac248ba662ae7967a7801995e9b160b17bae5`, including the accepted
[CI performance and coverage-preservation batch](../release/ci-performance-2026-10-25.md#completed-remote-acceptance).
All 57 checks pass; the completed ledger records integration and the complete
CI comparison. Item 15 has since been closed as dropped after its combined
Full43 gate failed; all runtime edits were removed and source restored to
`167ac248ba662ae7967a7801995e9b160b17bae5`. Item 16 closes without a runtime
change after current-main ingestion and source review. The maintainer then
requests proceeding through the **1.0.0 version bump train** if no worthwhile
additional change is established. The
[1.0.0 train is complete](../release/v1.0.0-publication-verification.md) through
the GitHub, TestPyPI, PyPI and Homebrew sequence, with fresh package and channel
proofs, merged documentation, verified public-site content and generated-file
cleanup. Connected programming and universal I/O follow. Optional backlog,
blocked prerequisites and CG-1 through CG-23 retain their existing boundaries.

The October 18 [public documentation and API consolidation](public-documentation-api-acceptance-2026-10-18.md)
is implemented and locally validated under PERF-10/07/11/12 with PERF-03 resource
admission preserved. Its API is included in the published v0.7.0 packages.
All four selected channel proofs pass; the [publication record](../release/v0.7.0-publication-verification.md)
tracks documentation integration and website verification separately.
The completed scope is in the
ledger. The subsequent [compact-selection experiment](native-compact-selection-2026-10-18.md)
is measured and dropped: two projection regressions repeat under the frozen
confirmation gate, and production is restored. Its corrected cost harness and
evidence remain. The subsequent [distinct-set membership acceptance](../benchmarks/native-set-membership-spill-2026-10-18.md)
completes finite `UNION`/`INTERSECT`/`EXCEPT` pressure and cleanup under explicit
spill. The [finite unary membership acceptance](../benchmarks/native-unary-membership-spill-2026-10-18.md)
also completes distinct, first/last/all deduplication and duplicate masks under
their original operator-pressure grants. The [finite sampling population acceptance](../benchmarks/native-sampling-population-spill-2026-10-19.md)
now completes the six admitted weighted/unweighted population variants at their
original 16-MiB pressure grant. The [finite subquery predicate acceptance](../benchmarks/native-subquery-membership-spill-2026-10-19.md)
also completes shared relational `IN`, `EXISTS` and quantified `ANY`/`ALL`
state with original 4-MiB native and 8-MiB public pressure controls. Other
sampling strategies, legacy standalone unary state and broader recovery remain
open. The earlier conditional-first pass has seventeen original decisions,
four missing-prerequisite records and two retained follow-ups. The latest
October 21 maintainer decision supersedes the blanket requirement to complete
all 37 breadth substeps. **Requirements are determined by useful comparability
with alternative compute engines. Additional breadth is optional, belongs at
the very bottom of the queue, and may never be implemented.** The
[conditional sequence](native-conditional-investigations-2026-10-19.md) retains
the original decisions; it is not authority to expand the required scope.

The [format strategy parity correction](native-format-strategy-parity-2026-10-21.md)
is now merged in PR #1583 as `19f1892bea8aac694133c2079179bf1363b9d5ca`, after
all 44 required checks passed. Its shared selection, scalar collect/write parity,
preparation reuse and original Parquet/ORC reproductions are accepted. The
original isolated Full43 remains **48.754238077 engine seconds** for 43 queries
and all 381 rows. The preceding 49.990920425-second observation and every earlier
writer result remain unchanged; no broader performance claim follows.

The October 24 maintainer instruction requires a PR between queue categories.
Finish each coherent category's implementation, checks and evidence, then open
its PR before starting the next category. Stack on an unmerged dependency when
needed. The subsequent October 24 instruction delegates merge/close handling
and requires all PRs to be merged or closed before resuming the queue. Package
publication still requires separate authorization.

The October 25 maintainer instruction explicitly combines items 13 and 14 in
PR #1605. Complete their combined validation before merging, then proceed to
item 15. The maintainer later drops the whole item 15 batch, including all
unstarted branches and packages; item 16 now heads the active queue. The PR
exception does not merge later categories.

1. **Complete:** documentation integration and deployed-website verification for the authorized v0.7.0 train, following the GitHub, TestPyPI, PyPI and Homebrew proofs. The [publication record](../release/v0.7.0-publication-verification.md) binds PR #1585's 44 passing checks and the byte-exact production observation. The maintainer's subsequent README/field-guide audit and homepage materialization, admission and lifecycle polish precede resuming the queue below; they do not add engine scope or a package release. Subsequent trains require their own authorization. Do not convert the format correction into a broader performance claim, a first-use adapter rewrite or optional breadth work.
2. **Complete for the selected review scope and integrated:** the [workload gap matrix](../benchmarks/native-workload-comparisons-2026-10-22.md), [selected guarantee acceptance](../benchmarks/native-workload-guarantees-2026-10-22.md) and [independent Full43 correction](../benchmarks/native-independent-full43-2026-10-22.md) are merged in PR #1589 as `3d07013fb12cf21e6040adb03f9e97e995996875`, after all 44 required checks passed. The [integration record](../benchmarks/evidence/native-current-attribution-2026-10-22/pr1589-integration-958.json) preserves the reviewed head and identical merge tree; no benchmark was rerun for integration. Finite acceptance covers the 22-task matrix, named guarantee reviews, independently checked Full43 values, integer/regex corrections and Q29 dictionary admission. It does not close all fifteen required owner contracts or CG-5/CG-6. Extra types, operators, platforms and implementation techniques do not become mandatory because they are feasible.
3. **Finite prerequisite review decided:** [current attribution](../benchmarks/native-current-attribution-2026-10-22.md) is verified, and the [bounded scalar-region candidate](../benchmarks/native-scalar-regions-2026-10-22.md) is dropped under its original benefit and metadata-control gates. Exact local reduction is not retained. All 1,922 Rust/Cargo source hashes are restored to the accepted baseline; its isolated standard Full43 passes at **48.479745297 engine seconds**. The incomplete held-out experiment remains explicit, with 226 of 267 planned candidate-experiment calls executed and 41 unrun. This finite outcome does not establish the missing region/preparation cost basis or promote an entire worker/state family into a requirement.
4. **Finite PGO investigation closed; broader queue paused:** the [October 23 PGO decision](../benchmarks/native-pgo-2026-10-23.md) records a drop with the frozen ingest gate failed and complete-workflow benefit unavailable. Query, held-out, pressure and package evidence remains; no release default changes. `PERF-10.ordered_candidates`, `PERF-09.design` and `PERF-12.topology` remain blocked after region rejection, not completed experiments. The maintainer pauses the remaining required and conditional queue to focus on polish; this does not close all fifteen owner contracts or any CG gate.
5. **Cleanup and structural compute review recorded:** the [October 23 review](native-compute-structure-review-2026-10-23.md) retires verified generated payloads and identifies finite output demand, aggregate-consumer reuse, prepared-expression reuse and common plan normalization as candidates. It finds no proved-unused production code and makes no measured speedup claim. Full43 covers primitive routes, so composed improvements also need a targeted composed workload. The review recommends output demand first; it does not start an implementation or resume the paused queue. Freeze a finite correctness/benefit decision before a selected implementation, then run one isolated standard Full43 after the cohesive change. Rejected mechanisms remain rejected.
6. **Shared provider and surface correction locally accepted:** the [October 23 acceptance](../benchmarks/native-shared-surfaces-2026-10-23.md) connects equivalent declarations to existing native providers, closes the corresponding surface omissions and expands current-family coverage beyond ClickBench. All five isolated Full43 passes validate 215 complete results, matching schemas and the previously missing provider evidence. The [completed ledger](phased-execution-completed-ledger.md) records the source and proof. This satisfies the maintainer's prerequisite for returning to targeted optimizations; freeze each selected candidate's finite correctness/resource/benefit decision before implementation. Optional breadth, rejected mechanisms and independent CG gates remain unchanged. This local acceptance does not claim hosted integration or package publication.
7. **Shared-operator optimization feedback locally accepted:** the [October 24 acceptance](native-engine-optimization-acceptance-2026-10-23.md#final-coherent-acceptance) retains value-only preparation, adjacent measure reuse, cheaper sort comparisons, finite sort demand, prepared expressions, a shared numeric aggregate consumer and unique-key existence joins. All frozen benefit/control gates, eight final validation stages and the final isolated Full43 pass; the latter records **51.333297036 engine seconds** for 43 queries and all 381 independent rows. The [completed ledger](phased-execution-completed-ledger.md) links compact evidence and verified retirement. H1/H2, the unsafe first sort-copy attempt and the first join retention failure remain recorded under their original gates. Historical cross-surface attribution remains limited by missing strategy/worker/read fields. This closes the authorized local feedback batch, without hosted integration, package publication, optional breadth or independent CG-gate closure.
8. **Grouped preparation campaign complete:** the [October 24 acceptance](native-grouped-preparation-2026-10-24.md#final-coherent-acceptance) retains complete-key worker routing and repeated-count numeric blocks. Their 52-call cohorts improve Q19's paired median from 4.370869207 to 3.580011250 engine seconds and Q28's from 2.315951250 to 2.092562459. G3's 58-call text-reuse cohort improves Q23 but fails Q19/Q28 controls and is removed under the frozen gates. Q29/Q34/Q35 source review selects no further justified mechanism; H1/H2 remain rejected. Final default/native checks pass and one isolated Full43 on the retained G1/G2 runtime validates all 381 independent rows and schemas at **49.503497253 engine seconds**, 43 queries once each. This exceeds the earlier 48.693636581 and G1 48.718933086 observations, so no overall Full43 speedup is claimed. Portable replay preserves every cohort and decision. PR #1594 and parity PR #1596 are merged; grouped-preparation PR #1595 is closed because its complete change is included in #1596. Package publication, optional breadth and CG-1 through CG-23 remain independent.
9. **User-surface correction and correctness acceptance complete; timing limitation retained:** the [October 24 acceptance](../benchmarks/native-surface-parity-2026-10-24.md) completes normalized provider selection, actual scratch ownership, aliased metadata counts, shared projection production, mixed-key/read-column preservation, scoped HAVING reduction reuse and wrapper evidence. All 1,080 paired results pass independent values and all accepted-CLI controls pass. The final frontend timing screen passes 35/36 cells and remains failed for workflow/DataFrame Q34; reversed prior direction and matching work reports do not establish a persistent frontend penalty. Apply the finite stopping rule without relabeling the screen. Five isolated Full43s validate 215 complete results, 1,905 rows and matching schemas at CLI 48.701809680, workflow 49.967501000, Python SQL 50.826739087, DataFrame 51.412729914 and typed native 52.287469919 engine seconds. These sequential observations do not establish a causal ranking or timing equivalence. Targeted/broad checks and portable replay preserve every failed cohort and progression decision. Category PR #1596 was opened before the provider refresh and merged unchanged at head `a22760ec` after all 44 checks passed. Timing variability remains a stated limitation, not permission for perpetual benchmarking.
10. **Controlled Vortex provider refresh and portable evidence accepted and merged:** the [October 24 intake](native-vortex-provider-refresh-2026-10-24.md) resolves released Vortex 0.90.0 with a single Arrow/Parquet 59.3.1 graph and ORC 0.9.0. Eight retained patches preserve semantic and allocation obligations, including the `vortex-buffer` empty-owner bridge: explicit empty Bytes/Arrow owners survive clones, typed conversions and Arrow import/export, while ordinary empty slices still detach. The upstream-complete DateTimeParts patch is retired and upstream Arrow/Python replaces its separate path patch. Referenced-byte costing, bounded immediate Parquet view export, sparse FSST gathers and frozen writer-edition checks have targeted proof. The final matched build passes native workspace tests (6,072 passed; 35 existing opt-in ignored), default workspace tests (3,246 passed), strict lint and format, all-feature/minimal checks, and Rust 1.96.0 checks. Its installed Python wheel passes all 140 native integration tests without skips, including malformed capsules and retained owners; the unused Arrow/Python vendor source is retired. Public r2 passes 5,930 cases across 39 families; saved semantic replay validates 5,639 actual/expected files and 56 nested plus 81 case JSONL archives. The recovered modular matrix accepts 1,408 records (704 native and 704 independent-oracle) across 18 cohorts. Preserve the earlier duplicate-report failure and final-cohort storage interruption; all 17 completed cohorts were reused and only the final 44-record cohort rerun after verified lossless log compaction under the unchanged 192 MiB ceiling. Fresh ingest r2 produces 99,997,497 rows; r1's system-Python import failure occurred before engine execution and the accepted retry changed PATH only. One isolated Full43 r1 executes each of 43 queries once and validates 381 complete rows with exact schema continuity. Engine time is 49.625514041 seconds versus the prior CLI observation of 48.701809680; these single observations support no causal speedup or regression claim. Acceptance records are `provider-validation-primary-r5.json`, `fresh-ingest-acceptance-r2.json`, `public-transcript-verification-r3.json`, `modular-r1/provider-native-matrix-2-recovered-report.json` and `full43-acceptance-r1.json` in the provider-refresh evidence directory. Runtime/UAT acceptance is complete and committed locally as `4117846158edc7b1ab692ef90dd99ba686c5360c`; portable replay passes with eight corruption controls. PR #1601 merges at `3c3e2f14d8fe1b517fa53472a544d76452f6395a` after all 44 checks pass and review is checked at head `82d9732e`. The maintainer removes historical-file compatibility as a requirement. V1 reader-cache reuse remains admitted; V2 list-layout and retained-state lifecycle gaps feed the warm package. Rich-type and remote-provider admission remain in the existing rich-data/I/O packages, and optional encoding/Bloom/index experiments stay conditional. This is not a measured ShardLoom speedup.
    - Dependabot consolidation, October 24: [#1568](https://github.com/depsilon/shardloom/pull/1568)'s `pyo3-build-config` 0.30.1 and [#1582](https://github.com/depsilon/shardloom/pull/1582)'s Parquet 59.3.1 / ORC 0.9.0 are included in this active acceptance work. PyO3 runtime remains 0.29.3 because Arrow/Python 59.3.1 requires that runtime; the independent build helper only supplies extension-module link arguments.
    - Arrow 60.0.0's partial update in #1582 would introduce incompatible Arrow 58/59/60 boundary types. It is not needed for this intake. Keep it blocked until a coherent Vortex/Arrow/Parquet/Python graph and consumer proof are available; do not add bridges solely to satisfy the bot PR.
    - [x] Pass native/default workspace tests, strict lint, provider rechecks, all-feature/minimal builds and Rust 1.96.0 checks after the ownership repairs.
    - [x] Pass installed Python/CLI identity, 140 native integration tests without skips, and removal checks; retire the unused Arrow/Python patch after capsule and ownership proof.
    - [x] Finish fresh ingestion and one isolated Full43 acceptance on the final matched build; retain the documented minimal-ingest digest path and do not claim an independent full 100-million-row readback.
    - [x] Close superseded Dependabot PRs #1568 and #1582 on October 24 at the maintainer's request; their required changes remain in this active provider-refresh package. The separate grouped-preparation PR #1595 is also closed because its complete change is contained in parity PR #1596.
    - [x] Merge parity PR #1596 without further changes after all 44 checks pass. The October 24 closeout verifies no open PRs remain; merge commit is `d593da49e275dec4f554218e96e99e2b2fbbbde1`.
    - [x] Complete portable replay of both public runs, the recovered modular matrix, fresh-ingest linkage, all 43 query results, installed-wheel proof and 138 validation receipts; reject all eight corruption controls.
    - [x] Merge provider PR #1601 after all 44 checks pass; exact-head review and merge receipts are preserved. Dependabot requirements are incorporated or explicitly blocked above. Check for newly opened PRs at each category closeout.
    - [x] Complete the [October 25 consolidated dependency follow-up](dependency-intake-2026-10-25.md) with item 13 in merged PR #1605: Tokio 1.54.1, prost/prost-derive 0.14.4, and reviewed workflow-action pins. The earlier bot PRs are closed; partial Arrow 60 remains blocked on a coherent provider/format/Python graph.
11. **Warm-source implementation investigated and rejected under the frozen gates:** the [October 25 decision](native-warm-source-reuse-2026-10-24.md#final-finite-decision) records a complete implementation and two 93-call cohorts with correct independent values and exact schemas. Actual source opens fall from 75 to 49, but only one of four physical families passes the benefit gate and Q28 fails a first-use control; measured dictionary insertions and hits are zero. The final candidate passes focused ownership/lifecycle checks, strict native lint and 142 installed-wheel integration tests without skips. Preserve earlier broad-test failures and their focused repairs; final broad candidate acceptance is not claimed. The exact patch is preserved and all experimental runtime/provider/report changes are removed. PR #1603 merged at `b9b842ef` after all 44 checks passed. This completes the finite pre-ingestion investigation without an accepted cache. Variable-width retention remains dependent on ingestion allocation provenance. The earlier separately requested 129-call accepted-runtime characterization remains distinct from this candidate and from ordinary single-pass Full43. The naming pass follows below; CG-1 through CG-23 remain independent.
12. **Public naming and terminology accepted and merged:** the [October 25 acceptance](shardloom-public-naming-2026-10-24.md#october-25-local-acceptance) applies ShardLoom's unified-engine identity across README, package descriptions, website, field guide, interactive diagrams, API/help copy, human reports and benchmark display names. Actual format/fidelity, lifecycle and measurement distinctions remain explicit. Reports distinguish planned work from observed preparation/reuse, execution and completed output; errors lead with the problem and recovery step. Stable callable/command identifiers, machine schemas and historical evidence remain intact. Required default Rust checks pass with 3,256 tests; selected native suites pass 1,117; Python discovery passes 790 with 26 existing opt-in/environment skips. API/export and website checks, desktop/mobile review and actual CLI observations pass. The unchanged quickstart passes against the retained accepted wheel, not a newly rebuilt local naming wheel. PR #1604 merges at `3239ade0` after all 44 checks pass and review is clear; no repository PR remains open at that closeout. This closes the terminology pass, not broader support, connected-programming work, CG gates or publication.
13. **Full-ingest ownership transfer accepted and merged in PR #1605:** the [October 25 decision](native-ingest-ownership-preparation-2026-10-24.md#october-25-retention-and-consumer-decision) retains 61.2% fewer copied bytes and independently verified byte-identical output by explicit maintainer choice. The frozen 3% ingest-speed gate remains failed. The combined runtime passes installed-package and broad native/default checks, portable replay with 21 corruption controls, and one isolated Full43 at 46.973255495 engine seconds. The completed ledger preserves all earlier observations. PR #1605 merges as `167ac248ba662ae7967a7801995e9b160b17bae5` after the CI revision passes all 57 checks; no repeatable ingest-speedup, package publication or CG closure is claimed.
14. **Consolidated dependency follow-up accepted in the same merge:** the [October 25 intake](dependency-intake-2026-10-25.md) records the source/license-reviewed Tokio/prost and workflow-pin changes, native/default/MSRV/installed-package proof and original audit warnings. Partial Arrow 60 remains blocked until a coherent provider/format/Python graph is available. The completed ledger records acceptance; item 15 began next and is now closed as dropped.
15. **Complete-workflow work elimination — closed, whole batch dropped:** after the combined candidate Full43 failed the frozen regression gate, the maintainer dropped all item 15 runtime changes and every unstarted item 15 branch/package, including shared branches, guarded decorrelation, keep-data-moving and setup work. The runtime is restored to main `167ac248ba662ae7967a7801995e9b160b17bae5`. Earlier counted-join and fused-measure mechanism passes are historical evidence only, not retained-runtime claims. The [October 25 drop report](../benchmarks/native-workflow-drop-2026-10-25.md) records the candidate, restored-binary and fresh-main observations; the cause was not isolated. Item 16 and the subsequent 1.0.0 train are also complete. No item 15 work may be restarted unchanged without a new maintainer decision.
16. **Ingestion representation reuse and batch/window scheduling — closed without a runtime change:** the [October 25 decision](../benchmarks/native-ingest-window-decision-2026-10-25.md) records one isolated latest-main ingestion at 49.303 engine seconds, exact byte identity with the independently validated accepted output, and the unchanged runtime's Full43 at 47.889862794 engine seconds. Source review confirms existing dictionary/schema hints, large-source string views and shared bounded scheduling; no new candidate has established complete-ingest benefit. The maintainer requests advancing the version bump train if nothing worthwhile is established. This closes the investigation before new implementation or a candidate comparison; it does not prove optimal scheduling or reject all future mechanisms. **The subsequent 1.0.0 train is complete**, with source/package validation, GitHub → TestPyPI → PyPI → Homebrew proofs, merged documentation, public-site checks and generated-file cleanup in the [publication record](../release/v1.0.0-publication-verification.md). The dropped item 15 stays out; connected programming and universal I/O retain their subsequent order.
17. **Connected programming model complete and merged:** [PR #1610](https://github.com/depsilon/shardloom/pull/1610) merges as `c287ba45` after both review corrections and all 54 hosted checks pass. The [acceptance](../benchmarks/native-connected-programming-2026-10-26.md) and [completed ledger](phased-execution-completed-ledger.md) retain the local/native/package/Full43 evidence, original failures and cleanup. The preceding documentation PR #1609 merges as `931bf814` with all 57 checks passing. Item 20 inherits this shared lazy/native foundation; no new package publication or CG closure is claimed.
18. **Universal I/O has passed its scoped local acceptance.** The shared direct-source and writer paths cover CLI SQL, embedded workflows, Python SQL, DataFrames and typed native plans. The r17 matrix binds the r8 runtime and replays all 9,633 observations, including preparation/reopen, rich values, multi-output writes and complete readbacks. The maintainer accepted the original r8 timing tradeoff for integration. The original timing screens and remaining format limits are recorded in the [portable replay and gap disposition](native-local-io-portable-replay-2026-11-02.md).
    - **Local table-reader scope.** The November 1 expansion added explicit local Iceberg, Delta and Hudi snapshot profiles through the shared native source, resource and adaptive owners. The [read-only contract](native-local-table-readers-2026-11-02.md) defines supported schemas, file layouts, row visibility, generation checks and deterministic refusal cases. Catalogs, remote providers, table commits and platform integration retain their separate owners under CG-9/CG-18/CG-20/CG-21.
    - **Local table readers accepted and merged November 2.** The [finite reader profiles](native-local-table-readers-2026-11-02.md) cover local Iceberg v1/v2, Delta JSON/classic checkpoints and Hudi v8/v9 Copy-on-Write through all five native interfaces. The final matrix, including review corrections for Iceberg identity partitions/deletes and narrow Delta checkpoint values, passes 275 complete queries, nine writes/readbacks and ownership/refusal controls; default/native checks pass 3,311/6,857 tests, and the installed wheel passes all 299 tests without skips. PR #1645 merges as `9cd723df` after all 58 hosted checks pass. Both reported review findings are fixed; automated re-review was still running at merge, so review is not recorded as cleared. Catalogs, remote execution, table writes and unadmitted format/type states remain explicit exclusions. SQLite and spreadsheet workbooks remain inventoried adjacent gaps. Original failed attempts, identities and review evidence remain preserved.
    - **Combined documentation and site acceptance.** The ordinary five-interface example, literal table and connected examples, generated API documents, 21-page website and desktop/mobile browser checks pass. The public guide identifies the published 1.0.0 artifacts and the source-only additions. The [documentation acceptance](../release/v1.1.0-documentation-refresh.md) records the checks and original failures.
    - **1.1.0 source milestone.** The source version follows items 18 and 23, local table readers, preparation/query investigations and documentation acceptance. The local package passes clean installation, all 303 native tests and uninstall. The [milestone notes](../release/v1.1.0-release-notes.md) identify the source, platform and compatibility scope. Publication has a separate authorization and channel-proof sequence.
19. **Rich-data lifecycle support follows universal I/O:** the [October 24 addition](native-rich-data-lifecycle-2026-10-24.md) makes vectors/embeddings, tensors, nested values and actual binary payloads part of ordinary native data workflows. The maintainer's clarification treats baseline rich columns as competitive completeness against established Polars/Spark/DuckDB capabilities. Deliver dense-vector, inline-binary and nested-value fidelity first; accept managed/external binary-object ownership and lazy access separately, then tensor metadata, sparse/multiple/quantized/lower-precision representations, and shared exact vector expressions. Verify a mixed import → retain → select/filter/join → stream/spill → write → separate-process reopen → export workload, including complete bytes, metadata, resource pressure and shared-owner cleanup. Measure avoidable payload reads, copies, decoding and materialization before making efficiency claims. Extend the preceding I/O package with mappings for newly admitted rich types. Model generation, OCR/media interpretation and ANN indexes remain separate optional capabilities; existing report-only contracts do not count as implementation.
20. **Broad analytical surface and performance program is active:** the [October 26 contract](native-broad-query-program-2026-10-26.md) expands [everyday analytical completion](#everyday-analytical-completion) around a 1M-row fact-table family, typed generated workloads, strict correctness, actual execution diagnostics, neighboring queries and held-out validation. Extend the existing shared native runtime and preserve all five public interfaces; keep adapters thin and workload definitions reusable. The initial 347-case native and single-observation Polars baseline is complete and its foundation merged in PR #1611 as `4d25a06e`. The [first universal source-demand work unit](native-source-demand-2026-10-26.md), starting with Parquet, is accepted and merged in #1612 at `81ab0a4d`, with frozen first-use gates, all 347 corrected Parquet cases, required runtime/package checks and portable evidence. The [October 27 completion](../benchmarks/native-parquet-demand-completion-2026-10-27.md) is locally accepted with complete results, required gates and 185 installed-package tests; the observed native engine total improves from 50.877676708 to 34.960427343 seconds. Neither unit is released, and original competitor observations remain unchanged. Statistics/richer aggregation, temporal fidelity, numeric semantics, recursive composition and explicit batch functions retain their earlier priority and six real-workflow obligations. Existing joins/windows/pivots/sets/subqueries/nested data are foundations, not presumed gaps. Other-engine testing and repeated comparisons remain deferred until the expanded ShardLoom surface is tested. Targeted family tests drive this work; ClickBench protects established behavior. Connectors, rich I/O and larger transactional/live/distributed milestones retain their existing owners.
21. **Real Foundry integration follows everyday analytical completion and precedes AI workflows:** the [October 25 handoff](native-foundry-integration-2026-10-25.md) attaches three working deliverables to existing RFC 0036 and packaging owners: a pinned installed native package with real transform/output readback, a scalable multi-file dataset and native writer adapter, then incremental and Foundry-managed Iceberg integration. The compact-structure addition attaches logical delta maintenance to that third deliverable and existing CG-17/CG-22 state owners: begin with explicit changes and a narrow exact aggregate/join family; prove source identity, retained state, retractions, recovery and consistent state/output publication against full recomputation. This is distinct from warm caches and the rejected whole-file refresh adapter, and platform snapshot/append support does not imply a changelog. Use the native Conda package for Foundry and verify the actual Linux ABI. The separate CLI client remains available for command-line deployments. Foundry hosts the job; ShardLoom computes through ordinary SQL/DataFrame APIs. Preserve snapshot/read-mode identity, global multi-file semantics, explicit resources/spill, schema fidelity and failure-safe output transactions. A small Arrow bridge starts deployment proof; realistic multi-file join/aggregation, independent readback and deliberate failed publication establish adapter acceptance. Whole-table Arrow materialization is not the bulk-data design. Managed Iceberg's documented single-node Arrow interface does not require a standalone Iceberg scanner first and does not imply support for every external virtual table. Keep real-enrollment proof explicit, Mac timing separate, publication separately authorized, and SDK/Compute Module/S3 extensions behind the three deliverables. Foundry remains an optional package, with its implementation now requested in this queue; CG-18/20/21/23 remain independent acceptance gates.
    - **November 8 route and serverless addition.** Native packages in ordinary single-node transforms are the primary Foundry route. BYOC is a packaging alternative, authorized external workers retain a separate orchestration boundary, and Compute Modules are optional serving work. Shared dataset/adapter and artifact contracts must work without Compute Modules or a running REST service. The [serverless package](native-serverless-execution-2026-11-08.md) follows active item 19 with portable worker/durable-artifact foundations, then proves one explicitly selected host and the policy/selective-access stages before AI workflows. Host selection does not preselect Compute Modules. No duplicate phase/gate ID, current remote capability or real-platform acceptance is implied.
    - **Handoff after Foundry and queued serverless acceptance.** Carry the rich-data and Foundry compatibility notes, installed-package identity, durable-artifact/host proof and routing evidence into item 22. The November 2 maintainer update removes the automatic version bump at this handoff.
22. **AI data workflows follow Foundry integration:** the [October 24 AI-data package](native-ai-data-workflows-2026-10-24.md) connects the queued rich types and shared execution model to typed model-ready batches, streaming then indexed loaders, persisted fitted feature state, exact filtered vector retrieval, then lexical/hybrid retrieval and an optional compact-vector investigation. Reuse native results in PyTorch/Hugging Face adapters; preserve arbitrary sample order and duplicates, epoch generations, worker partitioning, ownership and resource limits. Point-in-time features must respect effective and availability times. Exact eligible-population search precedes optional lossy candidate representations; rescoring does not establish global exactness. Agent inspection/execution reuses existing APIs and bounded result handles. Batch inference remains a later explicit model boundary, while GPU implementation is optional. Validate complete mixed workflows and feature-specific throughput, memory, fidelity and retrieval quality; Full43 is only a regression check. This requested package extends earlier owners without a separate AI engine or a claim that current upstream features are already available through the pinned provider.
    - **Version milestone: 1.3.0 minor bump after AI data workflow acceptance.** Prepare the version and release evidence for that completed scope; optional breadth stays outside the active queue.
23. **Shared adaptive execution has passed its declared owner and interface gates.** The runtime applies caller ceilings across admitted source, operator, spill, sink and queue owners. The [completion record](#engine-wide-adaptive-execution) links the five-interface matrix and the combined documentation/package milestone. Item 23 is a roadmap item. CG-23 retains its independent remote-API obligations.
24. Keep additional breadth and extensions of completed conditional investigations in the [optional backlog](#optional-breadth-backlog). Do not automatically start it when the earlier stages finish. There is no delivery commitment, and optional work does not block required-area acceptance or a separately authorized release.

Preserve the seventeen finite conditional decisions, both accepted follow-ups,
original failed samples, rejected mechanisms and unchanged prospective gates.
Do not rerun rejected mechanisms unchanged. Fixed-count and known-bound
fractional sampling extensions, first-use summaries, deeper traversal, wider
prepared families and remote clients are optional unless a named comparison gap
justifies them. Existing exact sampling semantics and payload-observation rules
remain protected by their [accepted contract](native-sampling-population-spill-2026-10-19.md).
The completed nullable-layout/cleanup/UAT and public/API/spill foundations remain
in their existing ledgers and PRs. The October 21 authorization covered the
v0.7.0 train after the merged format correction. The October 25 instruction
now authorizes the 1.0.0 train after item 16; later trains still require their
own maintainer authorization.

**October 30 maintainer queue update:** finish item 20's active performance work,
including explicit existing-Top-K execution costs, predicate attribution and
multiway/composed intermediate-movement checks in the
[performance continuation](native-analytical-completion-2026-10-27.md#performance-candidates-after-composition-acceptance).
Item 18 must carry the retained shared performance capabilities across all
supported format inputs, outputs, mixed-source and source-to-sink combinations,
with actual adapter admission and complete readback. Its own acceptance remains
before the 1.1.0 milestone. After item 19, execute the separately versioned
[expanded analytical testing and benchmarking campaign](native-broad-query-program-2026-10-26.md#october-30-coverage-expansion-after-item-19)
using the existing harness, before item 21 Foundry work. The November 2
maintainer update removes the intermediate version bump after item 21. The order recorded on November 2 was
**20 → 18 → 23 → preparation/query and source/preparation strategy investigations → cleanup and final isolated measurement → README/documentation/field-guide/website refresh → 1.1.0 milestone → saved-envelope optimization investigation → 19 → expanded coverage/benchmark acceptance → 21 →
22 → post-AI version checkpoint (planned 1.3.0)**. The frozen 347 cases and their timing
history stay unchanged. The November 3 campaign decision above brings released
analytical coverage forward ahead of item 19. Targeted correctness and acceptance for current work are
not deferred; publication still requires separate authorization.

**November 2 pre-refresh investigation addition:** after the current integration
and applicable broader-local-format acceptance, investigate the five supplied
[preparation/query opportunities](native-preparation-query-investigations-2026-11-02.md)
before the README/documentation/field-guide/website refresh, which remains before
the version bump. Prioritize a cohesive first batch of committed checksum-proof
reuse, sparse Zstd frame indexing and accurate derived-helper contracts. Then
evaluate shared-allocation handoff after residual-copy attribution and exact
dictionary frequencies after physical-coverage and complete-workflow cost proof.
Retain existing owners, user ceilings, independent validation and no fallback.
Keep creation, publication and first Full43 engine totals separate and combined;
the supplied timing breakdown is context, not attribution or a speedup forecast.
These are investigations with explicit implementation/disposition gates, not
five presumed optimizations. The later November 2 sequencing correction brings
the distinct source/preparation-strategy investigation into the same pre-measurement
work, followed by any justified cleanup. The active
decision-evidence development and separately authorized one-pass 347-case
performance check continue; this queue addition starts no new ingestion or
Full43 execution and grants no publication authorization.

**November 2 source/preparation investigation, brought forward:** the maintainer originally scheduled the
[source/preparation strategy investigation](native-source-strategy-investigation-2026-11-02.md)
after the 1.1.0 version bump, then explicitly moved it before the next Full43
measurement together with the optimization investigations and cleanup. Clarify explicit
source investment independently of provider and output selection; use a small
matched direct/general-prepared/specialized-prepared/fresh-preparation comparison
to identify the next shared improvement. Preserve provider eligibility, generation
and resource contracts; enabling spill is not a valid control for forcing a
general provider. Automatic preparation requires a later cost/permission decision.
The original 347 history and the larger post-item-19 coverage campaign remain
separate. Current correctness checks continue; the authorized ingest-plus-Vortex
Full43 run waits for the combined investigation dispositions, cleanup and final
build. No publication authorization is added.

**October 30 Full43 deferral:** do not execute another Full43 pass until item 18's
universal I/O work and format/interface acceptance are complete. This replaces
earlier prospective Full43 requirements at item-20 integration boundaries.
Continue the required targeted, workspace, public, installed-package and frozen
347-case candidate checks. Preserve all completed Full43 observations, including
the October 30 direct-Parquet result, and verify saved evidence without rerunning
queries. Full43 remains a later regression check; it cannot certify item 18's
missing format, mixed-source, output and large-write coverage.

**October 30 additional optimization queue:** the trusted Rust/Python
batch-function unit is accepted and merged in #1628. Work through both supplied reviews in the
[shared-owner continuation](native-shared-owner-optimizations-2026-10-30.md),
still inside item 20. The single-predicate mask experiment is dropped after a
complete 347-case result of 12.199579628 engine seconds against 12.055132613;
candidate source is removed and the accepted baseline is unchanged. Grouped-cost
attribution is complete; compact grouped-state access is retained and merged
in #1630 at 11.997152207 engine seconds, with all 57 hosted checks passing.
The adjacent-read experiment is dropped at
12.028866368 seconds, with accepted sources restored and all evidence preserved.
Its record is merged in #1631 as `e56cc37d` after all 57 hosted checks pass.
The [ordered-input experiment](../benchmarks/native-ordered-inputs-2026-10-31.md)
is retained locally after both complete gates pass: 347 queries at
**11.979219492 engine seconds** and 48 supplemental workflows at
**0.920503372 engine seconds**. The analytical baseline advances; PR #1632
merges as `6e413dcc` after all 57 hosted checks pass, with verified closeout.
No Full43 is run.
The typed-comparison experiment is dropped: the complete 347 total increases
to **12.086481459 engine seconds**, despite a lower supplemental 48 total.
The [October 31 maintainer screen](native-shared-owner-optimizations-2026-10-30.md#october-31-maintainer-pruning-decision)
removes likely marginal proposals without requiring implementation or timing.
The active pool now has five areas: source/expression work, joins/correlated
subqueries, spill/lookup, owned capture and exact quantiles. Check for material
removable work before admitting each candidate. Preserve the original gates,
complete observations and unchanged 347 regression denominator.
This extends item 20; it does not advance Full43 or the post-item-19 campaign.
The initial October 31 maintainer instruction batches all remaining retained
optimizations into one implementation/build/validation unit and one final
comparison campaign, replacing the per-candidate build and timing sequence.
Keep correctness and activation controls for each owner; judge performance for
the complete batch, with the unchanged 347 cohort and declared supplemental
coverage for spill, residual/correlated joins, quantiles and other unexercised paths.
The subsequent October 31 clarification requires execution choices to adapt
within the caller's memory/CPU ceiling. The batch's first accepted-runtime
supplemental attempt exposed unconditional whole-footer Parquet admission before
adaptive operators could run. Keep its failed observations and original grants;
correct the shared metadata ownership boundary and audit the current batch's
resource decisions before resuming comparisons. Do not add per-case grant
exceptions or automatic increases to the user's ceiling.
The subsequent request schedules the broader integration as item 23 immediately
after universal I/O. Complete the active batch's demonstrated correctness/resource
repair now; do not expand it into item 23 or treat that narrow repair as global
dynamic-execution acceptance.
The complete ten-owner batch subsequently misses its original combined gate:
347 cases increase to **12.387645581 engine seconds**, while 80 supplemental
workflows improve from **40.838371451** to **27.771706382** on the shared
metadata-corrected reference. Preserve that rejection and all complete results.
The latest maintainer instruction now selects only **B6 correlated membership
and B9 capture/replay**, removing the other eight optimizations while keeping
the metadata correctness repair. Follow the [reduced-composition contract](native-performance-batch-2026-10-31.md#selective-retention-after-the-complete-batch):
verify exact source reduction, rerun the applicable shared correctness gates,
and measure one new candidate pass of each unchanged cohort against the saved
references. This is a new prospective composition, not retroactive acceptance
of the original batch. The [reduced candidate now passes both gates](../benchmarks/native-performance-batch-2026-10-31.md):
31.669017456 versus 40.838371451 engine seconds for 80 workflows, and
11.978234339 versus 11.979219492 for 347 queries. The latter is effectively flat,
passing the binary rule by 0.000985153 seconds in one observation. Exact source
reduction, native/default checks, public-format controls and 286 installed-package
tests pass. Retain B6/B9 and the metadata repair; the other eight owners remain
dropped. This closes the selection/comparison work locally; all 28 corruption
controls, isolated source-only replay and verified artifact retirement pass.
Hosted checks, review and merge retain their integration gates. Connector/refresh completion, remaining
item-20 acceptance, item 18 and the subsequent item 23 retain their own scope.

The current implementation remains the RFC 0044 native execution program. Prior R3 cleanup is recorded in the completed ledger; this reconciliation adds no phase IDs and does not bypass an active cleanup dependency. CG-1 through CG-23 remain independent evidence gates.

The latest maintainer instruction after the direct-Parquet Full43 follow-up
authorizes merging the validated shared-execution checkpoint in PR #1619 and
continuing item 20 in subsequent cohesive PRs as needed. It supersedes the earlier
October 28 hold-open instruction; it does not mark the remaining checklist or
whole-program combined acceptance complete. Preserve logical commits and
prospective validation checkpoints. Item 18 and the subsequent 1.1.0 release
retain their separate scope and sequence.

The October 22 maintainer instruction was to finish the required work and gated
investigations above, with one isolated standard Full43 pass after each coherent
implementation; the October 30 hold above now supersedes that execution cadence.
Optional items stay deferred. The subsequently frozen
independent Full43 reference exposes two differences in prior native results:
large-integer average accumulation and regex-domain grouping. Their
[required correctness correction](native-independent-full43-correctness-2026-10-22.md)
precedes new performance mechanisms. Independent native/reference Full43 parity
now passes all 381 rows in the [retained acceptance](../benchmarks/native-independent-full43-2026-10-22.md).
The Q29 rewrite-admission correction restores the native dictionary path; its
single isolated pass records **49.953164785 engine seconds**. Preserve the
stopped and slower observations. The corrected-runtime 22-task refresh now passes
all 704 comparisons, with its post-cohort interruption and five-cohort continuation
retained. PR #1589 integration and the subsequent finite region prerequisite
decision are recorded above; the finite PGO drop and subsequent polish direction
are recorded above and in the completed ledger.

The [reconciliation](native-roadmap-reconciliation-2026-10-18.md) and
[CPU intake](native-cpu-investigations-2026-10-18.md) retain their historical
37-required/21-conditional classification. All 58 child IDs and 14 canonical
owners remain traceable. Current placement is **15 scoped required-contract
rows, five scheduled prerequisite/investigation rows, and 38 optional rows**.
The optional rows comprise 22 former breadth requirements and 16 extensions of
finite conditional decisions. These counts describe scope placement, not new
implementation projects, completed capabilities or a PR forecast.

### Engine-wide adaptive execution

- [x] **Item 23 — apply shared adaptive execution within caller ceilings.**
  PRs [#1643](https://github.com/depsilon/shardloom/pull/1643) and
  [#1644](https://github.com/depsilon/shardloom/pull/1644) integrate the native
  continuations and typed decision evidence. The eleven-owner matrix covers
  source metadata and readers, conversion, stateful operators, spill/replay,
  result delivery, writers, fanout and bounded queues. Complete-result controls
  exercise all five public interfaces across admitted formats and grants.
  [Owner and interface acceptance](native-adaptive-acceptance-2026-11-02.md).
- The matrix retains tested physical/semantic limits, advisory decisions and
  named-owner accounting boundaries. Its 298 focused controls, 3,311 default
  and 6,833 enabled workspace tests, 292 installed tests and 260-operation
  public matrix pass. The requested dynamic baseline and later checkpoints
  keep their measured runtime identities.
- The final shared documentation, executable examples and saved I/O evidence
  have passed their local gates. The 1.1.0 package has its own clean-build and
  installed-wheel proof. The completed ledger carries the scoped acceptance
  detail. [Documentation](../release/v1.1.0-documentation-refresh.md) ·
  [I/O replay](native-local-io-portable-replay-2026-11-02.md) ·
  [Source milestone](../release/v1.1.0-release-notes.md).

### Version 1.0.0 train

- [x] `RELEASE-1.0.0` package the accepted runtime through #1605 and close the
  maintainer-requested selected-channel train before item 17.
  - V1 scope classification: `required_for_v1` for this explicitly requested
    release train; this queue identifier adds no engine or capability requirement.
  - Source: RFC 0024, the selected-channel contract and October 25 authorization.
  - ShardLoom technique review: preserve dynamic admission, capillary work units,
    PulseWeave and metadata-first runtime behavior; use timing-surface separation
    and evidence-tier controls to keep source measurements distinct from package
    and publication proofs. No new execution mechanism is part of the bump.
  - [x] Close items 15 and 16 with their original observations and exact runtime
    restoration; no dropped candidate enters the release.
  - [x] Synchronize Cargo, Python and website package versions; regenerate API
    source identities and write scoped [release/migration notes](../release/v1.0.0-release-notes.md).
  - [x] Validate the exact source, native/default checks, installed package,
    no-fallback boundaries, checksums, SBOM and provenance.
  - [x] Complete hosted source checks and review, then publish and independently
    prove GitHub, TestPyPI, PyPI and Homebrew in that order.
  - [x] Advance published-version contracts and current documentation only after
    the corresponding channel proofs exist; verify the public site and cleanup.
  - The [completed publication record](../release/v1.0.0-publication-verification.md)
    binds the release to source `99d62ae3d10117720206463a27527a936623d182`.
    Documentation PR #1607 passes all 57 checks; its merged source passes all 54
    checks. The deployed site matches 18 HTML pages and 37 resources exactly;
    desktop/mobile navigation and search pass. Verified generated-file cleanup
    retains the tested 1.0.0 runtime, current data and all compact results.
  - The October 25 request authorizes this established version train. It does
    not close unfinished capability/production/CG gates or authorize additional
    channels. Pre-bump engine observations retain their source and executable
    identities; package publication alone is not a new benchmark.

### Everyday analytical completion

The October 26 maintainer request expands the October 24 targeted review of
#1595 at `16ff752d` into the [broad analytical program](native-broad-query-program-2026-10-26.md).
The earlier source review is not exhaustive execution proof. Use the existing
RFC 0044 native engine, RFC 0021 expressions/reducers, RFC 0033 workflows and the
relevant type, memory, extension and commit contracts. Keep CG-1 through CG-23
visible and independent; this implementation does not automatically close them.

- [ ] **Item 20: shared analytical breadth, semantics and performance**
  - The [current execution checklist](#current-execution) owns the next
    shared changes. The December 11 [design and acceptance tests](native-execution-design-review-2026-12-11.md)
    apply to both capability and performance work. Keep one planner and
    executor behind thin user-surface and I/O adapters.
  - Source: the October 24 completion requirements below and the October 26
    [program contract](native-broad-query-program-2026-10-26.md), including the
    maintainer's five-interface parity and shared/modular implementation requirements.
  - Current state: item 17 and the existing shared-provider families are accepted.
    The [strict corpus foundation and initial 347-case 1M observation](../benchmarks/native-broad-query-2026-10-26.md)
    are implemented with local native/package and portable evidence acceptance;
    hosted acceptance is complete in #1611 at `4d25a06e`. New
    analytical capabilities and the broader item-20 completion remain unfinished.
    This is requested post-1.0 implementation, not a retroactive release blocker.
    The November 17 [shared incorporation contract](native-shared-capability-incorporation-2026-11-17.md)
    merged in #1699 for the recorded scope. Completed item 23 remains
    accepted in its existing scope.
  - Intake review: existing parity, ordinary CTEs/parameters and harness guards
    are reused; new breadth and strict semantics are accepted; connectors retain
    their owners; one Polars comparison per selected case is now authorized for
    prioritization, with other engines deferred; rejected mechanisms stay dropped.
  - ShardLoom technique review: reuse metadata-first providers, PulseWeave/capillary
    scheduling, dynamic resource admission and evidence tiers. Measure their actual
    work through existing owners before adding a new strategy. Keep timing surfaces
    separate and Vortex-native input/output explicit.
  - **Two unfinished tracks remain inside item 20:** capability/workflow completion
    and the performance checklist immediately below. Capability PRs do not close
    the performance track. Both use the same source, operator and result owners.
  - **Direct-Parquet aggregation and early join-filter follow-on (`2026-11-25`):**
    anchored against `dd7b441998430aebbcf61bbb3879cc54c339d0af` and **merged** in
    [PR #1722](https://github.com/depsilon/shardloom/pull/1722) at
    `04ad4b6d1ea1f12200b6bbd9bdb82e5ad5827bf3` (crediting existing
    `E2E-FIX-01`, `E2E-PERF-02`, `E2E-PERF-04`, `E2E-PERF-05A`,
    `join_aggregate`, and Chrysalis `PR #1699` — see
    [design note](native-direct-parquet-agg-runtime-filter-2026-11-25.md) and
    [benchmark record](../benchmarks/native-direct-parquet-agg-runtime-filter-2026-11-25.md)):
    - **Track A1 — Demanded Parquet concurrency:** admitted multi-row-group demanded
      Parquet work (`demanded.rs` + `local_primitive_relational_batch_input.rs`
      + `local_primitive_relational_batch_parallel.rs`) onto
      `ResidentVortexSession::shared_compute_pool` within the shared
      `max_parallelism` and `LiveMemoryPool` envelope with explicit ordered
      delivery when order-sensitive consumers require it, bounded WIP, replay
      fidelity, and explicit single-thread declines.
    - **Track A2 — Durable aggregate-state lifetime:** persisted contiguous-range
      worker-local typed `Aggregate` state across `8,192`-row decoder batches and
      merged in strict monotonic range order (`0..M-1`) via `Aggregate::merge_from`
      to preserve global first-seen group order, while declining order-sensitive
      `Float` `SUM`/`AVG` onto ordered parallel decode -> serial
      `Aggregate::consume`.
    - **Track B1 — Early Parquet key-first filtering before payload decode:**
      pushed admitted `ProbeRuntimeFilter` (`empty_build`, `key_predicate`,
      `ProbeBloomFilter`) through key-only decode -> exact native predicate +
      `Batch::hash` evaluation -> exact `RowSelection` payload decode
      when demanded-domain validation guarantees permit skipping payload rows,
      while gating early filtering on `!all_covered` and keeping Chrysalis
      complete-extent publication conservative (`ticket = None` on filtered
      selections; reuse complete Chrysalis coverage without Parquet decode).
    - **Track B2 — `join_aggregate` early filter propagation:** projected
      completed dimension `ProbeRuntimeFilter`s through `stage.probe`
      (`origin.source == 0`) to `self.fact` via `prepared.run_with_probe_filters`
      on both direct unique-key aggregation and duplicate/representation
      fallback paths (`fact_probe_filter_target`, `stage_validation_infallible`,
      and `fact_chunk_subranges`).
    - **Local complete-cohort result (engine time only):** all 14 frozen
      Parquet/Vortex/IPC queries passed oracle verification with
      `fallback_attempted = false` and strictly lower `engine_execution_seconds`
      (cold CLI `1.933791543s -> 0.949083623s`, `-50.92%`; warm resident
      `1.915099168s -> 0.921524043s`, `-51.88%`; Python embedded smoke `3/3`
      passed; isolated installed-wheel suite `493/493` passed).
    - **Scope boundaries preserved:** November 16 retired campaigns and their
      observations are preserved untouched; no blanket physical-reader, spill,
      reuse, scale, `Full43`, or `full10k` campaign is reopened, and
      Chrysalis/Resonance/`PulseWeave`/portable-serverless/Foundry dispositions
      remain unchanged.
  - **Source-aware engine performance program (`2026-11-26`, Orders 1–5
    locally retained, further layout and scheduling changes deferred):** anchored against
    `04ad4b6d1ea1f12200b6bbd9bdb82e5ad5827bf3` (`PR #1722`; see
    [architecture note](native-source-aware-engine-2026-11-26.md) and
    [benchmark record](../benchmarks/native-source-aware-engine-2026-11-26.md)):
    - **Completed — Order 1 (`.vortex` `FileKernel` projection unwrap &
      pushdown):** unwraps projection-only `NodeKind::FileKernel` nodes so
      selective filters and join `ProbeRuntimeFilter`s push directly into
      native `.vortex` scans without dropping `file_pruning` evidence.
    - **Completed — Order 2 (wrapped Parquet Stage-1 `RowSelection`,
      Bloom, dictionary domain, & Chrysalis flat-buffer gate):** extends
      Stage-1 key-only decoding and exact `RowSelection` + filter-masked
      Bloom to Hive/`union_by_name` Parquet manifests (sorted physical leaf
      mapping in `early_filter.rs` + flat owned scalar `Constant` retention
      in `resident_memory_owned_intake.rs`), dictionary key-domain probe
      admission, and conservative flat-buffer Chrysalis retention gating.
    - **Completed — Order 3 (`RowSet` `EpochDomainMap` & `RowIndex::entry_hash`
      reuse):** caches dictionary group ordinals across batches using an owned
      `LiveMemoryPool`-reserved dictionary snapshot for `<= 8,192` domains (and
      transient intra-batch slots for bounded larger domains) without retaining
      input buffer leases across batches, and reuses stored `entry_hash` across
      hash merges and set interning.
    - **Completed — Order 4 (borrowed `DistinctMeasureRows`, `canonical_slots`,
      & `numeric_reuse`):** executes borrowed `COUNT(DISTINCT)` tracking,
      canonical `SUM`/`AVG`/`CountDistinct` slot updates, and `record_copy`
      allocation avoidance.
    - **Order 5 is complete.** One controller schedules source and operator
      work for Parquet, Vortex and `OwnedArraySource`. Float `SUM` and `AVG`
      keep one operator worker. The [retained join](../../shardloom-vortex/src/local_primitives/native_relational_join.rs)
      now shares its completed build across all six keyed join kinds. Workers
      share match state when an outer join requires it. The earlier separate
      `SealedJoin` is historical. The [direct consumer](../../shardloom-vortex/src/local_primitive_relational_join_aggregate.rs)
      supplies multiple measures to `Aggregate::consume_matches`. Certificates
      record `native_relational_source_workers` and `native_relational_operator_workers`.
      Python exposes `Result.source_workers` and `Result.operator_workers`.
    - **Local complete-cohort result (engine time only):** all 24 frozen
      Parquet/Vortex/wrapper queries pass oracle verification with
      `fallback_attempted = false`, `external_engine_invoked = false`, and
      strictly lower `engine_execution_seconds` (cold CLI `1.977699s -> 1.555910s`,
      `-21.33%`; warm resident `1.893275s -> 1.553449s`, `-17.95%`; Python
      embedded smoke `4/4` passed; isolated installed-wheel suite `494/494`
      passed with `0` failures, `0` errors, and `0` skipped).
    - **December 12 review of Orders 6 and 7.** Retain the grant correction.
      Reopen writer layout only for attributable repeated reads. Reopen
      scheduling only for measured contention in an admitted pipeline.
      The [decision record](native-execution-design-review-2026-12-11.md#make-resource-ownership-and-adaptation-real)
      preserves the earlier experiments and the external requirements.
  - **Exact DISTINCT and aggregate follow-through (`2026-11-26`, scoped performance acceptance):**
    the maintainer's four-query 5M-row feedback motivates a bounded extension of
    the merged source-aware owners at `9074900d6`; see the
    [design and acceptance contract](native-exact-distinct-follow-through-2026-11-26.md).
    The reported approximately 4% geometric-mean regression and the 17.51%
    increase in the sum of supplied medians remain external observations with
    their original Arrow-inclusive boundary, not newly verified engine clocks.
    - Execution checklist:
      - [x] Implement exact scalar/grouped `COUNT(DISTINCT)` partial-set union
        with reserved group-ordinal remapping and canonical leader reuse.
      - [x] Reuse original-width dictionary-code visitors and selected-domain
        validity cardinality for scalar `COUNT(column)`.
      - [x] Add semantic, source-parity, worker-admission and ownership controls;
        preserve serial float `SUM`/`AVG` and nested-distinct declines.
      - [x] Complete local exact-result, resource, ownership and no-fallback
        validation for the declared 16-case Parquet/Vortex affected-owner cohort.
      - [x] Complete hosted optimized-native validation: 4,589 passed, 42
        pre-existing ignored, complete 4,631-test ownership/coverage gate passed.
      - [x] Complete installed-wheel proofs and their final acceptance gate on
        Linux Python 3.10/3.13 and macOS Python 3.13: each lane passes 494 binding
        and 13 observation tests with no failures, errors or skips.
      - [x] Freeze the affected-owner SQL/input/reference/runtime identities and
        apply the complete-cohort engine-time retain/drop gate, retaining both
        the rejected first candidate and the accepted changed second candidate.
      - [ ] Freeze the supplied four-query SQL/input/reference/runtime identities
        and apply the complete-cohort engine-time retain/drop gate.
    - ShardLoom technique review: reuse native exact sets, Vortex masks and
      dictionary codes, bounded capillary ranges, shared `ComputePool` and
      current PulseWeave limits. No new feedback controller, scheduler, input
      alias retention, spill capability or external executor is introduced.
    - **Performance disposition:** initial runtime `adb8afca` rejected at
      `27.995989544s -> 28.535106007s` (+1.9257%). Revised runtime `fb9d5266`
      isolates the merge's generic row adapter to restore the inspected serial
      DISTINCT specialization and is accepted for the identical declared cohort
      at `28.984249626s -> 27.509523405s` (-5.0880%); all 128 complete typed
      Arrow results pass in each comparison. See the
      [complete result record](../benchmarks/native-exact-distinct-cohort-2026-11-26.md)
      and draft [PR #1724](https://github.com/depsilon/shardloom/pull/1724).
      Grouped parallel state raises reserved allocation peak (about 326 MB to
      769 MB) within the admitted 2 GiB grant; CPU cost also rises. Every case
      regression remains recorded, including the +2.38% Vortex subtotal and
      +6.60% Parquet string `SELECT DISTINCT`. This does not reproduce or close
      the supplied four-query competitor gap. The December 12 decision on Orders 6 and 7 stands.
      CG-1 through CG-23 retain their existing status.
    Historically, the October 29 maintainer ordering was to finish
    the active recursive/materialized composition unit and its acceptance, then
    run the seven performance candidates before explicit batch-function work.
    Those candidates and the follow-through are merged in #1626/#1627. The
    [trusted Rust/Python batch-function unit](native-application-batch-functions-2026-10-30.md)
    is accepted and merged in #1628 at `b6883adc`, with all 57 hosted checks,
    the review correction and 283 installed-package tests with no skips. The
    [closeout](../benchmarks/evidence/native-application-batch-closeout-2026-10-30/closeout.json)
    preserves the exact tested source and completed-artifact retirement. The
    October 30 additional shared-owner queue is now active. Its first
    [single-predicate-mask experiment](../benchmarks/native-single-predicate-masks-2026-10-30.md)
    is dropped under the complete-cohort rule, with all correctness results and
    failures preserved; #1629 and its 57 hosted checks are complete. The
    [grouped-cost attribution](../benchmarks/native-grouped-cost-2026-10-31.md)
    is complete and defers general worker routing for this workload. The
    [compact grouped-state candidate](../benchmarks/native-grouped-state-access-2026-10-31.md)
    is retained at **11.997152207 engine seconds**, against the prior
    12.055132613 seconds, with all 347 complete results matching. It is merged
    in #1630 as `3b4c7d92` after all 57 hosted checks pass, with verified
    superseded-artifact retirement. The [adjacent-read experiment](../benchmarks/native-adjacent-parquet-reads-2026-10-31.md)
    is dropped at **12.028866368 engine seconds** with all complete results
    matching; accepted sources and the **11.997152207-second** baseline are
    restored. Its record is merged in #1631 as `e56cc37d` after all 57 hosted
    checks pass, with [hosted closeout evidence](../benchmarks/evidence/native-adjacent-parquet-reads-closeout-2026-10-31/closeout.json).
    The subsequent [ordered-input candidate](../benchmarks/native-ordered-inputs-2026-10-31.md)
    is retained locally at **11.979219492 engine seconds** for the same 347
    complete results. Its separately frozen 48-workflow gate also passes at
    **0.920503372 engine seconds**, versus 1.307041040. The new analytical
    baseline is 11.979219492. PR #1632 merges as `6e413dcc` after all 57 hosted
    checks pass, with verified generated-artifact retirement and closeout.
    The subsequent typed-comparison candidate loses its original complete-cohort
    gate at 12.086481459 engine seconds; accepted sources are restored. The
    October 31 pruning decision closes likely marginal proposals and keeps the
    five source/expression, join/subquery, spill/lookup, capture and quantile
    areas only while material removable work remains credible.
    This pruned shared-owner work remains within item 20
    and before the later connector/refresh package; the under-10 target remains open.
    This supersedes the earlier capabilities-first ordering. Status reports must show both tracks;
    none of this performance work moves into items 18/19 or the optional queue.
  - **Remaining performance checklist:** the
    [supplied review and admission contracts](native-analytical-completion-2026-10-27.md#performance-candidates-after-composition-acceptance)
    cover seven candidates. All seven experiments have local dispositions
    in the [shared-performance record](native-shared-performance-2026-10-29.md);
    the combined 347-query checkpoint, one direct-Parquet Full43 observation and
    portable/source-only replay for candidates 1–6 are complete. Candidate 7's
    local and portable acceptance is complete. The subsequent performance
    follow-through and isolated source-only replay are also complete. Hosted
    integration passes all 57 checks and merges in #1627 at `65be06c9`.
    Candidates 1–6 are merged in #1626 at `67a83dd4`.
    - [x] Evaluate Top-K propagation through direct-column projections: dropped
      after a higher complete engine total; the mechanism stays dropped.
    - [x] Propagate downstream column demand through joins: retained locally,
      preserving keys, predicate dependencies and exact match multiplicity.
    - [x] Extend controlled reader-to-native transfer at the shared intake owner:
      retained locally with copied/transferred-byte and retained-capacity proof.
    - [x] Rank at the generation-bound source before wide/nested payload reads:
      retained locally with actual selected row-group chunk reads and explicit
      two-phase validation scope.
    - [x] Evaluate inline singleton entries in the shared membership index:
      retained locally at **13.433815339 engine seconds** for all 347 cases.
      Duplicate/NULL/sparse behavior stays exact; dense directories were an
      unselected alternative, not an additional required experiment.
    - [x] Prepare string and temporal kernels once per batch, compute requested
      temporal components, and keep numeric literal operands scalar: retained
      locally at **13.274446547 engine seconds** for all 347 cases, with both
      flagged grouped-arithmetic regressions preserved in the acceptance record.
    - [x] Evaluate measure-specific mixed aggregate state and eligible floating
      extrema traversal sharing with exact completed-domain validation proof:
      retained locally at **13.132505915 engine seconds**, against the combined
      review baseline's **13.368176384**. All 347 complete results match; every
      case/family movement remains recorded.
    - [x] Measure existing explicit materialization against repeated consumption:
      ten separate workload pairs and 66 semantic actions complete; ordinary and
      materialized costs, including one-consumer and spill costs, remain separate
      from the 347-case acceptance total.
    - [x] Bind numeric keys and K row locations within bounded ordering: retained
      locally at **12.055132613 engine seconds** against **13.132505915**. All 347
      results match; two flagged grouped cases remain recorded.
    - [x] Measure successive join output buffers and source lifetimes: all 16
      fresh compositions and ten production join controls pass. Selected-row
      handoff remains unadmitted because the current callback allows retention
      and borrowed dictionaries can change the validation domain/error order.
    The [portable follow-through acceptance](../benchmarks/evidence/native-shared-followthrough-2026-10-30/acceptance.json)
    replays both complete cohorts, materialization and join diagnostics without
    executing queries. The [hosted/cleanup closeout](../benchmarks/evidence/native-shared-followthrough-closeout-2026-10-30/closeout.json)
    completes that finite prior queue; the additional October 30 queue remains open. Preserve
    the unchanged 347-query cohort and the under-10-engine-second stretch target.
    After correctness, ownership, resources and no-fallback checks pass, retain a
    lower complete-cohort engine total and drop an unchanged or higher total.
    Keep per-case regressions and original rejected mechanisms visible. Further
    Full43 execution is held until item 18 is complete under the October 30
    decision above; no new benchmark is implied by this queue clarification.
    **Shared-engine boundary:** all admitted formats feed the same ShardLoom-native
    operator, semantics, memory, cancellation and result contracts. Top-K, join
    demand/indexing, expressions and aggregate improvements belong in those shared
    owners. Source-demand and deferred-fetch planning use existing common source
    contracts; each adapter proves the metadata, row identity, read and ownership
    capabilities it supplies. Parquet is the first measured adapter for buffer
    transfer, not a separate compute engine or a requirement that future readers
    use its decoder. Preserve native Vortex encodings rather than forcing inputs
    through Arrow. An adapter lacking an optimization keeps its admitted ordinary
    native path and reports that limitation. Format expansion must pass common
    semantic/ownership/resource conformance plus adapter-specific fidelity checks;
    identical performance or universal current format coverage is not claimed.
  - Execution checklist:
    - [x] Close item 17, merge its PR and documentation prerequisite, and record cleanup.
    - [x] Reconcile the supplied program with existing owners, parity and retain/drop decisions.
    - [x] Extend shared harness modules with typed case contracts, strict result/error
      validation, complete public-interface adapters and corruption controls.
    - [x] Build independently seeded fact/dimension/relationship/edge fixtures and
      verified layout variants, recording observed distributions and logical identities.
      The first 1M observation covers the sorted layout; other layouts retain
      small-fixture identity/readback proof and need larger acceptance later.
    - [x] Review the initial archetypes and generate constrained/boundary/neighboring
      cases, with measured coverage, explicit unsupported targets and held-out partitions.
      All 347 existing executable cases are now discovery data; future held-out
      acceptance requires fresh seeds/layouts/combinations.
    - [x] Run tiny semantics, representative five-interface checks and the initial
      1M ShardLoom baseline; retain family-balanced results, plans, work and failures.
      Native reports preserve available strategies and explicitly unknown counters;
      complete physical-plan and byte instrumentation remain unfinished.
    - [ ] Correct demonstrated shared correctness, reachability, composition,
      repeated-work or algorithm causes using prospective retain/drop gates.
      Apply the October 28 maintainer tradeoff: substantial overall gains can
      outweigh small isolated timing regressions. Preserve their observations
      and assess proportionate follow-up without automatically blocking the
      implementation; correctness and resource/ownership contracts still apply.
    - [ ] Complete the analytical requirements below through shared runtime families,
      preserving the six end-to-end workflows and separate connector ownership.
    - [ ] Validate unchanged reproducers, neighboring/held-out variations, public
      interfaces, unrelated controls and applicable scaling/resource cases.
    - [ ] Retain a compact regression suite and bounded exploration selection;
      update capability/reference docs and require coverage with each new capability.
    - [ ] Complete required workspace/native/package checks, justified ClickBench
      protection, portable evidence review, PR acceptance and ledger movement.
  - Next outcome: a working strict corpus foundation and measured native family
    baseline, followed by shared changes selected from its demonstrated gaps.
    Do not implement per-query or per-interface execution shortcuts.
    The foundation/baseline PR is merged. The maintainer's first
    [universal source-demand work unit, starting with Parquet](native-source-demand-2026-10-26.md)
    is merged in #1612, and Parquet completion is merged in #1613 (`04e7d92a`).
    The October 27 [completion continuation](native-analytical-completion-2026-10-27.md)
    incorporates every remaining analytical, shared-performance, diagnostic and
    acceptance obligation into this active item, followed by the remaining
    file-format and interface-parity work. Preserve shared planning, adapter
    capability contracts and item-18 source/refresh ownership.
    The [aggregate/grouping work unit](../benchmarks/native-analytical-aggregates-2026-10-27.md)
    passes local native, five-interface, workspace, installed-wheel and portable
    checks. Its complete 347-case checkpoint is 31.962394957 engine seconds versus
    34.960427343 previously, with no prospective material-regression flags.
    PR #1614 merged at `690a671e` after all 57 hosted checks passed. This does
    not close the remaining Polars-performance gaps or item 20. The shared
    [numeric and bounded-ordering continuation](../benchmarks/native-shared-analytical-performance-2026-10-27.md)
    is locally accepted with 194 installed-package tests, complete portable replay
    and 18 corruption controls. Its 347-case observation is 28.017558877 engine
    seconds; original individual regression flags and bounded diagnostics remain
    recorded. The borrowed-output candidate is dropped under its frozen gate.
    PR #1615 merged at `5a0b8c0f` after all 57 hosted checks passed. The
    [temporal-fidelity work unit](../benchmarks/native-temporal-fidelity-2026-10-27.md)
    is merged in #1616 at `51cf54fd` after all 57 hosted checks pass, with 6,301
    native tests, 22 public-matrix tests, 199 installed-package tests and portable
    acceptance. The [rich bounded-retention continuation](../benchmarks/native-rich-bounded-retention-2026-10-28.md)
    passes local gates at 27.374316659 engine seconds for 347 cases, compared
    with the fresh temporal baseline's 28.118399295 seconds. The declared
    projection family improves 10.36% with no candidate material flags; 176
    fresh held-out cases, 200 installed-package tests and portable replay pass.
    PR #1617 merged at `328d3bf0` after all 57 hosted checks passed and automated
    review completed without findings. The
    [shared key-lookup continuation](../benchmarks/native-shared-key-lookup-2026-10-28.md)
    passes local gates at 25.508976866 engine seconds for all 347 cases versus
    the reused 27.374316659-second checkpoint. Grouped aggregation improves
    12.44% and DISTINCT 17.39%, with no material regression flags. Complete
    160-case fresh correctness, 201 installed-wheel tests, 23 corruption controls
    and isolated replay pass; PR #1618 merged at `685f16c7` with all 57 checks
    passing and no review findings. The subsequent
    [numeric acceptance](../benchmarks/native-shared-numeric-values-2026-10-28.md)
    retains typed MIN/MAX and independently owned numeric gathering. All 347
    cases and 12,565 rows validate at 23.079365459 engine seconds, with a 9.52%
    whole-cohort reduction and the declared family gate passing in global/grouped
    aggregation and joins. One original case flag remains; its bounded diagnostic
    does not reproduce it. Complete fresh correctness, 202 installed tests,
    30 corruption controls and isolated portable replay pass. Numeric hosted
    acceptance remains separate. Continue the consolidated item-20 completion
    PR, with the expression construction/reuse candidate explicitly dropped
    under its frozen benefit gate. Its unchanged-cohort comparison completed
    347 cases and 12,565 rows at 22.941843204 engine seconds versus the accepted
    numeric baseline of 23.079365459 seconds (0.596% reduction); no declared
    target family reached 10%, and there were no material regression flags.
    Held-out replay passed 160 observations and 3,280,220 result rows. The
    candidate runtime and test changes were removed, restoring the accepted
    numeric implementation, as
    recorded by the expression removal patch and source inventory. The requested
    <=1 engine second for each of the grouped-aggregation, projection and
    combined-join family totals remains a target, not an achieved result; the
    347-case candidate aggregate timing does not establish those family targets.
    The exact short/composite group-key cache is retained for combined acceptance
    at 19.754020577 engine seconds, with grouped aggregation at 6.837246991
    seconds. The subsequent
    [typed complete-payload validation checkpoint](../benchmarks/evidence/native-item20-completion-2026-10-28/payload-validation-disposition.json)
    passes all 347 cases and 12,565 rows at 18.304092867 engine seconds, a 7.34%
    further reduction. Projection improves 13.60% and ordering 22.92%; no
    material case/family flags occur. Focused native checks, strict native lint,
    two five-interface regressions and 160 fresh correctness observations pass.
    Preserve four initial DataFrame declaration failures and their four corrected
    retries; the 156 original successful observations are reused. Full combined
    native/workspace/package, portable and hosted acceptance remain pending.
    The subsequent join-probe/gather-coordinate candidate is dropped under its
    prospective gate: 18.527516365 engine seconds, with only 0.26349% ordinary-join
    and 0.02803% multiway-join improvement. Complete 347-case results and 160 fresh
    correctness observations pass; preserve the original failures, streaming
    clock unavailability and corrected continuations in its
    [disposition](../benchmarks/evidence/native-item20-completion-2026-10-28/join-reuse-disposition.json).
    Both runtime mechanisms are removed; post-removal workspace lint and 3,274
    workspace tests pass. The retained time at that removal stays 18.304092867
    seconds without a new performance observation. The consumer audit finds no count-only grouped
    query in this cohort, so merely extending grouped CountWorkers to batch inputs
    would miss its mixed-aggregate cost. The refreshed seven-case diagnostic
    profile identifies scalar validation of eligible leaves when a rich sibling
    selects the recursive owner. The
    [recursive typed-leaf checkpoint](../benchmarks/evidence/native-item20-completion-2026-10-28/recursive-payload-validation-disposition.json)
    reuses the retained validator after the existing parent masks and selected
    domains are resolved. All 347 cases and 12,565 rows pass at 17.729495249 engine
    seconds: 3.14% complete-cohort reduction and 18.07% projection-family benefit,
    with no material regression flags. Twenty-six native payload checks, strict
    lint, four public regressions and complete replay of 160 fresh observations
    (33,260 result rows) pass. The subsequent
    [validation supplement](../benchmarks/evidence/native-item20-completion-2026-10-28/recursive-payload-validation-followup.json)
    records 5,011 native tests passing (35 existing opt-in tests ignored), strict
    workspace lint and 3,274 passing workspace tests on the same runtime source.
    Combined implementation, installed-package, portable and hosted acceptance
    remain open.
    The next retained [demand-driven hashing checkpoint](../benchmarks/evidence/native-item20-completion-2026-10-28/group-hash-demand-disposition.json)
    validates all 347 cases and 12,565 rows at 17.42942424 engine seconds, 1.69%
    lower overall than 17.729495249. DISTINCT improves 10.80%, passing its frozen
    family-benefit gate with positive overall balance; grouping improves 3.31%.
    No material regression flags occur. Null-equal membership reuses the existing
    exact cache before requesting flat text/binary hashes, while full domain
    validation and all established non-admitted paths remain intact. The final
    189 focused relational tests, strict native lint, four public regressions and
    160 fresh five-interface observations pass (303,260 complete result rows).
    Preserve the corrected lint and missing-Arrow test-launch failures. This is
    a modest single-observation gain, not statistical or causal attribution.
    Full native validation passes 5,015 tests with 35 existing opt-in ignores;
    formatting, strict workspace lint and all 3,274 default workspace tests pass.
    Combined installed-package, portable and hosted acceptance remain open.
    The subsequent [selected-child/direct-decimal validation candidate](../benchmarks/evidence/native-item20-completion-2026-10-28/selected-payload-validation-disposition.json)
    is dropped: 17.670435985 engine seconds for all 347 complete queries versus
    17.42942424, without the frozen family benefit or any material regression
    flags. Four public regressions and 160 fresh five-interface observations
    pass, including 33,260 complete result rows. Preserve its source, original
    observations and failures; remove both optimization mechanisms. Retain the
    independently required malformed-text correction and regression tests.
    Its cost is not isolated by the combined candidate timing; the accepted
    optimization checkpoint at removal is 17.42942424 seconds. The
    [post-removal source validation](../benchmarks/evidence/native-item20-completion-2026-10-28/retained-text-validation.json)
    passes formatting, strict native/workspace lint, 5,016 native tests (35
    existing opt-in ignores) and 3,274 workspace tests. The unchanged provider
    source has 146 passing tests, one existing ignore and strict lint. The
    combined candidate's public/fresh-cohort results do not establish new
    retained-source installed-package acceptance; that combined gate stays open.
    The next [typed numeric expression checkpoint](../benchmarks/evidence/native-item20-completion-2026-10-28/typed-numeric-expression-disposition.json)
    retains same-storage I64/U64/F64 arithmetic and column/literal COALESCE
    construction at **16.249797458 engine seconds** for all 347 queries and
    12,565 complete rows, a 6.77% reduction. Grouped aggregation improves 13.75%
    and global aggregation 21.31%, passing the frozen family-benefit gate.
    One arithmetic-group query adds 0.021396124 seconds while the cohort saves
    1.179626782 seconds; preserve that flag under the proportionate-regression
    policy. No family regression threshold is crossed. The comparison includes
    the previously untimed UTF-8 correctness repair and establishes no cause or
    statistical confidence. Nine focused and 198 relational tests, four public
    regressions, 160 fresh five-interface observations (410,420 result rows),
    formatting, strict native/workspace lint, 5,025 native tests (35 existing
    opt-in ignores) and 3,274 workspace tests pass. The source-linked record
    preserves all failed attempts and the exact candidate patch. Combined
    installed-package, portable and hosted acceptance stay open.
    The [integer-extrema checkpoint](../benchmarks/evidence/native-item20-completion-2026-10-28/integer-extrema-fusion-disposition.json)
    retains shared grouped integer MIN/MAX and eligible COUNT traversal at
    **15.992156898 engine seconds** for all 347 queries and 12,565 rows, saving
    **0.257640560 seconds** with no material regression flags. Ten focused and
    207 relational tests, four public regressions, 160 fresh five-interface
    observations (6,860 result rows), formatting, strict native/workspace lint,
    5,035 native tests (35 existing opt-in ignores) and 3,274 workspace tests
    pass on the measured source. Six original failed attempts remain recorded.
    The [maintainer's gain/loss rule](../benchmarks/evidence/native-item20-completion-2026-10-28/complete-cohort-gain-policy.json)
    supersedes percentage floors: lower complete-cohort engine time ships;
    higher or unchanged drops after correctness/resource checks. This explicitly
    reverses the candidate's original cutoff-only drop without changing its
    frozen protocol or rerunning queries. Advance the retained baseline as gains
    compound. The subsequent
    [current-source recovery](../benchmarks/evidence/native-item20-completion-2026-10-28/positive-gain-recovery-disposition.json)
    retains applicable borrowed variable output and exact expression reuse,
    preserving later numeric and validation improvements. All 347 queries and
    12,565 rows pass at **15.400097157 engine seconds**, saving **0.592059741
    seconds**. Five public regressions, 160 fresh five-interface observations
    (412,220 result rows), 5,045 native tests (35 existing opt-in ignores),
    3,274 workspace tests and strict lint pass. One case adds 0.013006291 engine
    seconds with unchanged physical demands; preserve that flag and the absence
    of family flags. Preserve two zero-test temporal launches and the rejected
    acceptance attempt; the exact calendar-feature test passes. Historical gains
    are not added to this combined measurement. The requested Full43 follow-up
    runs directly on resident original Parquet through the shared source-demand
    path, without ingest or preparation. Its input boundary is distinct from
    historical Vortex-input Full43. Combined package/portable/hosted acceptance
    and the rest of item 20 remain open.
    Direct-Parquet Full43 preserves the first naming-contract interruption and
    a second attempt with Q1–29 validated before Q30 reaches its query deadline;
    neither is a complete timing result. The subsequent
    [mixed-width expression checkpoint](../benchmarks/evidence/native-item20-completion-2026-10-28/mixed-integer-expression-disposition.json)
    retains borrowed typed integer evaluation at **15.180311963 engine seconds**
    for all 347 queries and 12,565 rows, saving **0.219785194 seconds** without
    case or family regression flags. Twelve focused tests, six public regressions,
    160 fresh five-interface checks (248,320 result rows), 5,048 native tests
    (35 existing opt-in ignores), 3,274 workspace tests and strict lint pass.
    The original public-fixture domain refusal and unexecuted held-out binding
    remain recorded; explicit casts and refusal checks pass on unchanged binaries.
    A small 90-SUM scale check passes. Fresh isolated Full43 and combined item-20
    acceptance remain required.
    The third direct-Parquet pass validates Q1–32 before Q33 refuses aggregate
    storage growth under the unchanged memory limit. Its
    [incomplete record](../benchmarks/evidence/native-item20-completion-2026-10-28/full43-direct-parquet-incomplete-r3.json)
    preserves the 271 completed rows and has no Full43 total. The subsequent
    [compact grouped-state correction](../benchmarks/evidence/native-item20-completion-2026-10-28/compact-group-disposition.json)
    reuses leased pages for large grouped COUNT/SUM/AVG state, retaining existing
    arithmetic, key ordinals and resource limits. The original Q33 now passes at
    **66.174310876 engine seconds**. All nine focused tests, seven public regressions,
    160 fresh five-interface observations (1,584,120 complete rows), 5,057 native
    tests (35 existing ignores), 3,274 workspace tests, formatting and strict lint
    pass. The unchanged 347-case result is **15.304317834 engine seconds**, a
    **0.124005871-second loss** against the preceding checkpoint; its optimization
    benefit gate fails. Retain this required memory correction without a speedup
    claim, preserving both offline validation-helper corrections and every saved
    observation. The subsequent
    [current-runtime UAT](../benchmarks/native-analytical-checkpoint-2026-10-28.md)
    passes all 43 direct-Parquet queries and 381 complete rows at
    **651.558161209 engine seconds**, one execution each, with no ingest or
    prepared-input writes. Independent saved-result/clock replay, original input
    identity and process cleanup pass. The identical current runtime passes 207
    installed-wheel integration tests without skips and verifies uninstall.
    Historical prepared-Vortex Full43 observations retain their different input
    boundary; this is no matched speedup/regression ratio. The source trace shows
    demanded Parquet batches use shared relational execution while eligible
    prepared Vortex plans can select additional encoded file strategies. Carry
    source-aware provider reachability, format decoding, metadata pushdown and
    preparation/reuse attribution into the next measured work unit; do not assume
    the entire gap is I/O or require ingest for correct direct execution.
    The October 28 maintainer follow-up prioritizes measured shared grouping,
    projection and join costs, then shared-intermediate reuse and plan traversal
    where source and workload evidence warrants them. Recursive CTEs and structural
    limit removal retain their capability/scalability scope; do not assume they
    accelerate the current cohort. This priority preserves every remaining
    capability, workflow and combined-acceptance requirement.
    The October 29 maintainer instruction now completes the remaining capability
    areas and their acceptance before returning to those performance experiments.
    The [time-series continuation](native-time-series-completion-2026-10-29.md)
    begins with as-of joins over the shared native join, ordering and spill owners.
    The [calendar-window continuation](../benchmarks/native-calendar-windows-2026-10-29.md)
    now passes local conformance, resource and ownership acceptance across all
    five interfaces. The [temporal-grid continuation](../benchmarks/native-time-grid-2026-10-29.md)
    now passes local resampling, gap-fill and interpolation acceptance, including
    280 five-interface executions, 8,520 complete rows, real native spill and
    streamed-source failure/ownership checks. Numeric, composition, batch-function,
    diagnostics, installed-package and combined item-20 acceptance remain open.
    The [explicit-decimal continuation](../benchmarks/native-decimal-output-2026-10-29.md)
    now passes six public tests with 250 five-interface executions and 2,695
    complete rows, real native-spill/failure acceptance, and 223 installed-wheel
    integration tests. It adds per-operation precision/scale/rounding and proves
    explicit widened-integer SUM without changing ordinary arithmetic defaults.
    The [floating-domain continuation](../benchmarks/native-float-policy-2026-10-29.md)
    passes 22 public tests with 530 five-interface executions, 4,155 complete
    five-interface rows and actual native spill for grouped/window/pivot and
    duplicate-selection results. Native/default workspace checks and all 245
    installed-package tests pass. Strict remains the default; extended policy
    distinguishes NULL from NaN and preserves carried F32/F64 bits. The review
    correction covers assignment-policy propagation and composable classifiers;
    the original acceptance snapshot and later correction are retained separately. Composition,
    batch-function, diagnostics, the seven performance candidates above and
    combined item-20 acceptance remain open.
    The existing 347-query checkpoint is unchanged during this capability work.
    The latest maintainer instruction closes PR #1619 at this validated checkpoint
    and continues the remaining item-20 work in subsequent cohesive PRs. Retain the dropped
    counted-join, fused-measure and retained-output decisions. The later
    maintainer gain/loss decision reopens cutoff-only borrowed-output and
    expression drops for current-source integration and acceptance.
    This sequence does not replace the wider temporal/time-series,
    rich-aggregate, numeric, composition, batch-function, diagnostics, or
    format/interface obligations.
    Incremental persistence remains deferred; this does not close the broader
    capability and operator-performance obligations above.
  - Acceptance: complete typed results/errors and native certificates at applicable
    interfaces; measured coverage and resources; visible unsupported/failed cases;
    preserved original observations and existing behavior. Case counts alone do not pass.
  - Verification: focused Python/Rust tests for affected owners, real five-surface
    requests, dataset/readback and corruption controls, then `cargo fmt --all -- --check`,
    `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace --all-targets`
    and applicable native/installed-package gates at cohesive boundaries.
  - Boundary: the explicit single-run Polars baseline is external comparison only;
    no hidden fallback, new release, broad superiority claim or implicit CG closure.
    Every ShardLoom execution preserves `fallback_attempted=false` and
    `external_engine_invoked=false`. Other-engine comparisons require the later
    completed-surface stage and are not a prerequisite to developing this corpus.

The priority order below applies to the added completion requirements. Items
already owned by connected programming or universal I/O stay with those packages.
The latest October 29 override inserts item 20's seven performance candidates
after acceptance of the active recursive/materialized composition unit and
before priority 5, explicit batch-function integration. The numeric and temporal
units already delivered keep their acceptance obligations; no open package is
marked complete by this resequencing.

The October 30 follow-up adds the [shared-owner candidate queue](native-shared-owner-optimizations-2026-10-30.md)
after the accepted priority-5 unit and before priority 6. It includes both supplied
reviews, their mechanism/scaling controls and explicit retained/dropped decisions.
The October 31 maintainer pruning decision screens out likely marginal candidates
without implementation or another benchmark. The remaining five owner areas in
that queue precede priority 6; correctness and capability obligations are unchanged.

| Priority | Completion package | Implementation and acceptance contract |
| --- | --- | --- |
| 1 | Statistics and richer aggregation | Extend shared update/merge/finalize, memory, native spill and window integration with sample/population variance and standard deviation, covariance, correlation, median and exact quantiles. Specify null pairs, small samples, numerical stability, merge behavior and exact quantile interpolation. Exact quantiles require separately admitted state, not variance's fixed-size state. Then add exact SUM/AVG DISTINCT, ordered first/last, values at minimum/maximum keys, list and string aggregates, reusing existing distinct/window/pivot machinery where sound. Approximate quantiles/sketches remain explicitly approximate later functions. |
| 2 | Temporal fidelity and time-series workflows | Preserve timestamp units and timezone identity, time-of-day, durations and calendar intervals from ingestion through comparisons, grouping, casts, serialization and reopen. Complete parsing, formatting, truncation, conversion and arithmetic in shared SQL/DataFrame semantics. Distinguish instant conversion from wall-clock reinterpretation and specify ambiguous/nonexistent local times. Verify dedicated as-of, calendar/time-based rolling, resampling, gap filling and interpolation first, then implement missing behavior through existing joins/windows. Specify ordering, ties, tolerance, nulls, group boundaries and timezone effects; row-count windows do not establish calendar-window support. |
| 3 | SQL/DataFrame composition and parameters | Preserve the [connected programming package](native-connected-programming-model-2026-10-24.md), scoped named plans, nested ordinary WITH scopes, typed parameters and column-name lists. The [recursive/materialized continuation](native-recursive-composition-2026-10-29.md) now passes local complete-value, five-interface, pressure/failure, common-conformance and installed-wheel acceptance; hosted PR acceptance remains pending. It adds action-owned materialization and bounded native frontier iteration, including finite-cycle UNION semantics. GROUPING SETS, ROLLUP/CUBE, aggregate FILTER and ordered aggregates use existing shared providers. Broader combined item-20 acceptance remains open. |
| 4 | Numeric-domain and rich-type fidelity | Define NaN, positive/negative infinity and signed-zero behavior across observation, equality, sorting, grouping, reductions, serialization and validation, preserving a strict caller-selectable policy. Keep NaN distinct from null. Add explicit decimal precision/scale/rounding choices alongside exact behavior, and an exact widened-integer SUM contract separately from floating AVG. Coordinate with [rich-data lifecycle](native-rich-data-lifecycle-2026-10-24.md); carrying a value without observing it is distinct from implementing its arithmetic. |
| 5 | Explicit batch-function integration | The [trusted Rust/Python application boundary](native-application-batch-functions-2026-10-30.md#hosted-integration-and-cleanup) is accepted and merged in #1628 with all 57 hosted checks and 283 installed-package tests passing. It declares exact schemas, rowwise/null/determinism/effect policy, errors, cancellation, independent ownership and resource limits under RFCs 0011/0023. Prefer native expressions where sufficient. Stock CLI callback transport and general/plugin UDFs remain blocked; no built-in-function performance claim is made. |
| 6 | Complete remote/table connectors and safe refresh | Extend the [universal-I/O package](native-universal-io-performance-coverage-2026-10-24.md), retaining immediate local writer work first. A selected workflow must authenticate → discover schema → read selected data → execute natively → publish safely, with credentials, ranges, retries and generation checks. Implement safe replacement/refresh before append/upsert against a defined table contract; broader transactions follow their separate persistence/recovery contract. |

The merged foundation contains the six-function reducer family in
[`native_relational_aggregate.rs`](../../shardloom-vortex/src/local_primitives/native_relational_aggregate.rs),
the COUNT-only DISTINCT admission in
[`sql_native_relational.rs`](../../shardloom-cli/src/sql_native_relational.rs),
and date-days/timezone-free microsecond recognition in
[`native_temporal.rs`](../../shardloom-vortex/src/native_temporal.rs).
The active [analytical implementation](native-analytical-completion-2026-10-27.md)
now extends reductions and windows with moments, paired statistics, exact
quantiles, additive DISTINCT, ordered selectors, collections and aggregate
FILTER. Their focused native and five-interface evidence is recorded there;
the wider item-20 acceptance remains open.
The merged [native declaration binder](../../shardloom-cli/src/sql_native_relation_declaration.rs)
implements scoped ordinary CTEs, column lists and typed parameters using shared
plan references and resource admission. The locally accepted
[composition continuation](../benchmarks/native-recursive-composition-2026-10-29.md)
adds recursive frontier execution and explicit action-owned `MATERIALIZED`
relations through those same native plans; `NOT MATERIALIZED` uses ordinary
bound references. Nonlinear, mutual and correlated retained definitions remain
explicitly unsupported. Shared nondecimal
SUM/AVG finalize as floating values; under the default strict policy the reducer
rejects non-finite sums, and
[`native_decimal_reduce.rs`](../../shardloom-vortex/src/local_primitives/native_decimal_reduce.rs)
rejects averages that would discard fractional digits. This does not imply all
opaque payload movement observes or rejects every non-finite value. The
[as-of implementation](native-time-series-completion-2026-10-29.md) adds exact
direction, tolerance, duplicate/NULL and resource semantics across the public
interfaces. The [calendar-window implementation](../benchmarks/native-calendar-windows-2026-10-29.md)
adds exact elapsed/calendar RANGE semantics and retreating-boundary spill.
The [temporal-grid implementation](../benchmarks/native-time-grid-2026-10-29.md)
adds anchored fixed/calendar resampling, bounded per-partition gap filling and
ordered forward/backward/linear filling with shared resident/spilled owners.
The [explicit-decimal implementation](native-decimal-output-2026-10-29.md) adds
caller-selected precision, scale and six rounding modes to native scalar
arithmetic and Decimal128 additive/continuous-quantile reducers and windows.
Its result rounding occurs once after exact accumulation or interpolation;
ordinary declarations retain their existing domains. The
[floating-domain implementation](native-float-policy-2026-10-29.md) adds immutable
strict/extended session policy, bit-preserving F32/F64 carriage, normalized
analytical identity, classification and nonfinite-aware reducers/windows through
the existing native owners. Its [acceptance record](../benchmarks/native-float-policy-2026-10-29.md)
covers public interfaces, actual spill, corrected NaN-payload regressions,
native/default checks and installed-package acceptance.
The broader SQL aggregate combinations, remaining composition and combined acceptance
above retain their remaining implementation and conformance obligations.

Use **six small end-to-end workloads**, extending existing conformance tooling:
a per-fund statistical summary; an entity/currency as-of valuation join;
a timezone-aware daily report across daylight-saving transitions;
a nested multi-CTE parameterized query; a custom batch transformation;
and safe refresh of an existing dataset. Verify complete values/types and
independent readback, plus applicable pressure/spill, cancellation, changed-source
and publication failures. Exercise equivalent SQL/DataFrame declarations and
mixed rich payloads where relevant. Scale only the selected resource or benefit
case; do not create another exhaustive status matrix or substitute ClickBench
for feature-specific acceptance.

Remove structural ceilings by implementing scalable mechanisms: iterative
traversal, shared plan references, checked sizing and resource-based admission.
The current [native plan](../../shardloom-cli/src/native_runtime_plan.rs) depth
24, [nested schema](../../shardloom-vortex/src/native_payload_schema.rs)
depth 24 and CTE name/text bounds are concrete test boundaries, not permanent
exclusions of legitimate deep workflows. The
[wide-schema delivery](native-wide-schema-2026-11-09.md) replaces nested width,
expanded logical-node and metadata-estimate ceilings with shared memory
admission, including binding, execution, output, reopening and cleanup proof.
Recursive plan/expression and deep schema traversal remain open.

Persistent transactional tables, durable continuous processing and distributed
execution remain separate larger milestones under their existing table/commit,
CG-10 and CG-22 contracts. Temporary views do not establish persistent tables;
finite batch streaming does not establish durable unbounded streams; local
parallel workers do not establish multiple-machine execution. Keep these goals
visible without making them prerequisites for completing the local engine.

Official comparison references checked for this addition include
[DuckDB statistical/ordered aggregates](https://duckdb.org/docs/lts/sql/functions/aggregates),
[Polars timezone operations](https://docs.pola.rs/user-guide/transformations/time-series/timezones/),
[Polars calendar grouping](https://docs.pola.rs/user-guide/transformations/time-series/rolling/),
[DuckDB recursive CTEs](https://duckdb.org/docs/lts/sql/query_syntax/with) and
[DuckDB explicit Python/Arrow function boundaries](https://www.duckdb.org/docs/current/clients/python/function).
These establish comparison targets, not ShardLoom support or permission for an
external engine fallback. Recheck pinned providers and exact semantics before
implementation and freeze finite correctness/resource/benefit gates.


### How a competitive requirement is decided

Use a complete task that a user would otherwise run on an alternative compute
engine. Record the selected baseline and supported equivalent, exact input and
result semantics, scale, resource policy, and the ShardLoom gap. Start from the
current [Full43 procedure](../skills/benchmarking.md#local-end-to-end-observations),
the [traditional analytics declarations](../../benchmarks/traditional_analytics/workloads.py)
and supported public workflows. These sources define comparison tasks; their
existence does not prove parity with every engine or feature.

The required rows below protect correct complete results, native Vortex
fidelity, no fallback, safe existing writes, ownership, declared resource/support
limits and credible comparisons for that selected scope. Existing source-bound
evidence may satisfy them. Audit an actual missing guarantee before adding code;
do not widen a scoped guarantee into a whole-process memory promise or an
unbounded cross-product of types, operators and destinations.

Internal techniques such as more worker families, metadata summaries, constant
key pruning or another cache are replaceable means. They become required work
only when evidence shows a selected comparative task cannot meet its accepted
contract without a change. Capability addition is not required to be a speedup,
but correctness alone does not excuse a material regression. Any newly proposed
scope must meet this same decision rule; unknown parity remains unproven.

### Competitive prerequisites and four investigations

These are the already requested prerequisite and investigation stages, after
required comparative gaps and before optional breadth. A narrow dependency on
local reduction does not require every optional `PERF-04` state or worker
extension. A new region mechanism remains subject to a measured opportunity,
provider review, correctness/resource proof and its prospective retain/drop gate.
A missing or no-signal prerequisite leaves the dependent experiment blocked;
it does not force a broader implementation campaign.

| Prerequisite work, after required comparative gaps | Existing owners | Acceptance before dependent investigation |
| --- | --- | --- |
| Independent natural-region execution | `PERF-03.regions`, with `PERF-03.providers` and `PERF-03.mixed_load` | Review the pinned Vortex provider and a materially different design; prove immutable generation identity, complete coverage, original batch boundaries, bounded admission under one CPU/memory grant, skew progress, ordered handoff, cancellation and drain. Preserve earlier rejections and pass a frozen complete-operation/control gate before retention. |
| Exact region-local reduction | Region extensions of `PERF-04.workers`, `PERF-04.states` and `PERF-04.semantics` | Integrate admitted states with the retained region mechanism; prove complete keys, NULLs, integer overflow, floating evaluation policy, source identity and deterministic merge under skew and the declared worker counts. No lossy local Top-K or hidden second worker pool. |
| Region and preparation cost evidence | `PERF-01.attribution`, prerequisite portion of `PERF-09.design`, `PERF-12.comparisons` | Bind region geometry to actual pruning, encoded computation, materialization and merge work, with separate preparation/ingest/storage/query costs. Cover small, wide-text, large-numeric, dictionary-heavy, unknown-row-count and constrained-memory cases. Collect the runtime basis before selecting a preparation policy. |
| Current instruction/dispatch attribution | `PERF-01.attribution`, prerequisite portion of `PERF-13.pgo` | Attribute material current-source costs to native callers/operators/types with valid counter scope, negative controls and complete raw records. Historical whole-process counts do not select a training corpus. A no-signal finding is a recorded prerequisite outcome, not a completed PGO trial. |

The [October 22 baseline attribution](../benchmarks/native-current-attribution-2026-10-22.md)
supplies the current-source diagnostic. The [scalar-region decision](../benchmarks/native-scalar-regions-2026-10-22.md)
rejects the finite mechanism and restores that exact baseline, preserving the
attribution's source binding. The region-dependent investigations below remain
blocked; the [separate PGO investigation](../benchmarks/native-pgo-2026-10-23.md)
is closed with a drop. Refresh selected-path attribution
when an accepted change affects it. The finite evidence is recorded in the ledger.

The four investigation contracts and current dependency outcomes are:

1. `PERF-10.ordered_candidates` — blocked after region rejection: exact local candidates and bounded global merge
   before payload access, including full multi-keys, NULL order, ties, offset/limit
   and absolute source identity.
2. `PERF-09.design` — blocked after region rejection: compare joint preparation/layout choices using the accepted
   runtime cost evidence and all varied input/control families.
3. `PERF-12.topology` — blocked after region rejection: compare the newly admitted mechanism across safe
   current/coarse/small/medium/large modes on the same immutable 100M-row input,
   preserving the original 129-call coverage and independent held-out controls.
4. `PERF-13.pgo` — finite drop recorded October 23: fresh matched builds,
   representative training, complete query and held-out evaluation, pressure and
   installed-package checks pass. The control ingest fails the unchanged byte
   gate against a reference prepared at different parallelism; three ingests are
   unrun, and complete-workflow benefit and break-even are unavailable. ThinLTO
   remains the default. The completed ledger records this finite decision.

The [region prerequisite review](native-region-dependent-prerequisites-2026-10-20.md)
and [PGO prerequisite review](native-pgo-prerequisite-decision-2026-10-20.md)
remain historical evidence. The October 22 region result updates the first
three dependencies and settles the region decision before PGO. Sequencing the work
does not satisfy those gates, reopen rejected mechanisms unchanged, promote PGO,
or authorize a release. Keep all CG-1 through CG-23 and the no-fallback,
Vortex-native, explicit-effects contracts intact.

### Common implementation and acceptance contract

- Source and scope: use each owner’s governing RFC/provider review and the current code, tests and completed ledger. Check Vortex-native providers before inventing an abstraction; public front doors converge on shared native plan/state/sink contracts.
- ShardLoom technique review: evaluate PulseWeave, capillary work units, dynamic admission/work shaping, metadata-first work avoidance, late materialization, timing-surface separation and evidence tiers for each concrete family. Record actual activation; descriptor fields alone are not execution proof.
- Evidence and acceptance: exact complete values, logical types, NULL/bag/order semantics, source identity, resource credits, cancellation/failure/cleanup and actual work/copy/decode counters. Preserve `fallback_attempted=false` and `external_engine_invoked=false`; Vortex stays the native persistence target and compatibility formats remain explicit translation boundaries.
- Performance: freeze current workload, mechanism, samples, controls and retain/drop threshold before timing. The latest prospective speed target is at least 2% of complete-workload engine time, subject to correctness, repeatability and resource/control gates. Do not relax historical gates, combine unrelated gains or infer a whole-engine gain from a focused cohort. Routine Full43 timing is the sum of `engine_execution_seconds` for one call to each query.
- Verification: run the [owner-specific commands and named evidence outputs](native-roadmap-verification-contracts-2026-10-18.md), add exact regression selectors for new behavior, and reject zero-test results. Run `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace --all-targets` for nontrivial implementation, plus applicable native/provider/public matrices. Complete Full43/format acceptance at coherent batch boundaries under local storage/process guards.
- User-visible surfaces: shared CLI/Python/SQL/DataFrame behavior, native/compatibility outputs, diagnostics/certificates, documented support and workload evidence. Align affected docs/site/capabilities and hosted installed-wheel checks before claiming integration.
- Non-goals and claims: no fallback engines, unapproved effects/dependencies, package publication, global-RSS promises, or unsupported superiority/production claims. `claim_gate_status=not_claim_grade` until the corresponding workload and release gates pass.
- Ledger rule: close a finite substep only with implementation/diagnostics, tests and linked acceptance. Move completed narrative to the completed ledger; leave broader owners open. Scheduled conditional work remains pending its evidence. Optional backlog rows are deferred choices, not required obligations or completed capabilities.

### Required contracts and scheduled investigation owners

Owner descriptions retain historical context. Only their explicitly scoped required
rows and the scheduled prerequisite/investigation rows authorize current work.
Optional extensions do not expand those requirements.

- [ ] `PERF-01` attribute observed regressions and substantiate comparison evidence.
  - V1 scope classification: `required_for_v1`.
  - Source: RFC 0044; performance-attribution-and-execution-structure.md; native-drop-review-2026-10-18.md.
  - Current state: Fresh-source ingestion, Full43, separate engine/result/transport clocks and several measured optimization campaigns already exist. Internal overlapping work and the legacy numeric bridge still need scoped attribution.
  - Dependencies: Cross-cutting: freeze the opportunity and gate before each performance candidate; accompany every implementation family below.
  - Implementation scope: Shared timing/certificate helpers, source_backed_encoded_execution.rs, local_primitives.rs, benchmark reports and public evidence.
  - ShardLoom technique review: apply the common contract above to these shared owners; retain actual activation, resource and avoided-work evidence.
  - Execution checklist:
    - [ ] `PERF-01.attribution` **Required for the selected workload contract.** Diagnose measured regressions and support comparison claims with current-source engine/operator attribution and controls. Preserve all samples and distinguish overlapping work from engine elapsed time. An attribution project needs a named performance question; it is not an obligation to instrument every operator.

  - Optional extensions: `PERF-01.numeric_bridge` are in the bottom backlog and do not block this required scope.
  - Next outcome: Resolve or verify a concrete gap within the required contract above; preserve the separate gates for any scheduled investigation. Optional extensions do not block acceptance.
  - Acceptance/verification: the common contract and [PERF-01 commands, acceptance records and evidence filenames](native-roadmap-verification-contracts-2026-10-18.md#perf-01); preserve the family/protocol controls above and original experiment gates in the reconciliation.

- [ ] `PERF-03` verify resource ownership and scheduling for declared workloads.
  - V1 scope classification: `required_for_v1`.
  - Source: RFCs 0013/0014/0017/0044; native-local-completion-scope-2026-10-07.md; native-query-revisit-2026-10-12.md; native-file-metadata-buffers-2026-10-16.md.
  - Current state: Explicit operation grants, reviewed payload/selection/codec/metadata owners, worker cleanup and the Q24 provider-driver correction are integrated. The source-split inventory is complete. These scoped owners do not establish a process-RSS ceiling or cover all provider allocations.
  - Dependencies: First runtime dependency. Finish concrete ownership gaps before dependent state, topology or writer experiments.
  - Implementation scope: Resource grants, native session/scan/reader/codec owners, ComputePool and AggregateChunkJobs; preparation and writer ownership.
  - ShardLoom technique review: apply the common contract above to these shared owners; retain actual activation, resource and avoided-work evidence.
  - Execution checklist:
    - [ ] `PERF-03.providers` **Required for the selected workload contract.** Close resource-ownership gaps that violate the declared grants of the selected comparison workloads or existing public paths. Preserve actual driver-free sort/filter/projection progress, completed Q24 and filtered-count corrections, allocation-denial cleanup and explicit excluded owners. Additional allocation classes are optional unless a concrete supported-workload gap requires them; native credits do not imply a whole-process RSS ceiling.
    - [ ] `PERF-03.regions` **Conditional.** For a newly justified topology candidate, discover generation-bound natural regions independently of worker count and run them through bounded Capillary admission. Prove complete coverage, original batch boundaries, skew progress, ordered handoff, cancellation and drain before measuring reductions or ordered candidates. The [finite projection-request deferral](native-region-projection-decision-2026-10-20.md) passes exactness and ownership checks but fails three of four actual-read targets; no timing cohort runs. Its copied-binary guard limitation is preserved, experimental code is removed and fresh workspace/native checks pass after a test-only fixture repair. This does not admit a new topology or local reduction; a materially different mechanism requires a new protocol.
      The later [scalar-region consumer candidate](../benchmarks/native-scalar-regions-2026-10-22.md) is also removed: both complete Full43 cohorts miss the frozen benefit gate and the metadata control starts excluded work. Its exact local reduction is not retained. The incomplete held-out cohort and exact baseline restoration remain explicit; no replacement mechanism is admitted.
    - [ ] `PERF-03.mixed_load` **Required for the selected workload contract.** Prove queue admission, state-growth denial, worker reuse and cancellation for the concurrent operations and retained results already supported by the selected public workflows. Keep caller/Python/library retention distinct from native credits. A general multiuser serving platform is outside this requirement.

  - Optional extensions: `PERF-03.codec_preparation` are in the bottom backlog and do not block this required scope.
  - Next outcome: Resolve or verify a concrete gap within the required contract above; preserve the separate gates for any scheduled investigation. Optional extensions do not block acceptance.
  - Acceptance/verification: the common contract and [PERF-03 commands, acceptance records and evidence filenames](native-roadmap-verification-contracts-2026-10-18.md#perf-03); preserve the family/protocol controls above and original experiment gates in the reconciliation.

- [ ] `PERF-06` verify supported native pressure and recovery contracts.
  - V1 scope classification: `required_for_v1`.
  - Source: RFCs 0014/0017/0044; native-local-completion-scope-2026-10-07.md; native-state-structure-campaign-2026-10-07.md.
  - Current state: General aggregate, join, analytic-window and pivot pressure, input replay and finite operator cleanup are accepted. [Finite distinct-set membership](../benchmarks/native-set-membership-spill-2026-10-18.md), [seven relational unary membership/mask variants](../benchmarks/native-unary-membership-spill-2026-10-18.md), [six sampling population variants](../benchmarks/native-sampling-population-spill-2026-10-19.md) and [shared relational subquery predicates](../benchmarks/native-subquery-membership-spill-2026-10-19.md) are locally accepted under explicit spill. Fixed-count and known-bound fractional nonreplacement, legacy standalone unary state and broader recovery remain; replay spill alone does not spill consuming state.
  - Dependencies: After the relevant PERF-03 owner; before broader streaming/type compositions and output recovery depend on it.
  - Implementation scope: Native membership/population consumers, query-run store, operator pressure strategies and owned cleanup/recovery.
  - ShardLoom technique review: apply the common contract above to these shared owners; retain actual activation, resource and avoided-work evidence.
  - Execution checklist:

    - [ ] `PERF-06.recovery` **Required for the selected workload contract.** Prove cancellation, quota exhaustion, corrupt/truncated native runs, source-generation checks and owned cleanup for admitted comparison workloads. Preserve the actual restart or resume guarantee and deterministic failure at unsupported boundaries. New resumable execution and additional spill families require their own comparison need or optional promotion.

  - Optional extensions: `PERF-06.membership`, `PERF-06.strategy`, `PERF-06.rematerialization`, `PERF-06.merge_cost` are in the bottom backlog and do not block this required scope.
  - Next outcome: Resolve or verify a concrete gap within the required contract above; preserve the separate gates for any scheduled investigation. Optional extensions do not block acceptance.
  - Acceptance/verification: the common contract and [PERF-06 commands, acceptance records and evidence filenames](native-roadmap-verification-contracts-2026-10-18.md#perf-06); preserve the family/protocol controls above and original experiment gates in the reconciliation.

- [ ] `PERF-07` protect existing result and publication guarantees.
  - V1 scope classification: `required_for_v1`.
  - Source: RFCs 0013/0017/0044; universal-workflow-completion-2026-10-01.md; native-stream-destinations-2026-10-15.md; native-encoded-interchange-2026-10-12.md.
  - Current state: Owned native arrays, bounded flat aggregate/ordered streams, persisted output preparation, encoded receiving copies, independent native-file producers, all eight local streaming destinations and single-execution fanout are integrated. Remaining family-specific payload avoidance, transfer lifetime and publication recovery need separate proof.
  - Dependencies: After relevant PERF-03/06 owners. Generation-conditional publication follows the current correctness work; transport remains later.
  - Implementation scope: OwnedVortexResultBatch, result streams, native/compatibility writers, retained selections and output transaction owners.
  - ShardLoom technique review: apply the common contract above to these shared owners; retain actual activation, resource and avoided-work evidence.
  - Execution checklist:

    - [ ] `PERF-07.publication` **Required for the selected workload contract.** Make existing local writer and fanout workflows safe under source changes, replacement, cancellation and partial commits. Validate complete input before publication; preserve one execution and retained/spooled ownership. Prove the declared single-file atomicity, reader lifetime and retry/cleanup guarantees; state multi-destination limits explicitly. Safe existing writes remain required when reuse or richer transactions are deferred.

  - Optional extensions: `PERF-07.remaining_arrays`, `PERF-07.transfer_lifetime`, `PERF-07.output_windows` are in the bottom backlog and do not block this required scope.
  - Next outcome: Resolve or verify a concrete gap within the required contract above; preserve the separate gates for any scheduled investigation. Optional extensions do not block acceptance.
  - Acceptance/verification: the common contract and [PERF-07 commands, acceptance records and evidence filenames](native-roadmap-verification-contracts-2026-10-18.md#perf-07); preserve the family/protocol controls above and original experiment gates in the reconciliation.

- [ ] `PERF-10` preserve shared plan semantics and evaluate admitted ordered candidates.
  - V1 scope classification: `required_for_v1`.
  - Source: RFCs 0016/0021/0022/0044; universal-workflow-completion-2026-10-01.md; performance-plan-exhaustion-2026-09-12.md; native-state-structure-campaign-2026-10-07.md.
  - Current state: Typed native operators, owned results, exact reductions and several fused/encoded paths exist. Typed metadata and conservative pruning foundations are real; richer summaries and consumer-wide proof remain. Total-node admission is implemented, while recursive traversal depth remains bounded. The contiguous-range selection candidate was measured and dropped after repeated projection regressions; the corrected cost harness remains, and production selection behavior is restored.
  - Dependencies: PERF-03 for regions/resources; PERF-04 for local reduction before region-local ordered candidates. Semantics and ownership precede cost-based selection.
  - Implementation scope: Shared native plan/binder, metadata pruning, typed kernel selection and aggregate/order/join/window strategies.
  - ShardLoom technique review: apply the common contract above to these shared owners; retain actual activation, resource and avoided-work evidence.
  - Execution checklist:
    - [ ] `PERF-10.contracts` **Required for the selected workload contract.** Preserve equivalent values, logical types, NULL/bag/order semantics, encoding/selection ownership and declared memory behavior across the current comparison workloads and public SQL/Python/DataFrame/CLI surfaces. Use one admitted native lowering where semantics match. Preserve the [accepted public context/result/discovery contract](public-documentation-api-acceptance-2026-10-18.md); new types, deeper plans and additional delivery mechanisms are optional until a named comparison gap requires them.

    - [ ] `PERF-10.ordered_candidates` **Conditional.** After region and local-reduction gates, compare exact region-local ordered candidates with bounded global merge before payload access; cover offset/limit, complete multi-keys, NULL order, ties and absolute source identity. The [dependency review](native-region-dependent-prerequisites-2026-10-20.md) and [October 22 scalar-region rejection](../benchmarks/native-scalar-regions-2026-10-22.md) leave both prerequisites missing. Current array-fed workers do not establish them. No new local-candidate comparison is admitted or credited as completed.

  - Optional extensions: `PERF-10.summaries`, `PERF-10.metadata_consumers`, `PERF-10.fusion_registry`, `PERF-10.constant_keys`, `PERF-10.costs`, `PERF-10.traversal`, `PERF-10.multiway_joins`, `PERF-10.learned_indexes`, `PERF-10.compact_selections`, `PERF-10.predicate_exclusion` are in the bottom backlog and do not block this required scope.
  - Next outcome: Resolve or verify a concrete gap within the required contract above; preserve the separate gates for any scheduled investigation. Optional extensions do not block acceptance.
  - Acceptance/verification: the common contract and [PERF-10 commands, acceptance records and evidence filenames](native-roadmap-verification-contracts-2026-10-18.md#perf-10); preserve the family/protocol controls above and original experiment gates in the reconciliation.

- [ ] `PERF-11` certify declared ingest-to-result envelopes.
  - V1 scope classification: `required_for_v1`.
  - Source: RFCs 0013/0014/0033/0044; universal-workflow-completion-2026-10-01.md; native-stream-input-composition-2026-10-13.md.
  - Current state: Finite single-use/multiple/repeated producers, native replay, cancellable compatibility preparation, generated ranges and rich typed batch intake are accepted. Remaining type/source/operator/destination combinations and declared envelope tails remain.
  - Dependencies: PERF-03/06 owners and PERF-07 publication before broadening dependent compositions; PERF-10 for deeper plans.
  - Implementation scope: Shared input transaction, bounded result streams, source discovery, cancellation and latency harnesses.
  - ShardLoom technique review: apply the common contract above to these shared owners; retain actual activation, resource and avoided-work evidence.
  - Execution checklist:
    - [ ] `PERF-11.envelope` **Required for the selected workload contract.** Validate the declared input/output/memory/queue envelopes of selected public comparison workflows under pressure, cancellation, late input failure and slow consumers. Keep original caller owners and finite completion explicit. Preserve the current supported platform routes, including POSIX batch pipes and Windows bounded collection/writers; new platform or operator combinations are optional.

  - Optional extensions: `PERF-11.latency` are in the bottom backlog and do not block this required scope.
  - Next outcome: Resolve or verify a concrete gap within the required contract above; preserve the separate gates for any scheduled investigation. Optional extensions do not block acceptance.
  - Acceptance/verification: the common contract and [PERF-11 commands, acceptance records and evidence filenames](native-roadmap-verification-contracts-2026-10-18.md#perf-11); preserve the family/protocol controls above and original experiment gates in the reconciliation.

- [ ] `PERF-04` verify admitted aggregate and reduction semantics.
  - V1 scope classification: `required_for_v1`.
  - Source: RFCs 0014/0016/0044; performance-plan-exhaustion-2026-09-12.md; native-local-completion-scope-2026-10-07.md.
  - Current state: Shared jobs/partitions, worker grants and exact non-null UTF8 COUNT partitions exist, including removal of dual histogram/sketch maintenance. Other concrete states and actual operator scheduling are not certified by descriptor-only scheduler tests.
  - Dependencies: PERF-03 ownership first; region-local reduction additionally needs retained topology. Extend concrete states through existing jobs without waiting for a new topology. PERF-06 owns pressure transitions and PERF-05 exact keys.
  - Implementation scope: AggregateChunkJobs, native worker states, deterministic reducers and scheduling observers.
  - ShardLoom technique review: apply the common contract above to these shared owners; retain actual activation, resource and avoided-work evidence.
  - Execution checklist:

    - [ ] `PERF-04.semantics` **Required for the selected workload contract.** Prove stable merge order, complete keys, source identity, NULL/tie/offset/limit behavior, integer overflow and floating evaluation policy for currently admitted states and worker configurations used by comparison workloads. Existing valid evidence can satisfy this requirement. New worker/state families are optional except the exact local-reduction scope needed by an explicitly scheduled investigation.

  - Optional extensions: `PERF-04.workers`, `PERF-04.states`, `PERF-04.utilization` are in the bottom backlog and do not block this required scope.
  - Next outcome: Resolve or verify a concrete gap within the required contract above; preserve the separate gates for any scheduled investigation. Optional extensions do not block acceptance.
  - Acceptance/verification: the common contract and [PERF-04 commands, acceptance records and evidence filenames](native-roadmap-verification-contracts-2026-10-18.md#perf-04); preserve the family/protocol controls above and original experiment gates in the reconciliation.

- [ ] `PERF-05` verify exact key identity and complete results.
  - V1 scope classification: `required_for_v1`.
  - Source: RFCs 0014/0021/0044; native-shared-execution-2026-10-17.md; native-text-aggregation-screen-2026-10-17.md; native-state-structure-campaign-2026-10-07.md.
  - Current state: Several reclaimable string, compound-key, weighted-domain and exact-distinct mechanisms are retained. The generic/direct key transition audit and broader nullable/composite pressure contracts remain.
  - Dependencies: Coordinate with PERF-04 states and PERF-06 pressure; do not revive rejected histogram/sketch or bitmap variants unchanged.
  - Implementation scope: Dictionary domains, owned/interned keys, candidate arenas and compact/general aggregate states.
  - ShardLoom technique review: apply the common contract above to these shared owners; retain actual activation, resource and avoided-work evidence.
  - Execution checklist:
    - [ ] `PERF-05.identity` **Required for the selected workload contract.** Verify exact dictionary-domain equality and owned/interned key identity across generic/direct transitions exercised by the selected workloads. Preserve retained arena and weighted-domain lifetimes and source identity. Repair demonstrated correctness or ownership gaps without requiring a new key representation.

    - [ ] `PERF-05.validation` **Required for the selected workload contract.** Verify complete results for the currently supported key families on NULL, all-unique, duplicate-heavy, skewed and non-URL inputs against independent references, including retained Q17/Q29/Q33/Q35-style kernels. Document deterministic unsupported layouts. Additional nested/composite family support is optional.

  - Optional extensions: `PERF-05.pressure`, `PERF-05.nested_identity` are in the bottom backlog and do not block this required scope.
  - Next outcome: Resolve or verify a concrete gap within the required contract above; preserve the separate gates for any scheduled investigation. Optional extensions do not block acceptance.
  - Acceptance/verification: the common contract and [PERF-05 commands, acceptance records and evidence filenames](native-roadmap-verification-contracts-2026-10-18.md#perf-05); preserve the family/protocol controls above and original experiment gates in the reconciliation.

- [ ] `PERF-09` validate retained writers and evaluate justified layout costs.
  - V1 scope classification: `required_for_v1`.
  - Source: RFC 0044; ingest-performance-implementation-2026-09-12.md; native-ingest-text-size-2026-10-18.md; native-persisted-reuse-2026-10-11.md.
  - Current state: Physical ingest plans, planner-selected large-source settings and the writer retain/drop gate exist. September tuning cleanup and the October six-profile text-size screen are complete; all five new profiles were dropped. Persisted output properties are accepted.
  - Dependencies: PERF-08 attribution and PERF-03 resource ownership; independent-region evidence before topology-aware preparation. Keep the retained writer until lifecycle proof passes.
  - Implementation scope: PhysicalIngestPlan/WriterPhysicalDesignPlan, native codec/layout providers, ordered writer queues and atomic commit.
  - ShardLoom technique review: apply the common contract above to these shared owners; retain actual activation, resource and avoided-work evidence.
  - Execution checklist:

    - [ ] `PERF-09.design` **Conditional.** After region evidence, cost preparation jointly for storage, ingest, schedulable topology, pruning, encoded work and merge. Cover small, wide-text, large-numeric, dictionary-heavy, unknown-row-count and constrained-memory planner inputs. The [October 20 dependency review](native-region-dependent-prerequisites-2026-10-20.md) records the missing accepted runtime region/cost basis; no preparation policy is admitted from the rejected request-deferral experiment.
      The [October 22 scalar-region rejection](../benchmarks/native-scalar-regions-2026-10-22.md) leaves this dependency missing; its partial held-out observations do not establish joint preparation costs or a completed design comparison.
    - [ ] `PERF-09.lifecycle` **Required for the selected workload contract.** Validate same-source durable ingestion, native single-file integrity/atomicity and first/repeated downstream use for retained writer changes in the comparison workload set. Preserve source validation, statistics, the existing size/ingest/query gate and no-fallback evidence. This requirement does not mandate a new writer or codec profile.

  - Optional extensions: `PERF-09.overlap`, `PERF-09.portfolio`, `PERF-09.structural_payload` are in the bottom backlog and do not block this required scope.
  - Next outcome: Resolve or verify a concrete gap within the required contract above; preserve the separate gates for any scheduled investigation. Optional extensions do not block acceptance.
  - Acceptance/verification: the common contract and [PERF-09 commands, acceptance records and evidence filenames](native-roadmap-verification-contracts-2026-10-18.md#perf-09); preserve the family/protocol controls above and original experiment gates in the reconciliation.

- [ ] `PERF-12` verify selected workloads, supported platforms and comparisons.
  - V1 scope classification: `required_for_v1`.
  - Source: RFCs 0015/0024/0033/0044; universal-workflow-completion-2026-10-01.md; native-local-completion-scope-2026-10-07.md; production-certification-gate.md.
  - Current state: Extensive public, direct, format and Full43 packets certify finite scopes. They do not complete the broad workflow matrix, all OS/resource envelopes, production certification or comparative superiority.
  - Dependencies: Cross-cutting: focused tests during implementation, then complete acceptance at each coherent boundary. The October 18 cleanup, ship/drop audit and fresh UAT are recorded in the completed ledger.
  - Implementation scope: Complete public/native workflow matrices, UAT runners, platform/runtime evidence and release support/claim surfaces.
  - ShardLoom technique review: apply the common contract above to these shared owners; retain actual activation, resource and avoided-work evidence.
  - Execution checklist:
    - [ ] `PERF-12.workflows` **Required for the selected workload contract.** Certify the named comparison workloads and existing supported public read/transform/retain-or-spill/reconsume/write/reopen paths with complete values, types and lifecycle evidence. Cover relevant renamed schemas, distributions and failure variants. Record the selected source/type/destination matrix explicitly; an unbounded Cartesian expansion and all future wide/deep plans are optional.
    - [ ] `PERF-12.cohort` **Required for the selected workload contract.** Pin eligible ClickBench scoring and comparison cohorts separately from cached product sessions. Preserve standard Full43 acceptance as one execution per query and run repeated comparative cohorts only under their declared protocol. Bind baseline versions, workload semantics, data, build, cache context and resources before claiming parity.
    - [ ] `PERF-12.topology` **Conditional.** After a newly admitted topology mechanism, compare current/coarse and safe small/medium/large topology on identical immutable 100M-row input, build and resources. Preserve the original 129-call comparative protocol and classify scan/reduction/filter/grouped/ordered/global-state response with realized/pruned/materialized work; do not restart rejected coalescing without a new mechanism. The [dependency review](native-region-dependent-prerequisites-2026-10-20.md) and [October 22 scalar-region rejection](../benchmarks/native-scalar-regions-2026-10-22.md) leave no admitted replacement. No unchanged large comparison is run or credited as completed.
    - [ ] `PERF-12.support` **Required for the selected workload contract.** Prove the OS/architecture and resource envelopes actually selected for the supported comparison workflows, including installed-package execution, failures, cancellation and cleanup. Keep compatibility, known limits, upgrade/rollback and the published/development distinction explicit. Preserve required hosted Linux/Windows package checks when integration is authorized; adding platforms or services is optional. Publication beyond the authorized v0.7.0 train requires its own approval.
    - [ ] `PERF-12.comparisons` **Required for the selected workload contract.** Record a workload gap matrix in perf-12-acceptance.json: named task, independently supported baseline equivalent and version/settings, exact semantics, scale/resources, current ShardLoom outcome, material gap and required action or optional disposition. Use that evidence to decide additions before implementation. Compare complete outputs and paired uncertainty, preserve non-ClickBench controls and every failed sample, and keep CG-5/6 claim gates. A finite local pass is not broad engine parity or superiority.
  - Accepted finite evidence: the [October 22 matrix](../benchmarks/native-workload-comparisons-2026-10-22.md) and its [corrected-runtime refresh](../benchmarks/native-independent-full43-2026-10-22.md#corrected-runtime-workload-matrix) each accept all 22 declarations and 704 result pairs against pandas 3.0.3, with 368 logical-schema and 48 terminal-order checks. The former retains its failed cohort and complete replacement; the latter retains the log-retention interruption after 13 complete cohorts and executes only the five remaining cohorts. Neither observation is relabelled or repeated. Selected NULL/empty, precision, pressure, lifecycle and platform guarantees retain their separate evidence reviews. Historical pandas 2.2.3 and native Full43 records remain unchanged; no entire required child or competitive gate closes.
  - Next outcome: Resolve or verify a concrete gap within the required contract above; preserve the separate gates for any scheduled investigation. Optional extensions do not block acceptance.
  - Acceptance/verification: the common contract and [PERF-12 commands, acceptance records and evidence filenames](native-roadmap-verification-contracts-2026-10-18.md#perf-12); preserve the family/protocol controls above and original experiment gates in the reconciliation.

The finite `PERF-13.pgo` investigation is closed with a drop and moved to the
[completed ledger](phased-execution-completed-ledger.md). Its historical owner
contract and [verification requirements](native-roadmap-verification-contracts-2026-10-18.md#perf-13)
remain references, not an automatic new experiment or PGO promotion.

### Scope and later roadmap references

These areas describe the broader design space, not additional requirements. Apply the competitive requirement rule above; unselected breadth remains optional. They overlap the canonical owners and add no parent checklist:

| Area | Canonical owners | Potential broader scope |
| --- | --- | --- |
| Stateful pressure and recovery | PERF-03/06/10/12 | Remaining membership/population and other unadmitted state, automatic policy selection, per-family corruption/cancellation/cleanup and honest restart/resume guarantees. |
| Remaining allocation coverage | PERF-03/06/08/09 | Unreviewed provider/structural metadata/preparation/writer owners; preserve completed decoder, compression, selection and file-buffer scopes. |
| Broader streaming | PERF-03/06/07/11/12 | Remaining stateful/type combinations and output recovery; accepted finite producers, sets, unary/subqueries and eight local destinations are foundations. |
| Adapter and composition coverage | PERF-02/07/10/11/12; CG-19/20/21 | Complete typed/nested source → transform → retain/spill → reconsume → write → reopen workflows, partition/schema evolution and deeper plans. |
| Defined local support and release | PERF-12; existing release gates | Declared OS/workload/resource envelopes, actual platform runtime, failures/recovery, compatibility, install and upgrade/rollback evidence. |

The twelve named investigations are explicit above: the original rematerialization, multiway joins, nested identities, spill-merge costs, learned indexes, physical-state cache admission, byte-credit output windows and changed-source reuse, plus compact selections/descriptors, reusable codec preparation, reversible structural payloads and exact predicate-exclusion reuse. Their prerequisites and original experiment contracts remain intact. The six CPU packages remain historical intake. Extra first-use summaries and external-memory families are optional unless a selected comparison gap requires them; safety of existing publication remains required. They add no duplicate parent projects or automatic timing runs.

| Later outcome | Existing roadmap owner and dependency |
| --- | --- |
| Independent jobs/users and analytical serving | PERF-03/11/12 and CG-11/20/21/23: deployment-driven concurrent admission/isolation/priorities, protocols, identity, cancellation and publication. Distinct from distributing one query. |
| Incremental/continuous computation | CG-9/17/22/23 and RFCs 0017/0034/0035: change identity, event time, durable progress/checkpoints and coordinated source/sink recovery. |
| Distributed individual computations | CG-10 and existing distributed/runtime owners: partition/stage ownership, exchange, skew, remote data access, recovery and coordinated publication after local contracts. |
| Federation, remote APIs and optional Foundry integration | CG-18/20/21/23 and RFC 0036: governed connectors/identity and explicit control/data planes with platform proof. The [requested Foundry package](native-foundry-integration-2026-10-25.md) is scheduled in item 20 above while remaining optional to engine users; external engines are baselines or declared sources/sinks, never runtime fallback. |

### Competitive Engine Track

These are evidence gates, not replacement phase IDs or closure claims. The [detailed ledger](phased-execution-completed-ledger.md#reference-competitive-engine-gate-detailed-checklist-ledger) and [RFC mapping](rfc-phase-traceability.md) retain their scoped status. Real Vortex output payload acceptance is distinct from CG-3 placeholder artifact-path status; superiority requires CG-5 and CG-6.

| Gate | Scope |
| --- | --- |
| CG-1 | encoded read boundary and real encoded reads |
| CG-2 | real query primitives over Vortex data |
| CG-3 | real output payload write path |
| CG-4 | commit protocol execution |
| CG-5 | correctness/differential harness |
| CG-6 | benchmark harness |
| CG-7 | physical operators/kernels |
| CG-8 | streaming/parallel/adaptive execution |
| CG-9 | lakehouse/table intelligence |
| CG-10 | object-store/distributed execution |
| CG-11 | Python/API foundation |
| CG-12 | plan portability and semantic IR |
| CG-13 | encoded-native compressed execution |
| CG-14 | runtime-adaptive optimizer and execution memory |
| CG-15 | CPU operator specialization |
| CG-16 | evidence-first execution certificates |
| CG-17 | stateful result reuse and incremental execution |
| CG-18 | universal import/deployment/baseline harness |
| CG-19 | universal native I/O envelope |
| CG-20 | SQL/operator/function/adapter/user capability certification |
| CG-21 | user data workflow and ETL |
| CG-22 | native batch/live/hybrid certified execution fabric |
| CG-23 | REST/event/remote API and explicit data planes |

`GLOBAL-RUNTIME-GAP-CARRY-FORWARD-1` remains the global-review traceability owner. Its GAR family references stay in the completed ledger and runtime-gap mapping; this reorganization does not mark global runtime gaps or release claims complete.

### Optional breadth backlog

This is the final queue section. Every item here is `deferred_out_of_v1`, has no
delivery commitment, and **may never be implemented**. Do not start these items
automatically after required work or the queued investigations. Promote only a
specific evidenced competitive gap or new explicit maintainer choice, with
scope, dependencies and acceptance recorded first. Preserve the original
finite decisions and correctness of already supported behavior. Deferral is
not completion; none of these rows blocks required-contract acceptance or an
otherwise authorized release.

Broader clauses removed from required rows are optional too: unselected provider
allocation classes, a general multiuser serving system, new restart/resume
guarantees, richer transactions, extra nested/type/plan combinations and
additional platforms. The required rows retain only the selected workload and
existing public promises. The wider design-space references above do not
silently promote these extensions.

- Optional extensions of `PERF-01` (same canonical owner):
    - [ ] `PERF-01.numeric_bridge` **Optional.** Resolve the legacy reader-generated BitPackedUnsigned contract: distinguish unpacked test/descriptive values from executable packed-provider buffers, preserve callable behavior and report actual decode/ownership bytes. The old expansion helpers are currently test-only; do not claim a production hot-path defect without a caller.

- Optional extensions of `PERF-03` (same canonical owner):
    - [ ] `PERF-03.codec_preparation` **Optional.** **Conditional.** Conditional investigation: measure repeated codec setup, then reuse immutable preparation or exclusively leased mutable workspaces through the existing shared owner. Separate recipe identity from data-derived generation identity; include reset, concurrency, reclaim, first-use/later-use costs and portable fresh-process decoding. Follow [CPU package B](native-cpu-investigations-2026-10-18.md#b--reusable-codec-preparation); cross-operation admission belongs with PERF-02.physical_cache. The [one idle prepared-dictionary experiment](native-codec-preparation-2026-10-19.md) passed focused correctness/resource/portability checks but failed frozen complete-workload and control gates; all experimental code was removed. Further retention requires a materially different mechanism and new protocol. This conditional substep remains open.

- Optional extensions of `PERF-06` (same canonical owner):
    - [ ] `PERF-06.membership` **Optional.** Implement quota-accounted native external-memory transitions for remaining resident membership/population consumers and other explicitly unadmitted state families. Preserve exact key, bag, NULL and order semantics; inventory the concrete family before extending the existing run store. Apply [CPU package E](native-cpu-investigations-2026-10-18.md#e--partition-major-external-memory-state): partition-major finalization/release, full ordinals and multiplicity, original-position masks, exact population/sampling semantics and skew progress through native runs. Capability completion is independent of a Full43 speed threshold.
    - [ ] `PERF-06.strategy` **Optional.** Select resident or native external-memory strategies automatically inside authorized memory, temporary-storage and effect policy; prove complete results at pressure transitions on supported large workloads without an arbitrary fixed 4-GiB target.
    - [ ] `PERF-06.rematerialization` **Optional.** **Conditional.** Conditional investigation: compare retain/spill/regenerate for the already observed reclaimable derived owners. First pin whole-dependency reconstruction cost, lifetime/revocation, headroom and bounded regeneration; preserve zero-reclaim alias/key/constant controls. The [private projection regeneration candidate](native-rematerialization-2026-10-19.md) passes all four memory targets and 357 release workflows, but fails wide-dependency/all-null throughput controls in both frozen cohorts. Its code is archived and removed; a materially different mechanism needs a new protocol. This broader conditional substep remains open.
    - [ ] `PERF-06.merge_cost` **Optional.** **Conditional.** Conditional investigation: capture actual spill-run sizes and stable lineage, then compare adjacent cost-aware merge schedules within reader, memory and disk-overlap grants. Preserve stable adjacency and all complete outputs; an ordering-spill connection is not this experiment. The [finite final-tail attribution](native-merge-tail-2026-10-19.md) passes all 236 release workflows but leaves only one/two-run frontiers and zero estimated adjacent-order savings. Its observer is removed; any new final-tail protocol must establish an actual choice and material tail cost. This broader conditional substep remains open.

- Optional extensions of `PERF-07` (same canonical owner):
    - [ ] `PERF-07.remaining_arrays` **Optional.** Complete the remaining physical-result and sink-family matrix using executable arrays, selections, validity and retained owners. Audit selected-row aggregate handoff, exact DISTINCT/compound and three-key Top-K/transformed grouping/pair-measure outputs; extend only missing adapters and prove late payload access, dtype/order/NULL and copied/decoded bytes at close/cancel/slice.
    - [ ] `PERF-07.transfer_lifetime` **Optional.** Preserve the completed reuse of accepted native transfers/prepared sources across later operations. Admit immutable cross-owner sharing only after explicit receiving charges, generation identity, lifetime/revocation and isolation proof; retain the accepted isolated-copy route.
    - [ ] `PERF-07.output_windows` **Optional.** **Conditional.** Conditional investigation: compare byte-credited producer/consumer overlap with the current native/transport acknowledgement path. Establish a current complete-workflow queue bottleneck first; include slow/failing consumers, bounded queues, cancellation and provisional completion. The [finite two-batch native output window](native-output-window-integration-2026-10-19.md) passes both frozen comparison cohorts and complete local acceptance. The explicit option retains the original 4-MiB grant and actual-plan restrictions; engine medians do not improve and no CLI transport window is added. Broader shape, transport and publication obligations remain open.

- Optional extensions of `PERF-10` (same canonical owner):
    - [ ] `PERF-10.summaries` **Optional.** Extend native metadata with false-negative-safe string/domain/dictionary absence, stable transform/frequency summaries and duplicate-heavy candidate directories only where retained physical representation supports them. Preserve exact/conservative/advice-only distinctions and single-artifact provenance. Apply [CPU package D](native-cpu-investigations-2026-10-18.md#d--first-use-summaries-and-exact-predicate-exclusion-reuse): earn creation/storage/read cost on first use and describe the actual transformed output; recurring exclusion facts have a separate conditional step.
    - [ ] `PERF-10.metadata_consumers` **Optional.** Connect admitted metadata to actual predicate pruning, transformed grouping, heavy-hitter candidates, exact distinct, row-ref Top-K and layout advice. Prove missing/empty/all-null/mixed-null safety with independent false-negative tests and report actual segments/rows/bytes avoided, metadata reads and exactness.
    - [ ] `PERF-10.fusion_registry` **Optional.** Extend shared filter/project/aggregate fusion and executable typed registry selection to remaining admitted specialized families. Preserve provider preconditions, candidate/blocked reasons and decoded-reference parity; remove specializations that fail correctness or their frozen complete-operation gate.
    - [ ] `PERF-10.constant_keys` **Optional.** Generalize retained literal-integer constant-key pruning to proven string/NULL constants with exact output reconstruction; do not count ConstantInt-only support as closure.
    - [ ] `PERF-10.costs` **Optional.** Cost native canonicalization, aggregate, distinct, joins, sorting and windows against actual materialization/state work; select only semantics-equivalent, resource-admitted strategies.
    - [ ] `PERF-10.traversal` **Optional.** Replace fixed recursive plan/expression and nested-schema traversal ceilings with scalable credited traversal/lowering. The [wide-schema delivery](native-wide-schema-2026-11-09.md) completes local admission beyond the former 1,024-field, 4,096-node and 8 MiB metadata-estimate ceilings, including cancellation, memory refusal, actual spill, output/reopen and final-owner release. Depth 24 and recursive plan/expression traversal remain open; total-node admission alone does not close depth.
    - [ ] `PERF-10.multiway_joins` **Optional.** **Conditional.** Conditional investigation: compare a native compatible-domain multiway strategy with existing binary joins, including first-use preparation and exact multiplicity/NULL/order semantics. Use an independently specified workload and ordinary-join controls before production selection. The [finite three-input constraint probe](native-multiway-join-2026-10-20.md) is not retained: final public-projection integration misses a control in cohort A while B passes, so the required two-cohort retention gate is unmet without establishing a repeated regression. All complete results pass; experimental code is removed and ordinary native/public/installed-Python regression checks pass. The distinct [cyclic existence follow-up is retained](native-cyclic-existence-intake-2026-10-21.md): all four intermediate-row opportunities, 520 scored workflows across both cohorts, every control, actual-work/ownership checks and final native/workspace/CLI/public/installed-Python/Full43/format acceptance pass. Automatic admission remains limited to the exact three-memory-source Int64 semi-join shape. Its compact packet preserves failed setup attempts and replays all evidence; no publication or broader multiway completion is claimed.
    - [ ] `PERF-10.learned_indexes` **Optional.** **Conditional.** Conditional investigation: identify a large ordered structure with repeated search cost, then certify bounded-error prediction plus exact correction against ordinary search. Include construction, memory, distribution shifts and nonbenefiting controls. The [finite weighted-search predictor](native-learned-index-decision-2026-10-20.md) is not retained: both targets pass both cohorts, but two controls miss the engine bound in A while B passes. Exact results and resources pass; experimental code is removed and fresh workspace/native checks pass. This does not establish a repeated regression or close the broader owner. The separately frozen [prepared-sampling follow-up is retained](native-prepared-sampling-decision-2026-10-21.md) after both complete comparisons and final local acceptance. Its credited scalar-model owner has exact immutable identity, pressure reclaim and teardown; population state remains execution-local. Broader learned-index scope stays open.
    - [ ] `PERF-10.compact_selections` **Optional.** **Conditional.** Conditional investigation: find a production selection/descriptor expansion cost, then preserve compact membership or ordered-gather representations through real count and projection consumers. Preserve duplicate/order semantics, checked wide global positions, sliced bases, validity and retained owners; charge construction/conversion/iteration and complete-operation cost. Follow [CPU package A](native-cpu-investigations-2026-10-18.md#a--compact-selections-and-execution-descriptors). The [bounded U16 local-index mechanism](native-compact-local-indices-2026-10-19.md) is retained after both frozen memory/control cohorts and full local acceptance; its small-case engine-time cost is explicit and global gathers remain wide. The earlier [contiguous-range experiment](native-compact-selection-2026-10-18.md) remains rejected. This finite acceptance does not close broader selection/descriptor obligations.
    - [ ] `PERF-10.predicate_exclusion` **Optional.** **Conditional.** Conditional investigation: reuse exact whole-region evidence that a fully identified predicate has no TRUE result across related operations. Bind complete coverage, immutable region/source, expression/type/NULL/collation/timezone/deletion/access semantics; reject partial/cancelled/failed observations and unsafe negation. Measure construction, use and invalidation separately from first-use summaries under [CPU package D](native-cpu-investigations-2026-10-18.md#d--first-use-summaries-and-exact-predicate-exclusion-reuse). The [one-fact-per-source candidate](native-predicate-exclusion-2026-10-19.md) passes all repeated-use targets but fails two frozen single-call controls; its experimental code is archived and removed. A different mechanism requires a new protocol, and this broader conditional substep remains open.

- Optional extensions of `PERF-11` (same canonical owner):
    - [ ] `PERF-11.latency` **Optional.** Extend separately measured p50/p95/p99 to newly admitted families and the remaining bulk-load envelope, including validation/intake/queue/result stages and native, worker, Python and fresh-process surfaces. Preserve actual execution/invalidation and report engine time for routine query comparisons.

- Optional extensions of `PERF-04` (same canonical owner):
    - [ ] `PERF-04.workers` **Optional.** Move remaining Q10/Q14/Q17/Q19/Q33/Q34/Q35-style production families onto actual shared workers. After topology retention, push admitted mergeable states into regions and compare compact-state reduction with unchanged consumers.
    - [ ] `PERF-04.states` **Optional.** Extend mergeable count/sum/avg/grouped/exact-distinct/predicate and numeric/string/row-ref Top-K states beyond non-null UTF8 COUNT: include additional measures, numeric-plus-UTF8, three-key grouping and packed-pair/grouped-distinct pressure without lossy local Top-K.
    - [ ] `PERF-04.utilization` **Optional.** Measure actual kernel/merge work and worker idle/starved/backpressure time through the shared observer; remove superseded scheduling only after the retained candidate passes its complete-operation and control gates.

- Optional extensions of `PERF-05` (same canonical owner):
    - [ ] `PERF-05.pressure` **Optional.** Partition compact owned state, defer final strings and establish exact overflow transitions for remaining composite/pair/grouped-distinct families. Preserve PR #1428’s completed removal of dual histogram/sketch work.
    - [ ] `PERF-05.nested_identity` **Optional.** **Conditional.** Conditional investigation: measure repeated recursive nested-key work, then compare shared identities after charging canonicalization, collision resolution, representatives and row mapping. Preserve exact nested equality and nonrepeating controls. The [October 19 attribution and candidate](native-nested-key-identity-2026-10-19.md) found material recursive-key work but rejected the direct dictionary identity owner because four required large target cases did not activate. Production is restored; no candidate timing comparison ran. A new mechanism needs a frozen provider/wrapper admission design and complete target activation before benefit measurement.

- Optional extensions of `PERF-09` (same canonical owner):
    - [ ] `PERF-09.overlap` **Optional.** **Conditional.** Only after measured recoverable idle time, extend bounded staged pre-writer overlap across read/derived/convert/compress/ordered feed/digest/commit. Bound completed blocks and head-of-line waits; prove EOF, cancellation, transient ownership, publication races and newly written-artifact queries. The [revised October 20 attribution](native-ingest-overlap-observer-decision-2026-10-20.md) passes all fourteen overhead cells and all 98 preflight/measured workflows. Only one target clears the opportunity gate in both cohorts, so the finite result is no repeatable material signal. Instrumentation is removed and no scheduling candidate is admitted. Broader overlap remains open; the earlier inconclusive observers and unchanged gates are preserved.
    - [ ] `PERF-09.portfolio` **Optional.** **Conditional.** For genuinely different admitted Vortex profiles, measure per-column physical bytes and encode/decode CPU and decide costed portfolio admission. The [finite reduced numeric profile](native-numeric-portfolio-2026-10-20.md) passes all exact and aggregate gates but fails one individual write control in both cohorts; it is rejected and experimental sources are restored. Broader portfolio admission remains open. Do not rerun this profile or the rejected five text profiles unchanged, select only favorable columns after observation, or infer whole-file savings from per-column samples. The October 25 addition attaches exact cross-column transforms here as later conditional research: check the pinned Vortex provider, then consider integer/fixed-scale relationships and lossless residuals only after stronger execution/ingestion opportunities. Preserve overflow, exceptions, validity and required floating bits; charge dependency reads, metadata, random access, reconstruction and encoder cost. Include narrow single-column queries and uncorrelated controls, not just full-scan compression ratio. Prefer a shallow bounded dependency graph and explicit consumer capability. This is distinct from rejected single-column structural-text profiles, adds no format/dependency, and is not a delivery or release prerequisite.
    - [ ] `PERF-09.structural_payload` **Optional.** **Conditional.** Conditional investigation: test a small deterministic reversible representation for original payload structure, with literal residuals/exceptions and exact validity. Preserve logical types and bytes, useful native consumers and producer-close/move/fresh-process-reopen/write/reopen behavior; include complete artifact and workflow costs. The [finite OnPair original-text profile](native-structural-payload-2026-10-20.md) passes all exactness, activation and lifecycle checks but fails storage and write-cost gates in both cohorts; it is rejected and experimental sources are restored. A materially different mechanism needs a new design/protocol, production memory/admission proof and full-artifact lifecycle acceptance. Follow [CPU package C](native-cpu-investigations-2026-10-18.md#c--reversible-structural-payload-encoding), distinct from derived columns and rejected codec-profile sweeps.

- [ ] `PERF-02` finish prepared execution and measured reuse.
  - V1 scope classification: `deferred_out_of_v1` (optional; no delivery commitment).
  - Source: RFC 0044; native-python-surface-2026-10-10.md; native-persisted-reuse-2026-10-11.md; native-conditional-work-campaign-2026-10-07.md.
  - Current state: The in-process native Python/resource boundary and persisted native-output reuse are accepted. Remaining family lowering and high-level builder costs are separate from answer caching.
  - Dependencies: Use PERF-10 native plan/type contracts and PERF-03 ownership; preserve generation invalidation before reuse.
  - Implementation scope: Prepared native plans, resident session/source owners and Python builder lowering.
  - ShardLoom technique review: apply the common contract above to these shared owners; retain actual activation, resource and avoided-work evidence.
  - Execution checklist:
    - [ ] `PERF-02.families` **Optional.** Extend typed prepared execution to remaining operator/type families while preserving actual execution, invalidation and native/public parity; reuse accepted lowering instead of adding a parallel route.
    - [ ] `PERF-02.builder` **Optional.** **Conditional.** Measure high-level SQL generation/parsing/lowering against typed prepared construction on complete workflows, then remove material duplicate work through the shared plan boundary. The [existing-frontend comparison](native-builder-frontends-2026-10-19.md) passed exact semantics and control gates but missed the frozen aggregate benefit gate in both cohorts; public routing is unchanged. A materially different bridge/lowering mechanism requires its own design and protocol; this substep remains open.
    - [ ] `PERF-02.physical_cache` **Optional.** **Conditional.** Conditional investigation: show repeated reconstruction of physical state rather than repeated references to a live owner. Compare admission/reuse/eviction with exact generation identity, retained bytes and reconstruction cost. The [physical-array retention experiment](native-physical-retention-2026-10-19.md) found material repeated reconstruction but rejected both bounded retention policies: sixteen entries failed the original controls, and the initially selected one-entry policy failed controls after integration corrections. All candidate changes were archived and removed. The [retained prepared-sampling follow-up](native-prepared-sampling-decision-2026-10-21.md) satisfies finite identity/retained-credit/reclaim obligations for scalar model metadata within one immutable prepared object; it caches no population, array or result. Broader physical-state reuse needs a materially different mechanism and new protocol; this substep remains open.
    - [ ] `PERF-02.changed_source` **Optional.** **Conditional.** Conditional investigation: identify verifiably reusable regions across changed generations with exact layout/encoding identity and source validation, then compare complete preparation/use. Preserve hard generation rejection until the changed-region proof exists. Apply [CPU package F](native-cpu-investigations-2026-10-18.md#f--changed-generation-reuse-and-safe-publication): trustworthy immutable file/region identity, schema/transform/recipe/dictionary/deletion compatibility and complete refresh-versus-rebuild validation/copy/metadata costs; path/length/mtime alone are insufficient. The [unconditional whole-file adapter](native-changed-source-reuse-2026-10-20.md) passes its identity/lifecycle prerequisites and all 84 comparison workflows, but repeats initial-preparation, complete-workflow and downstream-engine gate failures. Experimental code is removed; result limitations and corrected future guards are explicit. A different mechanism requires a new protocol; general partial regions and safe replacement remain open.
  - Next outcome: Remaining admitted families use the same typed prepared boundary; a builder change requires material complete-workflow overhead.
  - Acceptance/verification: the common contract and [PERF-02 commands, acceptance records and evidence filenames](native-roadmap-verification-contracts-2026-10-18.md#perf-02); preserve the family/protocol controls above and original experiment gates in the reconciliation.

- [ ] `PERF-08` remove measured ingestion representation duplication.
  - V1 scope classification: `deferred_out_of_v1` (optional; no delivery commitment).
  - Source: RFC 0044; ingest-performance-implementation-2026-09-12.md; performance-plan-exhaustion-2026-09-12.md.
  - Current state: CPU-stage attribution and the rejected matched-owner allocation screen are complete. Dictionary-derived paths exist; forced dictionaries/plain replay caches and rejected conversion ownership must not be recreated.
  - Dependencies: PERF-03 ownership; measure actual duplication before changing representation. Feed accepted costs into PERF-09.
  - Implementation scope: Universal ingest read/normalize/derived/convert/codec/write/finalize stages and source preflight.
  - ShardLoom technique review: apply the common contract above to these shared owners; retain actual activation, resource and avoided-work evidence.
  - Execution checklist:
    - [ ] `PERF-08.duplication` **Optional.** Inventory repeated representations and traversal/conversion work, then remove only measured duplication. For dictionary-lifted derived columns, require a real dictionary/native metadata seam and prove unique transforms/code replay plus NULL/Unicode/temporal parity; preserve source preflight and retained layout.
    - [ ] `PERF-08.stages` **Optional.** Attribute real normalization, derived build, metadata, codec, writer-feed, write and commit CPU/wait spans; report actual queue/backpressure, stage throughput, bytes/segments/compression and no-fallback evidence without double-counting overlapping work.
  - Next outcome: A measured same-generation duplicate representation or transform removed without weakening validation.
  - Acceptance/verification: the common contract and [PERF-08 commands, acceptance records and evidence filenames](native-roadmap-verification-contracts-2026-10-18.md#perf-08); preserve the family/protocol controls above and original experiment gates in the reconciliation.

- [ ] `NATIVE-ENCODED-EXCHANGE` extend native execution across process and transport boundaries.
  - V1 scope classification: `deferred_out_of_v1` (optional; no delivery commitment).
  - Source: RFCs 0013/0035/0044; native-encoded-interchange-2026-10-12.md; then-pinned Vortex serialization/IPC and current official Flight SQL/RPC contracts.
  - Current state: Local receiving copies and independent native-file producer intake are accepted. The [October 20 protocol/provider review](native-encoded-exchange-protocol.md), [opt-in Arrow/control prerequisite](native-exchange-arrow-control-2026-10-20.md) and [frozen experiment plan](native-exchange-experiment-plan-2026-10-20.md) support the [completed finite transport rejection](native-exchange-decision-2026-10-21.md). All 650 scored workflows pass correctness, encoding, native execution and lifecycle checks; both cohorts fail aggregate benefit and wide-text compressed-Arrow controls. The private runtime is removed, while accepted local/control prerequisites remain. No public negotiated remote service is admitted.
  - Dependencies: The October 19 conditional-first investigation now has its finite decision. Any materially different candidate needs a new prospective protocol and applicable design/provider/security/ownership review. General client/remote-service completion retains the broader optimization/breadth dependencies. CG-23H is attribution, not a replacement phase.
  - Implementation scope: Native producer/transport/receiver boundary, negotiation, authorization, dictionaries/credits and client interoperability.
  - ShardLoom technique review: apply the common contract above to these shared owners; retain actual activation, resource and avoided-work evidence.
  - Execution checklist:
    - [ ] `NATIVE-ENCODED-EXCHANGE.protocol` **Optional.** Write the pinned-provider RFC/review: native wire/encoding/schema versions, registry/alignment/message duplication, query/partition/snapshot identity, completion/truncation, cancel/reconnect/replay and deterministic strict-native incompatibility. Define authentication, per-request authorization and transport security using established infrastructure.
    - [ ] `NATIVE-ENCODED-EXCHANGE.ownership` **Optional.** Define queue/receive/dictionary grants and exact identity, release/eviction, lifetime and isolation rules. Evaluate buffer/dictionary reuse and same-host mapped handles only with explicit rights/cleanup; version aggregate state separately and keep in-process handles distinct from serialization.
    - [ ] `NATIVE-ENCODED-EXCHANGE.experiment` **Optional.** **Conditional.** The [finite fragment mechanism is rejected](native-exchange-decision-2026-10-21.md) after both complete matched transport/consumer cohorts; no unchanged rerun or favorable-subset promotion. Broader experiment admission requires a materially different bounded producer → transport → receiver → real native-consumer mechanism with prospective semantics/security/resources, failure/cleanup and cost gates against all matched Arrow/Flight and ordinary Vortex IPC controls.
    - [ ] `NATIVE-ENCODED-EXCHANGE.clients` **Optional.** Prove ordinary Flight SQL client interoperability and explicit native client selection, then align README, field guide, capabilities, execution evidence and hosted checks before closing only the accepted scope.
  - Next outcome: Preserve the finite rejection and its evidence. Further exchange work requires a materially different justified mechanism; general protocol/ownership/client completion keeps its own gates.
  - Acceptance/verification: the common contract and [NATIVE-ENCODED-EXCHANGE commands, acceptance records and evidence filenames](native-roadmap-verification-contracts-2026-10-18.md#native-encoded-exchange); preserve the family/protocol controls above and original experiment gates in the reconciliation.

## Completed

- [x] **Shared-work source and complete analytical checkpoint, November 4**
  - A/B/C/E/F are locally accepted as a combined native implementation at
    `ecef3a10`. Stable window membership, direct numeric gathering, selected
    validation without retained join payload, bounded aggregate/join final
    ordering and the corrected read-coalescing factory reuse existing owners.
  - D's lazy report-model prototype is dropped after actual type-hint and
    source-inspection failures. Existing general typed state already supplies
    compact extrema. Wide prepared ranking and compatible construction remain
    explicit follow-up targets.
  - All 10,000 requests pass in 1,513.095098453 engine seconds, 17.1193% below
    the previous complete native cohort. The packet preserves 2,046 per-case
    increases, outer-join regression strata, the original no-effect read
    policy trial and every earlier observation.
  - Native/default/provider checks pass 6,901/3,319/167 tests. The installed
    package passes 303 tests. Portable replay reconstructs previous/current
    native and saved Polars results against the original expectations, actual
    read lifetimes, source/runtime identities and request-shape arithmetic.
    PR review and hosted integration use this enclosing source checkpoint.
    [Governing contract](native-shared-work-reduction-2026-11-03.md) ·
    [Measured decisions and verification](../benchmarks/native-expanded-shared-mechanisms-2026-11-04.md).

Completed finite units and historical decisions live in [the completed ledger](phased-execution-completed-ledger.md). The [reconciliation record](native-roadmap-reconciliation-2026-10-18.md) retains the exact prior-plan identity and every old checkbox disposition.
