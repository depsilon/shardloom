# 8E review of earlier Vortex gains and Parquet losses

[Phase queue](../../../architecture/phased-execution-plan.md#shared-engine-optimization-before-the-next-version-bump) ·
[8E exit criteria](../../../architecture/engine-to-production-roadmap-2027-01-01.md#8e-make-the-shared-engine-faster-before-the-next-version-bump) ·
[109 original outcomes](retrials.csv) · [Inheritance inventory](inheritance.md)

**31 trials await review in 8E.** Each recorded lower direct Vortex engine time
and higher Parquet engine time across the same 111 statements relative to
its own parent. Each lost the original Parquet SQL-through-Arrow decision.
The 31 are historical observations. Several trials changed multiple
things at once. Their gains cannot be summed or attributed to one kernel.

Start with checked join positions, sparse gathers and conditional reductions.
The shared engine can already consume native arrays, validated coordinates,
group ordinals and typed blocks. Those capabilities let us ask whether a
cheaper representation can remove the old cost on *every* eligible input.
For example, G229 counted 6,208,560 reused values on seven separate reduced
fixtures. A chain that already passes positions may need no intermediate
page at all. G228 folded 4,063,266 of 4,074,576 contributions on separate
controls. Check what the current expression and grouping owners still build
before adding a specialized loop. Neither count measures a scored speedup.

[5E installed controls](joins.md#scope-of-the-8e-review) now show where
the same owners pass validated positions, reuse computed values or
narrow a build before lookup. Check the remaining costs against that
evidence when 8E starts. All 31 original reviews remain open.

## Decision for each row

All rows start **open for 8E review**. Keep the archived verdict. First show
the current binding and remaining cost on an ordinary workload as well as
the motivating shape. If another change already removed it, record the
replacement and its activation. If a trial needs a reader or dependency
change, separate the shared computation or leave the trial closed. Keep a
rejection in force when its assumptions still hold.

For each materially different proposal record the changed premise, shared
owner, eligible representation and predicted work removed. Isolate bundled
changes. Compare independent answers and first errors, a deliberate decline,
resource pressure, cancellation and cleanup. Account for extra work and
peak ownership elsewhere. Cover Parquet, direct Vortex, IPC and ORC through
compatible public surfaces. Target the fastest earlier comparable complete
execution as well as the current parent. Record computational and performance
results separately. The [5E informational pass](../../../architecture/universal-execution-efficiency-2027-01-01.md#performance-decision-when-authorized)
cannot decide an 8E trial. New timing and profiling require separate permission.

The tables show **candidate minus its own parent, engine milliseconds** rounded
to three decimals. Links identify original evidence and the shared owner to
inspect. A proposed check describes work still to do. Input names and query
IDs have no role in runtime eligibility.

## Join positions, filters and build state

| Historical trial | Vortex | Parquet | Shared owner | Change to test or reason to keep closed |
| --- | ---: | ---: | --- | --- |
| [G229 checked handoff](../../overall-workload-2026-12-22/shared-join-output-handoff/README.md) | -135.456 | +21.808 | [`matches`](../../../../shardloom-vortex/src/local_primitives/native_relational_matches.rs) | Validated positions already bypass some transfers. Count remaining identity gathers between adjacent joins. Lend a proven complete page only when this removes an actual copy. Reject same-length duplicate/miss substitutions, different leases and changed nullability. |
| [Probe batches and gathers](../../overall-workload-2026-12-22/shared-probe-batches/README.md) | -146.918 | +45.219 | [`join_probe`](../../../../shardloom-vortex/src/local_primitives/native_relational_join_probe.rs) | Split [selected gathers](../../../../shardloom-vortex/src/local_primitives/native_relational_join.rs) from probe accounting. Check probe counts through early exits independently of gathering only live integer/date codes. Compare sparse nested dictionaries with dense fanout and verify identical probes, errors and duplicate visits. |
| [Repeated probe measures](../../overall-workload-2026-12-22/shared-repeated-probe-measures/README.md) | -171.591 | +33.780 | [`aggregate_match_factors`](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_match_factors.rs) | Extend the first successful bucket traversal only where a checked integer selection can serve later matches. Count contributions per bucket on skewed and unique builds. Reject an unproved patch, different owner or changed width. |
| [Two-sided key selection](../../overall-workload-2026-12-22/joined-key-selection/README.md) | -746.566 | +11.601 | [`join_paired`](../../../../shardloom-vortex/src/local_primitives/native_relational_join_paired.rs) | The paired Bloom check already exists. Locate remaining pre-gather pairs with two validated origins. Test reuse of a prepared probe hash only across the same ordered key and seed. Include five-way fanout without a filter and exact checks on positives. |
| [Validated build domains](../../overall-workload-2026-12-22/validated-build-domains/README.md) | -182.091 | +150.783 | [`join_probe`](../../../../shardloom-vortex/src/local_primitive_relational_join_probe.rs) | Consume a domain proof already funded by another operator. Require fewer indexed rows without another read or eager text pass. Preserve errors on rejected hidden payloads and unproved generations. |
| [Extrema over matches](../../overall-workload-2026-12-22/validated-join-extrema/README.md) | -408.355 | +121.417 | [`aggregate_matches`](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_matches.rs) | Preserve downstream build restrictions before lending validated positions to MIN/MAX. Reconcile indexed keys as well as omitted gathers. Test all-NULL input, equal signed zeros and a downstream miss. |
| [G234 probe group identity](../../overall-workload-2026-12-22/shared-probe-group-identity/README.md) | -39.923 | +69.825 | [`aggregate_ordinals`](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_ordinals.rs) | Reuse the first bound ordinal only if every group component is determined by that probe inside this frame. Count lookups avoided on repeated matches and decline when a build value changes the group. |
| [Joined key ownership](../../overall-workload-2026-12-22/shared-joined-key-ownership/README.md) | -7.410 | +75.291 | [`match_carry`](../../../../shardloom-vortex/src/local_primitives/native_relational_match_carry.rs) | Separate carrying keys from decimal buffer access. Compare a proved original key view with selecting the same rows once. Include segmented dates, invalid coefficients and mixed validity. |
| [Sliced keys across joins](../../overall-workload-2026-12-22/shared-carried-key-slices/README.md) | -13.009 | +10.702 | [`match_carry`](../../../../shardloom-vortex/src/local_primitives/native_relational_match_carry.rs) | First check existing interval preparation. Coalesce only contiguous parts of a common immutable owner with identical validity coordinates. Count segment searches and retained bytes for crossing slices and changed owners. |
| [G233 parent suffix lookup](../../overall-workload-2026-12-22/shared-parent-suffix-lookup/README.md) | -7.795 | +54.998 | [`join_dimension`](../../../../shardloom-vortex/src/local_primitive_relational_join_dimension.rs) | Check whether an existing unique parent mapping can serve a second equality without building another directory. Verify both key orders, duplicate parents, NULLs and stale bindings. The Vortex workflow lost despite the engine result. |
| [Ordered key boundaries](../../overall-workload-2026-12-22/shared-ordered-key-proofs/README.md) | -101.166 | +41.008 | [`index_ordered`](../../../../shardloom-vortex/src/local_primitives/native_relational_index_ordered.rs) | Use boundaries already recorded during build validation before allocating a second mask. Compare directory bytes and merge visits across repeated boundary keys, exact credit and one byte short. Keep the admission repair. |
| [Ordered join directories](../../overall-workload-2026-12-22/shared-join-directories/README.md) | -35.474 | +13.879 | [`index_runs`](../../../../shardloom-vortex/src/local_primitives/native_relational_index_runs.rs) | Build the final ordered runs from already checked worker ranges without a second set of directories. Reconcile duplicate runs across partitions and decline partial or disordered evidence. |
| [Build from one region](../../overall-workload-2026-12-22/shared-batch-builds/README.md) | -40.922 | +34.670 | [`scan_build`](../../../../shardloom-vortex/src/local_primitive_relational_scan_build.rs) | Test independent preparation of already acquired batches under one grant. Count queues, partials and copies including ordered publication. Compare a short serial cursor and a skewed multi-batch build. |

## Grouped computation and arithmetic

| Historical trial | Vortex | Parquet | Shared owner | Change to test or reason to keep closed |
| --- | ---: | ---: | --- | --- |
| [G228 grouped CASE](../../overall-workload-2026-12-22/shared-conditional-group-measures/README.md) | -211.682 | +31.823 | [`aggregate_filter`](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_filter.rs) | Reuse bound truth words and the current ordinal traversal without producing projected values. Check complementary predicates, UNKNOWN taking ELSE, unselected failing branches and high-cardinality refusal. Compare unchanged simple totals. |
| [G226 touched decimal groups](../../overall-workload-2026-12-22/shared-touched-decimal-groups/README.md) | -39.486 | +51.950 | [`aggregate_decimal_blocks`](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_decimal_blocks.rs) | Use observed occupied slots in the existing exact block before adding any partial state. Count repeated updates and remaps across small, sparse and expanding domains. Preserve every prefix overflow check. |
| [G237 private coefficients](../../overall-workload-2026-12-22/shared-narrow-private-decimal-coefficients/README.md) | -71.302 | +82.659 | [`expression_decimal`](../../../../shardloom-vortex/src/local_primitives/native_relational_expression_decimal.rs) | Use a narrower temporary only inside a proved block with no escaping consumer. Compare bytes constructed, conversion work and maximum simultaneous credit. Force signed limits, scale changes and late overflow. |
| [G236 ordered decimal filters](../../overall-workload-2026-12-22/shared-ordered-decimal-filters/README.md) | -51.310 | +29.671 | [`filter_terms`](../../../../shardloom-vortex/src/local_primitive_relational_filter_terms.rs) | Combine already validated child masks in expression order. Measure Boolean buffers and repeated operand reads. An empty first mask must preserve subsequent required errors. Projected Boolean NULLs remain distinct. |
| [Selected value validation](../../overall-workload-2026-12-22/shared-shared-selected-value-validation/README.md) | -4.457 | +46.057 | [`native_payload_decimal_selection`](../../../../shardloom-vortex/src/local_primitives/native_payload_decimal_selection.rs) | Separate temporal key borrowing from decimal precision checks. Reuse only proof for the same selected coordinates. Count revisits on sparse and repeated values and verify first failures on sliced invalid data. |
| [Grouped integer DISTINCT](../../overall-workload-2026-12-22/grouped-integer-pairs/README.md) | -25.663 | +28.131 | [`aggregate_grouped_integer_distinct`](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_grouped_integer_distinct.rs) | Compare the existing per-block union with grouping repeated complete ordinal/value pairs before probing. Count insertions, temporary bytes and remaps. Require exact overlap reconciliation between workers. |
| [Grouped keys and masks](../../overall-workload-2026-12-22/shared-grouped-keys-and-masks/README.md) | -22.700 | +18.957 | [`aggregate_membership_blocks`](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_membership_blocks.rs) | Separate shared validity, group-key hashing and membership. Reuse each only for equivalent bound consumers. Test mixed text and integer keys, skewed high cardinality and unrelated masks. |
| [G224 completed thresholds](../../overall-workload-2026-12-22/shared-completed-group-thresholds/README.md) | -78.976 | +47.202 | [`aggregate_output`](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_output.rs) | Check a threshold once on the final measure before restoring eligible keys. Count source replays as well as late gathers. Include a late contribution that changes the winner and an omitted invalid value. |
| [Completed group delivery](../../overall-workload-2026-12-22/shared-group-delivery/README.md) | -44.818 | +40.945 | [`order_completed`](../../../../shardloom-vortex/src/local_primitives/native_relational_order_completed.rs) | Reuse a completed selection across finalization and ordered publication when survivors justify it. Measure handoffs and output buffers for tiny and wide results. Reconcile stable ties and first errors. |

## Predicates, native representations and delivery

| Historical trial | Vortex | Parquet | Shared owner | Change to test or reason to keep closed |
| --- | ---: | ---: | --- | --- |
| [Crossed source filters](../../overall-workload-2026-12-22/shared-crossed-source-filters/README.md) | -62.378 | +6.598 | [`filter_terms`](../../../../shardloom-vortex/src/local_primitive_relational_filter_terms.rs) | Propagate only validated bounds across infallible row comparisons. Compare predicate visits and eliminated work. A preceding conversion error, effect or limit must block movement. |
| [Covered filter keys](../../overall-workload-2026-12-22/shared-covered-filter-keys/README.md) | -15.378 | +2.173 | [`provider_plan`](../../../../shardloom-vortex/src/local_primitive_relational_provider_plan.rs) | Separate identical projection transfer from lower/upper predicate binding. Reuse only the complete proven domain and owner. Count duplicate key work and test reordered fields, partial domains and a new generation. |
| [Mixed field validation](../../overall-workload-2026-12-22/shared-mixed-field-validation/README.md) | -6.099 | +51.182 | [`native_payload_validation`](../../../../shardloom-vortex/src/local_primitives/native_payload_validation.rs) | Check if a shared selection can reuse a completed decimal or finite-float proof while deferring other payloads. Measure skipped values and overlapping owners. Decline if the benefit requires a reader change. |
| [Ordered probe masks](../../overall-workload-2026-12-22/shared-ordered-probe-masks/README.md) | -14.009 | +6.612 | [`probe_filter`](../../../../shardloom-vortex/src/local_primitives/native_relational_probe_filter.rs) | Intersect membership with an already funded compatible selection. Count actual lookups, mask allocations and downstream rechecks on dense, sparse, offset, nullable and denied-credit pages. |
| [Indexed record fields](../../overall-workload-2026-12-22/indexed-record-fields/README.md) | -606.079 | +25.596 | [`local_primitives`](../../../../shardloom-vortex/src/local_primitives.rs) | Check what `logical_field_from_native_array` already forwards before proposing further work. Reuse identical field bindings across compatible projection consumers only. Verify parent validity, dictionary codes, slices and retained owners. |
| [Provider coordination](../../overall-workload-2026-12-22/coordinated-providers/README.md) | -461.706 | +71.128 | [`provider_plan`](../../../../shardloom-vortex/src/local_primitive_relational_provider_plan.rs) | Isolate a remaining shared binding or [field-resolution cost](../../../../shardloom-vortex/src/local_primitives.rs) using current providers. Exclude the historical dependency update. Close as outside scope if no independent computational change exists. |
| [Reduction handoff](../../overall-workload-2026-12-22/shared-range-handoff/README.md) | -71.771 | +13.000 | [`range_assist`](../../../../shardloom-vortex/src/local_primitive_relational_range_assist.rs) | Check existing helper coverage first. Transfer only a funded immutable interval, preserving replay ownership. Count repeated preparation, declined offers and ordered merges with one worker and denied credit. |
| [Reduction pipeline](../../overall-workload-2026-12-22/shared-range-pipeline/README.md) | -88.020 | +29.339 | [`scan_parallel`](../../../../shardloom-vortex/src/local_primitive_relational_scan_parallel.rs) | Use the current pool to overlap useful computation on already delivered work. Measure idle capacity against queues and extra merges. Preserve cursor order and cancellation under backpressure. |
| [Ranked stripe selection](../../overall-workload-2026-12-22/shared-ranked-stripe-selection/README.md) | -1.644 | +20.409 | [`ranked_projection`](../../../../shardloom-vortex/src/local_primitive_relational_ranked_projection.rs) | Isolate winner-position reuse from the ORC run decoder and stripe changes. Compare payload gathers with stable offset ties and invalid omitted values. The Vortex workflow lost despite the engine result. |

## How to reproduce the list

Use the [archived overall workload](../../overall-workload-2026-12-22/README.md)
through G247. The CSV preserves trial directory, measured revision, parent
directory (`.` denotes the original archive), recorded outcome and review
status. The two final columns are signed engine nanoseconds. Empty fields
mean the comparison was set aside. Zero would mean an observed tie.

1. Start with the 106 generated Parquet drops and three separate Vortex-only
   drops. Exclude informational observations, including G247, and successful
   reader-only trials. A generated loss can coexist with retained correctness,
   coverage, CPU, memory or architectural changes.
2. Resolve the actual parent by receipt digest. Require both inputs on the same
   build at each endpoint, matching input generation, workload, order, budgets,
   SQL hashes and protocols. Four Parquet-only or shorter comparisons, four
   incomplete Vortex pairs and the three Vortex-only trials leave 98 pairs.
   Require the 110 ordinary answers and exactly one verified truncating
   `monthly_like` cast per input. Restore that cast from its own receipt.
3. Set aside three pairs with changed program hashes for this conservative
   screen. This leaves the historical [runner compatibility rules](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/boundary.py)
   intact. Keep 19 separately classified decisions from the archive table,
   the [signed membership exception](../../overall-workload-2026-12-22/signed-membership/README.md)
   and the [inconclusive reduction](../../overall-workload-2026-12-22/selected-decimal-reductions/README.md)
   outside the shortlist. Of the remaining 74 pairs, 31 meet both engine
   conditions, 41 have other engine results and two qualify only on the
   workflow comparison.
4. Keep the two clocks distinct. G233 and ranked stripe selection lost on
   Vortex SQL through Arrow despite lower Vortex engine time. In the other
   direction, [G227](../../overall-workload-2026-12-22/shared-small-integer-groups/README.md)
   improved both engine totals, and [compact ordered keys](../../overall-workload-2026-12-22/shared-compact-ordered-keys/README.md)
   improved neither. Both recorded lower Vortex and higher Parquet workflow
   times. Preserve them as separate comparison controls. These observations
   cannot establish causation or repeatability.

Run the offline check from the repository root. It reads the archived files
without installing or executing the engine.

```sh
python3 -B -m unittest discover -s python/tests -p test_shared_optimization_retrials.py
```
