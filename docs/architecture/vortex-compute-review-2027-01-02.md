# Vortex computation for Series 8E

**January 2, 2027 · investigation prepared, trials open.** Start with
selected positions, grouped conditions and referenced dictionary labels on
the admitted 0.97 provider. The shared engine already carries much of the
information these operations need. First establish where it still repeats
work. A coordinated 0.99 candidate could then test point validity, typed
partials and direct append independently.

This review supports [8E](engine-to-production-roadmap-2027-01-01.md#8e-make-the-shared-engine-faster-before-the-next-version-bump)
and the [31 historical trials](../benchmarks/evidence/shared-computation-2027-01-01/retrials.md).
It preserves their dispositions. It authorizes no dependency, adapter,
format, clock, release or performance decision.

## What the proposed upgrade would actually run

[ShardLoom PR #2003](https://github.com/depsilon/shardloom/pull/2003)
at [`1a0c5406`](https://github.com/depsilon/shardloom/commit/1a0c54063e963a558e408873954d0aaa3b992d59)
changes the workspace Vortex pin and lockfile. Compare the resolved
packages with [the reviewed tree](https://github.com/depsilon/shardloom/tree/9a1fa29164b355c2fd555847ade6a1fb2f632dbf).
Count the umbrella crate and all names starting with `vortex-` in
`Cargo.lock` once per package entry. Unused patches are separate.

| Lockfile | Registry 0.97 | Local 0.97 | Registry 0.99 | Local 0.99 | Unused Vortex patches |
| --- | ---: | ---: | ---: | ---: | ---: |
| Reviewed tree | 17 | 23 | 0 | 0 | 0 |
| Proposed revision | 8 | 7 | 42 | 0 | 16 |

The proposed 0.99 family resolves entirely from the registry. The seven
local entries left on 0.97 are aggregates, array, buffer, compressor,
functions, onpair and zstd. In particular, the 0.99 family cannot rely
on the reviewed [allocation ownership](../../vendor/vortex-array/README.shardloom.md),
[bounded extrema](../../vendor/vortex-aggregates/README.shardloom.md)
or [read accounting](../../vendor/vortex-io/README.shardloom.md) changes.
Lock resolution alone cannot establish which features or kernels ran.

1. Reconcile the [workspace pins and patches](../../Cargo.toml), including
   `vortex-zstd`, with the [compressor and onpair pins](../../shardloom-vortex/Cargo.toml).
   Review each local change against the corresponding new source. Keep it
   with refreshed provenance or retire it with upstream equivalence tests.
   Include the new binned and pivco packages in the license and feature review.
2. Run `python3 -m unittest discover -s scripts -p test_ci_provider_tests.py`
   from the repository root. The [provider checks](../../scripts/test_ci_provider_tests.py)
   compare exact versions, local package identity, patch use, provenance
   and test coverage. Inspect the feature-resolved graph for each shipped
   surface as well. A passing lockfile check establishes consistency only.
3. In the separate dependency review, rebuild and test providers, ordinary
   and diagnostic packages together. Verify existing and newly written
   Vortex payloads, metadata, retained owners and independent readback.
   Exercise old decimals, extension types and nullable nested values.
   Keep the [native boundary](../dependencies/vortex-upstream-review.md#native-boundaries)
   feature-gated, policy-admitted, versioned and certificate-backed.
   Keep external query engines out of execution.

## What changed upstream

These are source checkpoints from 0.7.0 through 0.99.0. Early tags
establish availability by that release. An exported operation can still
canonicalize, allocate or decline for a particular encoding.

| Tagged source or release notes | Relevance to ShardLoom |
| --- | --- |
| [0.7](https://github.com/vortex-data/vortex/blob/0.7.0/vortex-array/src/compute/mod.rs), [0.19](https://github.com/vortex-data/vortex/blob/0.19.0/vortex-array/src/compute/mod.rs) | Comparison, filtering, sorted search, slice and take expose array-specific operations. The later snapshot includes Kleene boolean logic. Verify selected coordinates and SQL UNKNOWN separately. |
| [0.29](https://github.com/vortex-data/vortex/blob/0.29.0/vortex-array/src/compute/mod.rs), [0.39](https://github.com/vortex-data/vortex/blob/0.39.0/vortex-array/src/compute/mod.rs), [0.49](https://github.com/vortex-data/vortex/blob/0.49.0/vortex-array/src/compute/mod.rs) | Arithmetic, LIKE, range tests, sum and extrema expand to include list operations, NaN counts and zip. Audit physical dispatch, overflow and conditional demand before reusing an operation. |
| [0.59](https://github.com/vortex-data/vortex/blob/0.59.0/vortex-array/src/compute/mod.rs), [0.69](https://github.com/vortex-data/vortex/blob/0.69.0/vortex-array/src/lib.rs) | Compute registration, aggregates and session APIs separate operation choice from encoding. Keep one physical decision in ShardLoom and use admitted providers behind it. |
| [0.70](https://github.com/vortex-data/vortex/releases/tag/0.70.0), [0.73](https://github.com/vortex-data/vortex/releases/tag/0.73.0), [0.75](https://github.com/vortex-data/vortex/releases/tag/0.75.0) | Builder execution and statistics rewrites can avoid intermediate values. The [grouped sum and count kernels](https://github.com/vortex-data/vortex/pull/8314) accept list views or fixed-size lists. Arbitrary SQL group ordinals would require another transformation. Preserve direct ordinal updates. |
| [0.79](https://github.com/vortex-data/vortex/releases/tag/0.79.0), [0.82](https://github.com/vortex-data/vortex/releases/tag/0.82.0), [0.84](https://github.com/vortex-data/vortex/releases/tag/0.84.0) | Native binary comparison and view filtering, decimal addition and subtraction, nullable dictionary logic and bound expression identity are relevant to repeated predicates. None authorizes evaluating an unselected expression. |
| [0.87](https://github.com/vortex-data/vortex/releases/tag/0.87.0), [0.88](https://github.com/vortex-data/vortex/releases/tag/0.88.0), [0.90](https://github.com/vortex-data/vortex/releases/tag/0.90.0) | Scalar probes must account for validity. View export can skip compaction and bit buffers support unset selection. [Arrow delivery](../../shardloom-vortex/src/native_arrow_conversion.rs) already checks retention for sparse views. Charge the complete backing owner. |
| [0.91](https://github.com/vortex-data/vortex/releases/tag/0.91.0), [0.92](https://github.com/vortex-data/vortex/releases/tag/0.92.0), [0.94](https://github.com/vortex-data/vortex/releases/tag/0.94.0) | Canonical decimal widening and legacy reads require scale and precision checks. Preserve serialized expression compatibility and explicit extension casts. |
| [0.95](https://github.com/vortex-data/vortex/releases/tag/0.95.0), [0.96](https://github.com/vortex-data/vortex/releases/tag/0.96.0), [0.97](https://github.com/vortex-data/vortex/releases/tag/0.97.0) | Run statistics, predicate proofs, a separate aggregate crate and SQL IN affect planning and dispatch. Keep exact membership and required validation even where metadata rules out matches. |
| [0.98](https://github.com/vortex-data/vortex/releases/tag/0.98.0) | Definedness distinguishes absent descendants from ordinary NULLs. Check statistics for nullable parents, repeated codes and labels with no logical references. |
| [0.99](https://github.com/vortex-data/vortex/releases/tag/0.99.0) | Provides the three bounded trials below. Also changes dictionary rewrites, extension requirements and kernel safety contracts. |

## Trials on the admitted provider

Use an otherwise identical ordinary execution as the control. Verify
positive activation through public surfaces for every compatible physical
representation. Input names cannot select a kernel.

| Earlier trial and shared owner | Work to remove and evidence | Deliberate decline or counterexample |
| --- | --- | --- |
| G229 checked handoff and probe gathers · [carried keys](../../shardloom-vortex/src/local_primitives/native_relational_match_carry.rs) and [numeric selection](../../shardloom-vortex/src/local_primitives/native_relational_numeric_gather.rs) | Carry an already validated coordinate span across the next eligible join. Count identity gathers, repeated validations, positions and bytes copied. Preserve probe counts and multiplicity. | Same length with different positions, missing outer matches, duplicate positions, a different generation or an expired lease. Exercise sliced and patched values with the [gather controls](../../shardloom-vortex/src/local_primitives/native_relational_numeric_gather_tests.rs). |
| G228 grouped CASE and ordered probe masks · [aggregate conditions](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_filter.rs) and [probe filtering](../../shardloom-vortex/src/local_primitives/native_relational_probe_filter.rs) | Reuse funded truth words and group ordinals for the same bound selection. Count predicate passes, lookups, mask bytes and intermediate contributions. Keep independent arithmetic order. | Different offsets, NULL taking ELSE, unselected errors, denied scratch or a dense simple total. Verify that neither validation nor work moves into a later projection. |
| Grouped keys and masks · [dictionary expressions](../../shardloom-vortex/src/local_primitives/native_relational_dictionary_expression.rs) and [key identity](../../shardloom-vortex/src/local_primitives/native_relational_set_dictionary.rs) | Evaluate a transformation once per demanded logical label. Count visited codes, distinct labels, hash evaluations and retained bytes. Existing label preparation may already cover the case. | Rotate codes, duplicate equivalent labels, change the generation or slice, and include unused invalid labels and NULL codes. Reconcile exact values across partitions. |
| Selected value validation · [decimal selection](../../shardloom-vortex/src/local_primitives/native_payload_decimal_selection.rs) | Reuse a completed precision check only for the identical physical input, selected positions, scale and demand. Compare coefficient reads and first-error coordinates. | Widened or legacy decimals, changed selection, a failing selected value and a failing unselected branch. Keep temporal validation independent. |

## Additional trials after a coherent upgrade

First establish a clean control on the candidate provider with the proposed
mechanism disabled or ineligible. Isolate each change from the dependency
move and from the other trials.

1. **Sparse point validity.** [Single-element validity probes](https://github.com/vortex-data/vortex/pull/13552)
   can avoid building a complete mask for a few positions. Start with
   [sparse gather](../../shardloom-vortex/src/local_primitives/native_relational_numeric_gather.rs) over sliced, repeated and
   chunked values. Count mask bytes, validity probes and child visits.
   Compare dense scans and a pre-existing mask. Preserve out-of-range
   errors and the checks required on omitted values.
2. **Typed partials.** [Accumulator updates](https://github.com/vortex-data/vortex/pull/13353) can avoid
   scalar construction between an encoding kernel and its accumulator.
   First trace [zone aggregates](../../shardloom-vortex/src/owned_array_source.rs) separately from
   [exact integer totals](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_integer_totals.rs). Require
   observed scalar round trips and identical state width, NULL handling,
   merge order and overflow behavior. A declining kernel must leave state
   untouched. Preserve chunk order for floating point and checked sums.
   Test [nested statistics](../../shardloom-vortex/src/native_provider_nested_statistics_tests.rs)
   with absent parents before relying on definedness for pruning.
3. **Direct filtered append.** [Primitive builder append](https://github.com/vortex-data/vortex/pull/13507)
   may eliminate a temporary selected array when a host primitive already
   feeds a funded builder. Trace [ordered output](../../shardloom-vortex/src/local_primitives/native_relational_sort_output.rs) and
   the retained match consumer. Count arrays built, selected bytes copied,
   retained backing bytes and output order. Skip this route for repeated
   or reordered positions that a filter cannot express, already direct
   gathers and better encoded kernels.

Include [empty dictionaries and non-strict expressions](https://github.com/vortex-data/vortex/pull/12710),
[comparison pushdown](https://github.com/vortex-data/vortex/pull/13203) and
[distinct equality and ordering requirements](https://github.com/vortex-data/vortex/pull/13206)
in the negative controls. Audit [CPU kernel construction](https://github.com/vortex-data/vortex/pull/12716)
before any new dispatch. Keep unstable wire formats outside the release
contract. Approximate distinct counts cannot replace
[exact DISTINCT](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_membership_blocks.rs).

For each trial record the original limitation, changed proof, ordinary
and enabled results, decline, first error, actual work displaced, peak
concurrent leases, cancellation and cleanup. Stop if the current owner
already eliminates the work. Record architecture, computation and
end-to-end performance separately under the [8E decision](engine-to-production-roadmap-2027-01-01.md#8e-make-the-shared-engine-faster-before-the-next-version-bump).
Only a separately authorized complete comparison can establish a speedup.
