# ShardLoom native layout patches

The December 30 change in `src/layouts/chunked/reader.rs` forwards a
single covered child without a second queue. Combining multiple children
still preserves physical order. `src/layouts/flat/reader.rs` registers each
request when building the evaluation and puts its single-use decode inside
the consumer future. An unavailable segment can still fail a selected
projection. A failing or empty mask precedes that read, and dropping the
projection never polls it. Neither reader caches a decoded array.

The December 30 change in `src/scan/repeated_scan.rs` and `src/scan/tasks`
reuses the static predicate groups of one prepared scan when an executor
requests a single split. Each such split uses the original order and never
publishes selectivity samples. Dynamic predicates, streams and multiple
splits keep independent adaptive state. Every execution still checks file
statistics and owns its masks and usage events. Tests exercise reverse
completion, dropped tasks, changing predicates and errors between pages.

The December 24 port checks dictionary code types before a filter or
projection can attach the complete-domain flag. Lazy zone-map evaluation
uses the explicit storage allocator of its admitted child readers. Tests
exercise non-integer codes and masked or sliced dictionaries.

This directory contains the reviewed Apache-2.0 `vortex-layout` 0.97.0 registry
source. `upstream-provenance.json` records the authoritative archive, original
member hashes, license and dirty upstream revision. The workspace lockfile owns
dependency resolution; the archive's crate-local lockfile is recorded but omitted.

The December 24 filter change in `src/layouts/chunked/reader.rs` retains the
positions of an already excluded chunk without opening its reader. The 0.97
split policy can join several physical chunks in one scan. Only completed
all-false masks can bypass a child. Pending and failed masks follow normal
evaluation. Tests cover partial ranges, nested chunks and request registration.

The November 17 scalar cleanup compatibility change borrows a bounded-statistic
test value before copying its bytes. This preserves the assertion while the
pinned array provider's ScalarValue gains intrinsic nested cleanup. Production
layout execution and metadata are unchanged by that test adaptation.

The regional-aggregate reader uses the upstream `ZonedLayout::zone_maps` and
`ZoneMapSpec::aggregate_fns` accessors for typed integer extrema and null counts.
The historical aggregate getter patch is no longer required. The experimental
contract is `docs/architecture/native-regional-aggregates-2026-11-14.md`.

ShardLoom changes `src/layouts/file_stats.rs` to retain one running native
statistics tree in stream order, instead of parallel per-chunk partial trees. Unknown observations
and overflow invalidate a statistic; an all-null batch does not invalidate a
known extremum. Variable-length bounds retain independent compact bytes, and
disabled statistics do not execute input columns. Nullable root structs retain
one empty statistics set per field because root validity cannot be represented
by unmasked child bounds. Upstream aggregate functions supply the values and
precision. Variable-length minimum/maximum use bounded aggregates, including
when explicitly requested. Their 0.93 precision is conservatively inexact.

The November 8 port uses the upstream nested aggregate API and exposes counts
before producing footer tables. The file provider reserves retained tables and
construction overlap before collecting them. Legacy top-level `StatsSet` slots
remain available without lossy aggregate conversion. The admitted V1 writer
preserves its prior Sum default and absorbing overflow behavior; nested defaults
retain upstream's exclusion of Sum until its separate SumV2 contract is admitted.
Running accumulator state and scalar/schema payloads keep separate ownership.

The October 24 refresh ports those corrections to the 0.90 layout/context APIs.
Upstream repartitioning now requests exact referenced-byte costs; physical
buffer ownership and reservations remain separate. Existing production callers
retain V1 reader-cache reuse. The new V2 execution/value-cache path is not
admitted here: list coverage and source/cache allocation lifetimes need the
following warm-source package's proof. The `publish = false` manifest marker
prevents publication of this local patch. No query engine or execution fallback
is introduced.

The owning contract is
`docs/architecture/native-persisted-reuse-2026-10-11.md`. ShardLoom integration
must reserve retained state and footer workspace, prove owner release and
budget refusal, verify complete write/reopen values, and pass the frozen
lifecycle cost gate before claiming acceptance.

The nullable structural-reader correction in `src/layouts/struct_/reader.rs`
uses native mask expressions and a private validity partition. It preserves
whole-record DTypes, masks field access before null-sensitive expressions, and
keeps nullable predicate pruning conservative. The non-nullable partition path
is retained. Its contract and acceptance are tracked in
`docs/architecture/native-nullable-layout-2026-10-18.md`.

The `native_vortex_tests` CI lane runs this excluded crate's complete library
test target, including the accumulator and nullable structural-reader
regressions, plus strict library/test Clippy. It copies the reviewed
`.github/provider-locks/vortex-layout.lock` to the ignored crate-local lockfile, applies the reviewed
`vortex-array` and `vortex-io` patches and enables the provider's test harness
and local runtime. The indexed-layout and Bloom-filter golden metadata omitted
from the published archive are restored from the exact upstream revision;
provenance records their hashes and byte-identical associated test sources.
Cargo resolves additional upstream test-only dependencies for that target;
production resolution remains the root workspace's locked graph. The ordinary
ShardLoom tests separately exercise the linked provider through real native
writers, readers and resource ownership.

Five existing async trait declarations have method-local lint annotations for
`async_trait` 0.1.89's generated, redundant `must_use` attributes on boxed
futures. This permits the standalone strict Clippy target without suppressing
other warnings or changing their behavior.

Structural cache construction reserves checked backing-array capacity through
the existing session allocator before allocation. Viewed layout clones share
one cache owner; lazy reader caches retain credit until their cells are freed.
Native struct, zoned and debug chunked readers admit their per-child DType and
name-reference vectors together with the cache before producing metadata.
The indexed producer validates cardinality and releases partial values and
container credit on error. Uniform release-mode chunked readers retain only the
cache charge. The original vector-taking fallible constructor admits new cache
cells while preserving its caller-owned metadata-vector boundary.
The original caller-directed infallible constructors remain explicitly outside
allocator admission for compatibility. Name text, nested DTypes, wide-field
lookup maps, expression caches, layout-specific data other than chunk offsets,
and fixed wrapper bookkeeping are separate allocation classes.

Chunk split classification uses no backing array for uniform all/none answers.
A mixed classification admits its flag array before allocation, retains the
reservation with that array and can retry after denial. The ownership contract
and outstanding structural owners are in
`docs/architecture/native-structural-provider-ownership-2026-10-21.md`.

Chunked layouts admit their cumulative row-offset tables during deserialization
and fallible native writer construction. Independently cloned layout data shares
one immutable offset owner and its credit. Empty layouts use a static zero
boundary; child-count arithmetic, payload size and row-count accumulation are
checked. Legacy caller-directed constructors remain outside admission. Native
chunked, dictionary and flat writer paths use the admitted constructor.

Layout depth-first traversal propagates child-construction errors and terminates
that traversal. It no longer returns an apparently complete parent after denied
child admission; callers can start a fresh traversal after credit is available.

The November 9 wide-schema follow-up uses fallible lazy field lookup when
constructing struct reader metadata and resolving a logical struct slot. A
schema admission failure therefore propagates through the existing fallible
reader/layout APIs, including files without statistics to pre-resolve fields.
The child cache retains its existing admission and partial-construction cleanup.

The November 14 regional-aggregate integration also exposes the existing typed
aggregate declarations through `ZonedLayout::aggregate_functions`. It shares
the stored declaration owners without reading data or evaluating aggregates.
The November 17 provenance audit records this already-integrated accessor in
the modified-source inventory; it does not change its implementation.

## Dictionary selection scope, December 12, 2026

The local reader grants the complete-domain fact only to a projection over
the entire row range that actually returned every code. A pending mask may
narrow the codes even when its declared extent spans the whole file.
Fallible predicates and projections apply to selected codes in row order.
A filter restores positions in the original mask by rank. Nullable codes
also require row evaluation for filters that can accept a null.

The regression fixture represents an incoming file with a truthful
`all_values_referenced` declaration. Its full minimum is zero. Both a
slice and a delayed mask exclude zero and must return seven. Division by
an excluded zero must succeed, then fail when the zero is selected again.
The nullable fixture applies `IS NULL` over a masked range beginning at row
one. The filter and projection must agree on null codes and codes that point
to null values. The filter must preserve the positions within the range.

This is a local correction on the reviewed 0.93.0 provider. The upstream
[selection issue](https://github.com/vortex-data/vortex/pull/12053) and
[fallible expression issue](https://github.com/vortex-data/vortex/pull/12214)
also appear in the [0.96.0 release](https://github.com/vortex-data/vortex/releases/tag/0.96.0).
Keep the regression cases when evaluating a later pin.
