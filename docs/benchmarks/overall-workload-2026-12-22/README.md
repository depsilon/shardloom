# Overall workload, December 22

The [sealed join preparation](shared-sealed-dimension-matches/README.md) build is the
current four-input reference. The [timing table](shared-sealed-dimension-matches/timings.md)
covers all 111 statements per input, plus the 109 answers comparable
across all four engines. Each row preserves its own decision and parent.

[G220, static page filters](shared-static-page-filters/README.md)
changed direct Vortex only. [G221, Vortex leaf ownership](shared-bounded-vortex-leaves/README.md)
and [G222, physical read alignment](shared-aligned-file-probes/README.md)
were dropped against G220. G223 includes the retained G220 reader.
Its direct Vortex engine time rose by 115.358 ms against that reader.

[G224, completed group thresholds](shared-completed-group-thresholds/README.md)
reduced key gathers but left the full source replay. The [paired comparison](shared-completed-group-thresholds/comparison.md)
shows the regressions that kept G223 as the reference.
[G225, completed sum reuse](shared-completed-sum-reuse/README.md)
removed that replay. It improved the repeated-input query on all four
readers but lost on the [overall comparison](shared-completed-sum-reuse/comparison.md).

[G226, touched decimal groups](shared-touched-decimal-groups/README.md) tested a bounded
partial table above eight groups. The [four-input comparison](shared-touched-decimal-groups/comparison.md)
records the loss against G223. The runtime change was removed.

[G227, small integer groups](shared-small-integer-groups/README.md) resolved only touched
keys for compatible signed measures. The [four-input comparison](shared-small-integer-groups/comparison.md)
records the loss against G223. The runtime change was removed.

[G228, conditional group measures](shared-conditional-group-measures/README.md) used one
predicate across compatible contributions. The [four-input comparison](shared-conditional-group-measures/comparison.md)
records the loss against G223. The runtime change was removed.

[G229, checked join handoff](shared-join-output-handoff/README.md) reused whole probe
fields on exact identity selections. The [four-input comparison](shared-join-output-handoff/comparison.md)
records the Parquet loss against G223. The runtime change was removed.

[G230, mixed field validation](shared-mixed-field-validation/README.md) checked required fields
before selecting late payloads. The [comparison](shared-mixed-field-validation/comparison.md)
records the complete Parquet decision against G223 and the work on
independent sources. The runtime change was removed.

[G231, integer dictionary totals](shared-integer-code-totals/README.md) consumed signed integer codes
before expansion. Its [comparison](shared-integer-code-totals/comparison.md) records all 444 results
and the complete Parquet decision against G223. The change was removed.

[G232, mixed column coverage](shared-mixed-column-coverage/README.md) tested reusing individual
completed fields while reading the rest. Its [comparison](shared-mixed-column-coverage/comparison.md)
records all 444 results against G223. The change was removed.

[G233, parent ordinal suffix lookup](shared-parent-suffix-lookup/README.md) tested sharing one
sealed pair directory with the scan. The narrower lookup helped Q09
on Parquet, but the full workflow increased. G223 remains the reference.
[All 444 comparisons](shared-parent-suffix-lookup/comparison.md) use G223 as the parent.

[G234, group identity on repeated matches](shared-probe-group-identity/README.md) kept the full equality
test on distinct source records. Avoiding repeated group lookups in one
probe batch saved little on Q10. G223 remains the reference.
[All 444 comparisons](shared-probe-group-identity/comparison.md) use G223 as the parent.

[G235, weighted conditional joins](shared-weighted-conditional-joins/README.md) reduced the number of indexed keys
but required probing the larger population. Q12 slowed on all three
admitted inputs. G223 remains the reference.
[All 444 comparisons](shared-weighted-conditional-joins/comparison.md) use G223 as the parent.

[G236, ordered decimal predicates](shared-ordered-decimal-filters/README.md) reduced Q06 engine time across all four
inputs. The complete Parquet decision was slower. G223 remains the
reference.
[All 444 comparisons](shared-ordered-decimal-filters/comparison.md) use G223 as the parent.

[G237, narrow private decimal intermediates](shared-narrow-private-decimal-coefficients/README.md) removed 82,184,720 bytes of cumulative
coefficient storage on the independent control. The complete Parquet
workflow was slower. Keep G223 as the reference.
[All 444 comparisons](shared-narrow-private-decimal-coefficients/comparison.md) use G223 as the parent.

[G238, restricted replay recording](shared-restricted-replay-domain/README.md) reduced replay on 84 of 320 independent
controls with no increases. The complete Parquet workflow rose by 304.461 ms.
Keep G223 and remove the candidate.
[All 444 comparisons](shared-restricted-replay-domain/comparison.md) use G223 as the parent.

[G239, counted inequality witnesses](shared-counted-inequality-witnesses/README.md) removed replay in 96 of 320 controls.
The complete Parquet workflow rose by 321.317 ms. Keep G223 and remove
the candidate.
[All 444 comparisons](shared-counted-inequality-witnesses/comparison.md) use G223 as the parent.

[G240, composed sealed dimensions](shared-composed-sealed-dimensions/README.md) bypassed two intermediate
projections for 251,801 rows on a separate Q09 control. The complete
Parquet workflow rose by 367.062 ms. Drop G240 and keep G223.
[All 444 comparisons](shared-composed-sealed-dimensions/comparison.md) use G223 as the parent.

[G243, universal physical execution](shared-universal-physical-execution/README.md) was the first integration.
All 444 answers passed. The Parquet workflow changed by +214.981 ms
(+4.95%) against G223. The [ordinary verdict](shared-universal-physical-execution/timings.md)
remains recorded. The follow-up below uses the same retained parent.

[G244, shared execution across providers](shared-provider-inheritance/README.md)
verified all 444 answers. Its 111 Parquet workflows changed by +250.116 ms
(+5.76%) against G223. The [recorded decision](shared-provider-inheritance/timings.md)
was `drop`. G223 remains the accepted performance reference.
The maintainer requested a stop for review with the implementation intact.

[G245, shared physical execution decisions](shared-physical-execution-decisions/README.md)
verified 444 results. Its 111 Parquet workflows changed by +91.585 ms
(+2.11%) against G223. The [decision](shared-physical-execution-decisions/timings.md)
was `drop`. G223 remains the performance reference.
The implementation is preserved for review.

[G246, shared representation parity](shared-representation-parity/README.md)
verified 444 results and the accepted monthly cast on each input. Its
111 Parquet workflows changed by +115.631 ms (+2.66%) against G223.
The decision was `drop`. G223 stays the performance reference. The
[execution record](../evidence/physical-parity-2027-01-01/README.md#integrated-execution)
documents architectural acceptance separately.

[G247, shared arithmetic consumers](shared-arithmetic-consumers/README.md)
and [G248, validated probe positions](shared-validated-probe-positions/README.md)
each record one informational pass after installed verification. Each
verified all 444 results. Neither carries a performance decision. G223
and G246 retain their existing roles.

The [packed rank comparison](shared-shared-packed-rank/comparison.md) pairs
the retained index change with its direct parent across all four inputs.
The [integrated control comparison](shared-complete-dimension-matches/comparison.md)
pairs all 444 observations through the complete dimension change and
ranks remaining gaps without subtracting faster queries.

| Change | Parent | Parquet engine, s | Parquet SQL through Arrow, s | Outcome |
| --- | --- | ---: | ---: | --- |
| [Shared ownership checks](shared-ownership/README.md) | Ordered witnesses | 10.737499 | 11.157397 | Correctness control, generated loss preserved |
| [Direct join extrema](validated-join-extrema/README.md) | Shared ownership | 10.858917 | 11.288636 | Drop |
| [Compact grouped totals](compact-grouped-totals/README.md) | Shared ownership | 10.436613 | 10.838481 | Retain |
| [Ordered group boundaries](ordered-group-ranges/README.md) | Compact grouped totals | 10.155747 | 10.557342 | Retain |
| [Exact decimal blocks](decimal-block-totals/README.md) | Ordered group boundaries | 9.862277 | 10.262310 | Retain |
| [Shared range consumers](shared-range-consumers/README.md) | Exact decimal blocks | 9.794705 | 10.183822 | Retain |
| [Bounded coefficient selection](bounded-coefficients/README.md) | Shared range consumers | 9.796709 | 10.193075 | Drop |
| [Weighted join counts](weighted-join-counts/README.md) | Shared range consumers | 9.577241 | 9.969464 | Retain |
| [Selected join output](selected-join-output/README.md) | Weighted join counts | 9.563081 | 9.957873 | Retain |
| [Typed decimal arithmetic](typed-decimal-arithmetic/README.md) | Selected join output | 9.383148 | 9.773576 | Retain |
| [Grouped integer pairs](grouped-integer-pairs/README.md) | Typed decimal arithmetic | 9.411279 | 9.806771 | Drop |
| [Shared text alternatives](shared-text-alternatives/README.md) | Typed decimal arithmetic | 9.158833 | 9.552010 | Retain |
| [Joined key selection](joined-key-selection/README.md) | Shared text alternatives | 9.170433 | 9.563692 | Drop |
| [Early composite match filtering](join-match-screening/README.md) | Shared text alternatives | 9.084995 | 9.475088 | Retain |
| [Join domain propagation](join-domain-propagation/README.md) | Early composite match filtering | 8.783626 | 9.172740 | Retain |
| [Shared grouped inputs](shared-group-domains/README.md) | Join domain propagation | 8.612176 | 9.008318 | Retain |
| [Selective nested join inputs](selective-probe-domains/README.md) | Shared grouped inputs | 8.318309 | 8.708758 | Retain |
| [Conditional join counts](conditional-counted-joins/README.md) | Selective nested join inputs | 8.292971 | 8.687353 | Retain |
| [Composite join domains](shared-join-components/README.md) | Conditional join counts | 8.271468 | 8.664197 | Retain |
| [Filtered groups](shared-filtered-groups/README.md) | Composite join domains | 8.118421 | 8.513543 | Retain |
| [Shared materialized sources](materialized-source-ownership/README.md) | Filtered groups | 7.939361 | 8.337198 | Retain |
| [Resident replay ranges](shared-resident-ranges/README.md) | Shared materialized sources | 7.897156 | 8.290313 | Retain |
| [Calculated join reductions](shared-join-reductions/README.md) | Resident replay ranges | 7.580511 | 7.976965 | Retain |
| [Parallel ordered witnesses](shared-witness-ranges/README.md) | Calculated join reductions | 7.514381 | 7.908729 | Retain |
| [Ordered decimal groups](shared-ordered-partials/README.md) | Parallel ordered witnesses | 7.512482 | 7.904900 | Retain |
| [Shared join chains](shared-chain-reductions/README.md) | Ordered decimal groups | 7.189656 | 7.584264 | Retain |
| [Shared prefix workers](shared-prefix-workers/README.md) | Shared join chains | 7.077431 | 7.473341 | Retain |
| [Shared worker grants](shared-worker-grants/README.md) | Shared prefix workers | 7.170469 | 7.583848 | Keep fix, timing loss preserved |
| [Shared build ranges](shared-build-ranges/README.md) | Shared worker grants | 6.962321 | 7.358045 | Retain |
| [Shared group prefixes](shared-group-prefixes/README.md) | Shared build ranges | 6.791489 | 7.199101 | Retain |
| [Text prefix workers](text-prefix-workers/README.md) | Shared group prefixes | 6.504841 | 6.901606 | Retain |
| [Shared witness partials](shared-witness-partials/README.md) | Text prefix workers | 6.436335 | 6.835060 | Retain |
| [Shared set counts](shared-set-counts/README.md) | Shared witness partials | 6.469429 | 6.870670 | Drop |
| [Shared nested reads](shared-prefilled-ranges/README.md) | Shared witness partials | 6.361249 | 6.763222 | Retain |
| [Shared join directories](shared-join-directories/README.md) | Shared nested reads | 6.375128 | 6.777490 | Drop |
| [Shared integer build positions](shared-integer-build-positions/README.md) | Shared nested reads | 6.282434 | 6.681169 | Retain |
| [Shared filtered build workers](shared-filtered-build-workers/README.md) | Shared integer build positions | 6.281238 | 6.680262 | Retain |
| [Shared range balance](shared-range-balance/README.md) | Shared filtered build workers | 6.148731 | 6.536973 | Retain |
| [Shared set membership](shared-set-membership/README.md) | Shared range balance | 6.089032 | 6.481920 | Retain |
| [Shared batch reductions](shared-batch-reductions/README.md) | Shared set membership | 6.024786 | 6.429349 | Retain |
| [Shared group delivery](shared-group-delivery/README.md) | Shared batch reductions | 6.065731 | 6.467274 | Drop |
| [Shared window ranges](shared-window-ranges/README.md) | Shared batch reductions | 5.991949 | 6.390502 | Retain |
| [Shared range pipeline](shared-range-pipeline/README.md) | Shared window ranges | 6.021288 | 6.418030 | Drop |
| [Shared batch builds](shared-batch-builds/README.md) | Shared window ranges | 6.026619 | 6.429653 | Drop |
| [Shared probe partitions](shared-probe-partitions/README.md) | Shared window ranges | 5.953661 | 6.351414 | Retain |
| [Shared ready ranges](shared-ready-ranges/README.md) | Shared probe partitions | 6.017929 | 6.421414 | Drop |
| [Shared recording workers](shared-recording-workers/README.md) | Shared probe partitions | 5.953511 | 6.351976 | Retain CPU change, timing loss preserved |
| [Ordered group completion](shared-ordered-completion/README.md) | Shared recording workers | 5.934364 | 6.337345 | Retain |
| [Elastic admission](shared-adaptive-grants/README.md) | Ordered group completion | 5.924828 | 6.322227 | Retain |
| [Conditional counts](shared-conditional-ranges/README.md) | Elastic admission | 5.957628 | 6.358557 | Retain CPU change, timing loss preserved |
| [Shared claims](shared-reduction-claims/README.md) | Conditional counts | 5.984129 | 6.389868 | Retain CPU change, timing loss preserved |
| [Range handoffs](shared-range-handoff/README.md) | Shared claims | 5.997128 | 6.400982 | Drop |
| [Shared ordering bound](shared-ranking-cutoff/README.md) | Shared claims | 6.002024 | 6.410201 | Retain CPU change, timing loss preserved |
| [Live reader reductions](shared-live-reductions/README.md) | Shared ordering bound | 5.964179 | 6.367579 | Retain |
| [Batch progress checks](shared-batch-progress/README.md) | Live reader reductions | 5.697568 | 6.093148 | Retain |
| [Shared reduction ownership](shared-reduction-ownership/README.md) | Batch progress checks | 5.751017 | 6.155729 | Retain CPU change, timing loss preserved |
| [Shared ordered publication](shared-ordered-publication/README.md) | Shared reduction ownership | 5.782118 | 6.184155 | Keep fix, timing loss preserved |
| [Shared source grants](shared-source-grants/README.md) | Shared ordered publication | 5.772081 | 6.169711 | Retain |
| [Shared integer membership](shared-integer-distinct/README.md) | Shared source grants | 5.854211 | 6.272399 | Retain CPU change, timing loss preserved |
| [Shared page credits](shared-page-credits/README.md) | Shared integer membership | 5.727168 | 6.132712 | Retain |
| [Shared reduction inputs](shared-reduction-input/README.md) | Shared page credits | 5.514863 | 5.919993 | Retain |
| [Shared bound readers](shared-bound-readers/README.md) | Shared reduction inputs | 5.457343 | 5.863162 | Retain |
| [Shared row extents](shared-row-extents/README.md) | Shared bound readers | 5.413257 | 5.814554 | Retain |
| [Ordered join boundaries](shared-ordered-key-proofs/README.md) | Shared row extents | 5.454265 | 5.855220 | Drop |
| [Provider integration](coordinated-providers/README.md) | Shared row extents | 5.484385 | 5.893614 | Drop |
| [Indexed record fields](indexed-record-fields/README.md) | Shared row extents | 5.438853 | 5.845257 | Drop |
| [Ordered index admission](shared-index-admission/README.md) | Shared row extents | 5.424747 | 5.827566 | Keep fix, timing loss preserved |
| [Native provider update](flat-provider-intake/README.md) | Ordered index admission | 5.433498 | 5.838526 | Required update, timing loss preserved |
| [Filtered consumers](shared-filtered-consumers/README.md) | Native provider update | 5.412360 | 5.817975 | Retain |
| [Filtered pages](shared-filtered-pages/README.md) | Filtered consumers | 5.398317 | 5.802033 | Retain |
| [Physical groups](shared-physical-groups/README.md) | Filtered pages | 5.429024 | 5.837340 | Retain CPU change, timing loss preserved |
| [Ranked payloads](shared-ranked-payloads/README.md) | Physical groups | 5.407777 | 5.814803 | Retain |
| [Witness inputs](shared-witness-inputs/README.md) | Ranked payloads | 5.422098 | 5.832706 | Drop |
| [Join marks](shared-join-marks/README.md) | Ranked payloads | 5.401006 | 5.809059 | Retain |
| [Scalar demand](shared-scalar-demand/README.md) | Join marks | 5.380977 | 5.794531 | Retain |
| [Order ranges](shared-order-ranges/README.md) | Scalar demand | 5.265977 | 5.668800 | Retain |
| [Group windows](shared-group-windows/README.md) | Order ranges | 5.407743 | 5.825723 | Drop |
| [Unique join marks](shared-unique-marks/README.md) | Order ranges | 5.279000 | 5.681539 | Drop |
| [Build assistance](shared-build-assistance/README.md) | Order ranges | 5.354392 | 5.763924 | Drop |
| [Projected keys](shared-projected-keys/README.md) | Order ranges | 6.151495 | 6.567937 | Drop |
| [Shared decimal selection](shared-decimal-selection/README.md) | Order ranges | 5.596222 | 6.019403 | Keep fix, timing loss preserved |
| [Selected builds](shared-selected-build/README.md) | Shared decimal selection | 5.386224 | 5.798531 | Retain |
| [Group overlap](shared-group-overlap/README.md) | Selected builds | 5.402171 | 5.824427 | Drop |
| [Probe batches](shared-probe-batches/README.md) | Selected builds | 5.431443 | 5.839112 | Drop |
| [Probe consumers](shared-probe-consumers/README.md) | Selected builds | 5.294290 | 5.694406 | Retain |
| [Matched groups](shared-matched-groups/README.md) | Probe consumers | 5.310779 | 5.721199 | Drop |
| [Integer totals](shared-integer-totals/README.md) | Probe consumers | 5.086711 | 5.492456 | Retain |
| [Scalar match fold](shared-scalar-match-fold/README.md) | Integer totals | 4.996944 | 5.406176 | Retain |
| [Sampled group keys](shared-sampled-group-keys/README.md) | Scalar match fold | 4.959838 | 5.368258 | Retain |
| [Small join intervals](shared-small-join-intervals/README.md) | Sampled group keys | 4.866686 | 5.271353 | Retain |
| [Bound join probes](shared-bound-join-probes/README.md) | Small join intervals | 4.800388 | 5.206247 | Retain |
| [Text domain reuse](shared-text-domain-reuse/README.md) | Bound join probes | 4.749571 | 5.153296 | Retain |
| [Referenced labels](shared-referenced-labels/README.md) | Text domain reuse | 4.744859 | 5.148153 | Retain |
| [Filtered payload checks](shared-filtered-payload-checks/README.md) | Referenced labels | 4.739865 | 5.146554 | Retain |
| [Ranked order keys](shared-ranked-order-keys/README.md) | Filtered payload checks | 4.734484 | 5.142991 | Retain |
| [Completed totals](shared-completed-total-ranking/README.md) | Ranked order keys | 4.670771 | 5.071260 | Retain |
| [Typed group merges](shared-typed-group-merges/README.md) | Completed totals | 4.703826 | 5.112223 | Drop |
| [Ordering candidate masks](shared-ordering-candidate-masks/README.md) | Completed totals | 4.675467 | 5.086854 | Drop |
| [Joined measure pages](shared-joined-measure-pages/README.md) | Completed totals | 4.656423 | 5.060688 | Retain |
| [Shared selected value validation](shared-shared-selected-value-validation/README.md) | Joined measure pages | 4.702479 | 5.106134 | Drop |
| [Grouped join payload admission](shared-joined-key-ownership/README.md) | Joined measure pages | 4.731713 | 5.140900 | Drop |
| [Bound decimal arithmetic](shared-bound-decimal-arithmetic/README.md) | Joined measure pages | 4.615198 | 5.025452 | Retain |
| [Ordered witness marks](shared-ordered-witness-marks/README.md) | Bound decimal arithmetic | 4.581885 | 4.983006 | Retain |
| [Boolean result words](shared-boolean-result-words/README.md) | Ordered witness marks | 4.514699 | 4.914316 | Retain |
| [Borrowed text segments](shared-borrowed-text-segments/README.md) | Boolean result words | 4.635204 | 5.053445 | Drop |
| [Short page cutoffs](shared-short-page-cutoffs/README.md) | Boolean result words | 4.507986 | 4.902397 | Retain |
| [Grouped keys and masks](shared-grouped-keys-and-masks/README.md) | Short page cutoffs | 4.526944 | 4.935691 | Drop |
| [Composite keys and masks](shared-composite-keys-and-masks/README.md) | Short page cutoffs | 4.603417 | 5.020901 | Drop |
| [Covered filter keys](shared-covered-filter-keys/README.md) | Short page cutoffs | 4.510159 | 4.914424 | Drop |
| [Bounded winner order](shared-bounded-winner-order/README.md) | Short page cutoffs | 4.529308 | 4.929371 | Drop |
| [Nullable integer blocks](shared-nullable-integer-blocks/README.md) | Short page cutoffs | 4.518753 | 4.930830 | Drop |
| [Window boundaries](shared-window-boundaries/README.md) | Short page cutoffs | 4.603146 | 5.009176 | Drop |
| [Membership coordinates](shared-membership-coordinates/README.md) | Short page cutoffs | 4.576318 | 4.983263 | Drop |
| [Balanced worker claims](shared-balanced-claims/README.md) | Short page cutoffs | 4.563346 | 4.963438 | Drop |
| [First claim publication](shared-first-claim-publication/README.md) | Short page cutoffs | 4.537010 | 4.936879 | Drop |
| [Integrated workload control](shared-integrated-control/README.md) | Short page cutoffs | 4.574243 | 4.981257 | Integrated control, loss preserved |
| [Checked decimal pages](shared-checked-decimal-pages/README.md) | Integrated workload control | 4.527859 | 4.927960 | Retain |
| [Shared ranked stripe selection](shared-ranked-stripe-selection/README.md) | Checked decimal pages | 4.548268 | 4.946698 | Drop |
| [Shared integer match domains](shared-integer-match-domains/README.md) | Checked decimal pages | 4.506898 | 4.905698 | Retain |
| [Typed temporal scans](shared-typed-temporal-scans/README.md) | Shared integer match domains | 4.230018 | 4.630555 | Retain |
| [Exact source integer aggregates](shared-exact-source-integer-aggregates/README.md) | Typed temporal scans | 4.215122 | 4.609008 | Retain |
| [Carried group keys](shared-carried-group-keys/README.md) | Exact source integer aggregates | 4.199605 | 4.589339 | Retain |
| [Sliced group keys](shared-carried-key-slices/README.md) | Carried group keys | 4.210307 | 4.608908 | Drop |
| [Ranked source ordinals](shared-ranked-source-ordinals/README.md) | Carried group keys | 4.359209 | 4.787430 | Drop |
| [Filtered region reads](shared-shared-filtered-region-reads/README.md) | Carried group keys | 4.217054 | 4.616823 | Drop |
| [Composed decimal arithmetic](shared-composed-decimal-arithmetic/README.md) | Carried group keys | 4.267236 | 4.669129 | Drop |
| [Integer groups across match frames](shared-matched-integer-pairs/README.md) | Carried group keys | 4.191155 | 4.586783 | Retain |
| [Exact duplicate join contributions](shared-duplicate-join-contributions/README.md) | Integer groups across match frames | 4.180687 | 4.581720 | Retain |
| [Branch domains before joins](shared-branch-join-domains/README.md) | Exact duplicate join contributions | 4.082498 | 4.485699 | Retain |
| [Repeated probe measures](shared-repeated-probe-measures/README.md) | Branch domains before joins | 4.116278 | 4.517125 | Drop |
| [Bounds across row comparisons](shared-crossed-source-filters/README.md) | Branch domains before joins | 4.089096 | 4.489335 | Drop |
| [Complete dimension matches](shared-complete-dimension-matches/README.md) | Branch domains before joins | 4.053979 | 4.451159 | Retain |
| [Compact ordered keys](shared-compact-ordered-keys/README.md) | Complete dimension matches | 4.070853 | 4.469475 | Drop |
| [Ordered probe masks](shared-ordered-probe-masks/README.md) | Complete dimension matches | 4.060591 | 4.463006 | Drop |
| [Bounded ordered index](shared-bounded-ordered-index/README.md) | Complete dimension matches | 4.082475 | 4.483146 | Keep memory fix · Timing drop |
| [Matched calendar groups](shared-matched-calendar-groups/README.md) | Bounded ordered index | 4.186059 | 4.586012 | Drop |
| [Packed join ranks](shared-shared-packed-rank/README.md) | Bounded ordered index | 4.062068 | 4.461359 | Retain |
| [Bound filter terms](shared-bound-filter-terms/README.md) | Packed join ranks | 4.026145 | 4.428131 | Retain |
| [Inherited match checks](shared-inherited-match-checks/README.md) | Bound filter terms | 4.008104 | 4.406987 | Retain |
| [Grouped match products](shared-shared-grouped-match-products/README.md) | Inherited match checks | 4.086706 | 4.503731 | Drop |
| [Grouped dimension contributions](shared-grouped-dimension-contributions/README.md) | Inherited match checks | 3.991193 | 4.394474 | Retain |
| [Sealed join preparation](shared-sealed-dimension-matches/README.md) | Grouped dimension contributions | 3.943040 | 4.341663 | Retain |
| [Completed group thresholds](shared-completed-group-thresholds/README.md) | Sealed join preparation | 3.990242 | 4.389067 | Drop |
| [Completed sum reuse](shared-completed-sum-reuse/README.md) | Sealed join preparation | 4.051059 | 4.466345 | Drop |
| [Touched decimal groups](shared-touched-decimal-groups/README.md) | Sealed join preparation | 3.994989 | 4.397163 | Drop |
| [Small integer groups](shared-small-integer-groups/README.md) | Sealed join preparation | 3.939186 | 4.344100 | Drop |
| [Conditional group measures](shared-conditional-group-measures/README.md) | Sealed join preparation | 3.974862 | 4.373634 | Drop |
| [Checked join handoff](shared-join-output-handoff/README.md) | Sealed join preparation | 3.964848 | 4.367397 | Drop |
| [Mixed field validation](shared-mixed-field-validation/README.md) | Sealed join preparation | 3.994222 | 4.398198 | Drop |
| [Integer dictionary totals](shared-integer-code-totals/README.md) | Sealed join preparation | 4.007541 | 4.534707 | Drop |
| [Mixed column coverage](shared-mixed-column-coverage/README.md) | Sealed join preparation | 4.493514 | 5.188904 | Drop |
| [Parent ordinal suffix lookup](shared-parent-suffix-lookup/README.md) | Sealed join preparation | 3.998038 | 4.398650 | Drop |
| [Probe group identity](shared-probe-group-identity/README.md) | Sealed join preparation | 4.012865 | 4.414326 | Drop |
| [Weighted conditional joins](shared-weighted-conditional-joins/README.md) | Sealed join preparation | 4.026775 | 4.427749 | Drop |
| [Ordered decimal filters](shared-ordered-decimal-filters/README.md) | Sealed join preparation | 3.972711 | 4.375333 | Drop |
| [Narrow private decimal coefficients](shared-narrow-private-decimal-coefficients/README.md) | Sealed join preparation | 4.025699 | 4.431437 | Drop |
| [Restrict replay to a shared key domain](shared-restricted-replay-domain/README.md) | Sealed join preparation | 4.118229 | 4.646124 | Drop |
| [Consume paired witnesses as weighted counts](shared-counted-inequality-witnesses/README.md) | Sealed join preparation | 4.138733 | 4.662980 | Drop |
| [Compose sealed dimensions before assembling payloads](shared-composed-sealed-dimensions/README.md) | Sealed join preparation | 4.156943 | 4.708725 | Drop |
| [Universal physical execution](shared-universal-physical-execution/README.md) | Sealed join preparation | 4.044075 | 4.556643 | Review, recorded drop |
| [Shared execution across providers](shared-provider-inheritance/README.md) | Sealed join preparation | 4.050079 | 4.591778 | Review, recorded drop |
| [Shared physical execution decisions](shared-physical-execution-decisions/README.md) | Sealed join preparation | 4.008301 | 4.433248 | Review, recorded drop |
| [Shared representation parity](shared-representation-parity/README.md) | Sealed join preparation | 4.009173 | 4.457294 | Review, recorded drop |

### CPU and parallelism

Worker measurements paused on December 29. The final CPU report
below belongs to [Ordered witness marks](shared-ordered-witness-marks/README.md).
Later workflow results appear only in the table above.

[Ordered witness marks](shared-ordered-witness-marks/README.md)
passed all 444 checks. The Parquet workflow saved 42.446 ms.
Q04 improved on every input. The CPU study finished as the
maintainer paused further worker measurements.
The [CPU check](worker-scaling-ordered-witness-marks/README.md)
verified 1,332 answers. Four workers averaged 84.9% and automatic ten
averaged 69.0%. Both settings remain below 90%.

[Bound decimal arithmetic](shared-bound-decimal-arithmetic/README.md)
passed all 444 checks. Parquet saved 35.237 ms over the prior workflow.
Q01 improved on all four inputs. The integration hold is resolved.
The [CPU check](worker-scaling-bound-decimal-arithmetic/README.md)
verified 1,332 answers. Four workers averaged 84.5% and automatic ten
averaged 68.3%. Both settings remain below 90%.

[Grouped join payload admission](shared-joined-key-ownership/README.md)
passed all 444 checks. Q03 and Q10 recovered 240.687 ms.
Drop the trial after an 80.212 ms Parquet workflow loss.

[Shared selected value validation](shared-shared-selected-value-validation/README.md)
passed all 444 checks. Q03 and Q10 saved 160.596 ms across four
inputs. Drop the trial after a 45.446 ms Parquet workflow loss.

[Joined measure pages](shared-joined-measure-pages/README.md) passed
all 444 answer checks. The Parquet workflow fell by 10.572 ms.
Q03 and Q10 added 255.033 ms of engine work across the four inputs.
Integration waited for the [carried-key checks](shared-bound-decimal-arithmetic/README.md).
The [CPU check](worker-scaling-joined-measure-pages/README.md)
verified 1,332 answers. Four workers averaged 84.5% and automatic ten
averaged 68.2%. Both settings remain below 90%.

[Ordering candidate masks](shared-ordering-candidate-masks/README.md)
passed all 444 checks. The 36 ordering calls saved 46.120 ms in the
engine, but the complete Parquet workflow rose 15.593 ms. Dropped.

The [typed group merge trial](shared-typed-group-merges/README.md)
passed all 444 checks. The 111 Parquet workflows took 40.963 ms
longer. Ranked accounts gained 22.445 ms across four inputs, but
single and paired keys took 12.746 ms more. Drop the trial and
keep ranking by completed totals. The [TPC-H work list](shared-typed-group-merges/tpch.md)
uses the retained parent for all 22 queries.

The [completed totals build](shared-completed-total-ranking/README.md)
passed all 444 answers. The 111 Parquet workflows saved 71.731 ms.
Across all four inputs engine time fell by 337.414 ms. The final
owner ranks groups after every worker has contributed. It uses the
same precision and NULL rules as full publication.
The [CPU check](worker-scaling-completed-total-ranking/README.md)
verified 1,332 answers. Four workers averaged 84.7% and automatic ten
averaged 68.6%. Both settings remain below 90%.

The [shared ordering build](shared-ranked-order-keys/README.md)
passed all 444 answers. Parquet saved 3.563 ms from SQL through
Arrow. Across the four inputs, workflow time rose by 6.996 ms.
Ordering DISTINCT groups used 16.9% less engine time. Workers
and the final merge share one rank per row and break ties by input position.
The [CPU check](worker-scaling-ranked-order-keys/README.md)
verified 1,332 answers. Four workers averaged 84.6% and automatic ten
averaged 68.0%. Both settings remain below 90%.

The [filtered payload build](shared-filtered-payload-checks/README.md)
passed 444 answers. The Parquet workflow saved 1.599 ms. Across
all four inputs the workflow saved 291.635 ms. Top-K used 12.8%
less engine time. The [CPU check](worker-scaling-filtered-payload-checks/README.md)
verified 1,332 answers. Four workers averaged 84.5% and automatic ten
averaged 68.3%. All three settings spent less CPU on wide Top-K.

The [referenced labels build](shared-referenced-labels/README.md)
passed all 444 answers. The Parquet workflow
saved 5.144 ms and the four inputs saved 148.683 ms. The
[CPU check](worker-scaling-referenced-labels/README.md) verified 1,332
answers. Four workers averaged 84.6% and automatic ten averaged 68.5%.
The 16 mixed grouping calls used less CPU on every setting.

The [text domain build](shared-text-domain-reuse/README.md)
passed all 444 answers. The Parquet workflow saved
52.951 ms and the four inputs saved 151.911 ms. The
[CPU check](worker-scaling-text-domain-reuse/README.md) verified 1,332
answers. Four workers averaged 84.6% and automatic ten averaged 67.6%.
The 16 mixed grouping calls used less CPU on every setting.

The [bound probe build](shared-bound-join-probes/README.md)
passed all 444 answers. Parquet saved 65.106 ms and
the four inputs saved 301.555 ms. The [CPU check](worker-scaling-bound-join-probes/README.md)
verified all 1,332 answers. Four workers averaged 84.6% and automatic
ten averaged 68.4%. The 60 larger joins used less CPU on every setting.

The [small interval build](shared-small-join-intervals/README.md)
passed all 444 answers. The Parquet workflow saved
96.906 ms and the four inputs saved 457.103 ms. The larger join controls
regressed. The [CPU check](worker-scaling-small-join-intervals/README.md)
verified 1,332 answers. Four workers averaged 84.7% and automatic ten
averaged 68.5%.

The [sampled grouping build](shared-sampled-group-keys/README.md)
passed all 444 answers. Parquet saved 37.918 ms
and the four inputs saved 128.340 ms. The
[CPU check](worker-scaling-sampled-group-keys/README.md) verified 1,332
answers. Four workers averaged 84.9% and automatic ten averaged 68.8%.

The [scalar join build](shared-scalar-match-fold/README.md) passed
all 444 answers. Parquet saved 86.280 ms and the
four inputs saved 230.075 ms. The [CPU check](worker-scaling-scalar-match-fold/README.md)
verified 1,332 answers. Four workers averaged 84.9% and automatic ten
averaged 68.8%. Both remain below the 90% goal.

The [integer totals build](shared-integer-totals/README.md) passed
all 444 answers. Parquet saved 201.950 ms and the
four inputs saved 741.769 ms. The [CPU check](worker-scaling-integer-totals/README.md)
verified 1,332 answers. Four workers averaged 84.9% and automatic ten
averaged 68.7%. Both remain below the 90% goal.

The [shared probe build](shared-probe-consumers/README.md) moved grouping
and ordered prefixes onto the sealed join. All 444 answers passed.
Parquet saved 104.126 ms and all inputs together saved 542.432 ms.
The [CPU check](worker-scaling-probe-consumers/README.md) verified 1,332
answers at 85.3% with four workers and 69.1% with automatic ten.

The [probe and gather trial](shared-probe-batches/README.md) passed
all 444 answers. The four-input total improved by 279.621 ms, but
Parquet took 40.580 ms longer. Drop the combined change.

The [group overlap trial](shared-group-overlap/README.md) passed
all 444 answers. The four-input total fell by 109.12 ms, driven by
ORC alone. Drop the trial because Parquet took 25.896 ms longer.

The [selected join build](shared-selected-build/README.md) passed
all 444 answers. The Parquet workflow fell
from 6.019 to 5.799 s. All four inputs improved overall, though Q03
took longer on each. The [CPU check](worker-scaling-selected-build/README.md)
verified 1,332 answers. Four workers averaged 85.0% and automatic ten
averaged 68.6%. The 90% goal remains open.

The [decimal selection fix](shared-decimal-selection/README.md) was
retained. An excluded coefficient could cause a valid selection
to fail. Keep the fix and preserve the timing loss on all four inputs.
All 444 answers passed. The [CPU check](worker-scaling-decimal-selection/README.md)
verified 1,332 answers. Average use fell to 83.0% on four workers and
67.0% on automatic ten. The 90% goal remains open.

The [projected key trial](shared-projected-keys/README.md) built fewer
keys in three independent controls, but the Parquet workflow took
899.137 ms longer. All four totals rose. The trial was dropped.

The [join build handoff](shared-build-assistance/README.md) was dropped.
All 444 answers passed. Every input took longer, including a 95.124 ms
loss on Parquet. There was no new CPU measurement.

The [unique join marks trial](shared-unique-marks/README.md) was dropped.
All 444 answers passed. Parquet took 12.739 ms longer. No separate
CPU run followed the loss.

The [group scheduling trial](shared-group-windows/README.md) was dropped.
All 444 answers passed. Parquet took 156.9 ms longer and all four inputs
took longer overall. Its CPU check was stopped. The separate
[worker trace](worker-stage-costs/README.md) covers the retained build.

The [shared ordering change](shared-order-ranges/README.md) was
retained. All 444 answers passed. Parquet improved by
125.731 ms and the four inputs together by 581.57 ms. The
[CPU check](worker-scaling-order-ranges/README.md) verified 1,332
answers. Four workers averaged 84.8% and automatic averaged 67.6%.

The [scalar demand change](shared-scalar-demand/README.md) was retained. All 444 answers passed. Parquet improved by
14.527 ms and the four inputs together by 50.94 ms. The
[CPU check](worker-scaling-scalar-demand/README.md) verified 1,332
answers. Four workers averaged 84.3% and automatic averaged 67.6%.

The [shared join index](shared-join-marks/README.md) was retained. All 444 answers passed. Parquet improved by 5.745 ms.
The combined workflow rose by 213 ms. The [CPU check](worker-scaling-join-marks/README.md)
verified 1,332 answers at 84.7% for four workers and 68.5% for
automatic ten. The CPU target remains open.

The [membership trial](shared-witness-inputs/README.md) was dropped.
The [worker check](worker-scaling-witness-inputs/README.md) showed
why one faster call can require more CPU. All four scored input
totals rose.

The [ranked payload change](shared-ranked-payloads/README.md) was
retained. All 444 answers and [1,332 CPU checks](worker-scaling-ranked-payloads/README.md)
passed. Four workers averaged 84.3% and automatic averaged 68.3%.
The direct Vortex Top-K family used 50% less CPU time at four workers
and 48% less at automatic ten. The shared CPU target remains open.

The [physical group change](shared-physical-groups/README.md) was
retained by maintainer exception. The original Parquet verdict
is a loss. The [worker check](worker-scaling-physical-groups/README.md)
verified all 1,332 answers. Direct Vortex used 4.7% less CPU at four
workers and 4.8% less at automatic ten. Across all inputs the averages
were 84.9% and 68.9%. The shared CPU target remains open.

The [coordinated native update](flat-provider-intake/README.md) keeps the
provider graph consistent. Its Parquet timing verdict remains a loss.
The [worker check](worker-scaling-native-providers/README.md) verified
1,332 calls. Four workers averaged 85.2% and automatic averaged 68.4%.

The [worker trace](worker-handoffs/README.md) accounts for all 1,332
calls separately. The largest shared opportunity inside admitted stages
was uneven completion across lanes. Trace instrumentation is excluded
from the timing trials.

The [index admission fix](shared-index-admission/README.md) removes two
low-memory join failures. Its [worker check](worker-scaling-index-admission/README.md)
verified 1,332 answers. Four workers averaged 85.6% and automatic ten
averaged 69.0%. The Parquet timing decision remains a loss.

The [ordered join check](worker-scaling-ordered-key-proofs/README.md)
verified 1,332 answers. Four workers averaged 85.8% and automatic
averaged 69.2%. The complete Parquet workflow took longer, so the
trial did not change the reference.

The [row distribution check by family](worker-scaling-row-extents/README.md#cpu-use-by-family-and-input)
verified 1,332 calls. Four workers averaged 85.5% and automatic averaged
69.1%. The [full worker trace](worker-entire-study/README.md) separates
limited grants, idle workers, time in tasks without CPU and work
outside the measured stages. The [handoff trial](worker-scaling-handoff/README.md)
increased the peak number of workers on 59 ORC calls without a
corresponding increase in average CPU use.
The [matched ten-worker control](worker-scaling-recording/README.md#matching-automatic-and-explicit-parallelism)
reported identical worker counts on 111 automatic and explicit ten pairs.

The [worker recheck](worker-scaling-joins/README.md) covers the same
111 calls on each of four inputs after four retained changes. With four
workers, CPU use rose from 70.4% to 79.5%. With ten available on
automatic, it rose from 49.9% to 61.1%. The [first scaling run](worker-scaling/README.md)
supplies the one-worker, four-worker and automatic reference.

The [December 26 CPU diagnostic](worker-occupancy/README.md) measures
all 111 calls with four workers and automatic settings across the four
ShardLoom inputs. It includes fresh local CPU baselines for Polars,
DuckDB and DataFusion. Its clocks remain separate from trial decisions.

### Earlier observations

The [ordered witness build](shared-witness-index/README.md) was the
four-input reference before the ownership changes. All 444 answers verified. The Parquet
workflow fell from 10.656180 to 10.555496 s. The
[timing tables](shared-witness-index/timings.md) separate all 111 calls
from the 109 common competitor answers.

The [decimal join trial](selected-decimal-reductions/README.md) passed
all 444 result checks. **Its timings are inconclusive** because of
possible concurrent work. Exclude them from performance decisions. A
separate fixture showed a missing restriction on the build inputs.

The [grouped partial trial](grouped-source-partials/README.md) avoided
one pass over 4,881,060 rows on separate Parquet and Vortex fixtures.
The full Parquet workflow rose to 10.945786 s, so the reference stands.

The [grouped input build](grouped-input-demand/README.md) was the prior
four-input reference. Its 111 Parquet workflows took 10.656180 s.

The [resident join build](resident-join-input/README.md) was an earlier
four-input reference. All 444 answers verified. Parquet SQL through Arrow
fell from 10.884283 to 10.880347 s. ORC and IPC took longer. The
[timing tables](resident-join-input/timings.md) separate all 111 calls
from the 109 common competitor answers.

The [ordered replay build](ordered-replay-workers/README.md) was the prior
four-input reference. All 444 answers verified. Parquet SQL through Arrow
fell from 11.000273 to 10.884283 s. Direct Vortex rose by 238.675 ms.
The [timing tables](ordered-replay-workers/timings.md) separate all 111
calls from the 109 common competitor answers.

The [repeated demand build](repeated-file-demand/README.md) was the prior
four-input reference. All 444 answers verified. Parquet SQL through Arrow
fell from 11.032639 to 11.000273 s. Direct Vortex Q21 used 6.6% less
engine time. The [timing tables](repeated-file-demand/timings.md)
separate the 111 calls from the 109 common competitor answers.

The [conditional join build](conditional-match-positions/README.md) was the prior
four-input reference. All 444 answers verified. Parquet SQL through Arrow
fell from 11.075259 to 11.032639 s. Direct Vortex Q13 used 44.3% less
engine time. The [timing tables](conditional-match-positions/timings.md)
keep all 111 calls separate from the 109 common competitor answers.

The [source replay build](resident-replay-transfer/README.md) was the prior
four-input reference. All 444 answers verified. Parquet SQL through Arrow
fell from 11.548547 to 11.075259 s. Q21 used 32.9% less engine time on
Parquet. The [timing tables](resident-replay-transfer/timings.md) separate
the 111 workflows from the 109 common competitor answers.

The [outer join position build](outer-match-positions/README.md) was the prior
four-input reference. All 444 answers verified. Parquet SQL through Arrow
fell from 11.695604 to 11.548547 s. The shared aggregate can consume
repeating outer matches directly. Direct Vortex rose to 19.867429 s.
The [timing tables](outer-match-positions/timings.md) keep all 111 calls
separate from the 109 common competitor answers.

The [sparse key filter build](sparse-join-filters/README.md) was the prior
four-input reference. All 444 answers verified. The Parquet workflow
fell from 12.109383 to 11.695604 s. Q07 improved on Parquet, ORC and
IPC. Direct Vortex rose to 19.774385 s across all 111. The [timing
tables](sparse-join-filters/timings.md) separate the full workflow and
the 109 common competitor answers.

The [grouped filter trial](grouped-join-filters/README.md) reduced copied
rows by 99.6% on a separate Parquet fixture. The measured Q18 execution
rose on all four inputs. Drop at 11.713278 s for all 111 Parquet workflows.

The [held build trial](validated-build-domains/README.md) reduced
direct Vortex Q07 engine time from 1,172.124 to 983.628 ms. The
111 Parquet workflows rose to 11.855792 s. Drop the implementation.

The [shared build scan](shared-witness-build/README.md) removed one
of three reads of the same input. Q21 improved on all four inputs,
but the Parquet total rose to 12.155151 s. Drop the change.

The [signed witness trial](signed-witness-runs/README.md) improved Q04
and Q21 on all inputs. The 111 Parquet workflows rose from 12.109383 to
12.121214 s. Drop the extra run folding and keep decimal predicates
as that trial’s reference.

The [decimal predicate build](decimal-predicates/README.md) was the prior
four-input reference. All 444 answers verified. The 111 Parquet workflows
fell from 12.456216 to 12.109383 s. Q06 engine time fell by 64–72% across
inputs. The [timing tables](decimal-predicates/timings.md) include the
109 answers shared with Polars, DuckDB and DataFusion.

The [inner build filters](build-filters/README.md) were the prior
four-input reference. All 444 answers verified. The 111 Parquet workflows
fell from 12.678326 to 12.456216 s. The [timing tables](build-filters/timings.md)
include 109 common answers with Polars, DuckDB and DataFusion.

The [ranked payload build](ranked-values/README.md) was the prior
four-input reference. All 444 answers verified. The 111 Parquet workflows
fell from 13.171430 to 12.678326 s. The nine Parquet Top-K cases used
49.45% less engine time. [Timing tables](ranked-values/timings.md) include
109 common answers with Polars, DuckDB and DataFusion.

The [shared join filters](join-domains/README.md) were the prior
four-input reference. All 444 answers verified. The 111 Parquet
workflows fell from 13.411855 to 13.171430 s. Q07 accounted for
215.432 ms of the improvement. [Timing tables](join-domains/timings.md)
include the 109 common answers with Polars, DuckDB and DataFusion.

The [mixed group merge](mixed-merge-positions/README.md) was the prior
four-input reference. All 444 answers verified. The 111 Parquet workflows
fell from 13.520782 to 13.411855 s. The four mixed cases used 18–28%
less engine time across inputs. [Timing tables](mixed-merge-positions/timings.md)
include the 109 common answers with Polars, DuckDB and DataFusion.

The [integer ordering build](integer-ordering/README.md) was the prior
four-input reference. All 444 answers verified. The 111 Parquet workflows
fell from 13.536111 to 13.520782 s. The nine Top-K queries used less
engine time on every input. The full direct Vortex, ORC and IPC totals
rose. The [tables](integer-ordering/timings.md) include 109 answers
shared with Polars, DuckDB and DataFusion.

The [integer DISTINCT build](integer-distinct/README.md) was the prior
four-input reference. All 444 answers verified. The 111 Parquet workflows
fell from 13.865002 to 13.536111 s. Four large distinct counts used
74.6% less engine time on Parquet. Their direct Vortex total rose 5.8%.
The [timing tables](integer-distinct/timings.md) include the 109 answers
shared with Polars, DuckDB and DataFusion.

The [decimal precision build](decimal-precision/README.md) was the prior
four-input reference. All 444 answers verified. Parquet SQL through Arrow
fell from 14.125529 s to 13.865002 s. The [tables](decimal-precision/timings.md)
separate all 111 calls from the 109 matching competitor answers.

The [shared decimal totals trial](shared-decimal-totals/README.md) improved
Q01 across inputs but raised the Parquet total to 13.938162 s. The change
was dropped.

The [deferred Python imports trial](lazy-expression-owners/README.md)
reduced setup across inputs. Parquet SQL through Arrow rose to 13.999291 s
and the total with setup also increased. The change was dropped.

The [checked decimal batches trial](decimal-operand-batches/README.md)
improved Q01 and Q17 but slowed Q06 across inputs. The 111 Parquet calls
rose to 13.894573 s. The change was dropped.

The [decimal reduction trial](decimal-reduction-only/README.md) left
scalar access unchanged. Q06 and Q07 still rose across all inputs.
Drop the change at 13.970958 s for the 111 Parquet workflows.

The [ordered probe trial](ordered-probe-prefix/README.md) saved a small
amount on the Parquet and IPC join families. All four complete workflows
rose. Drop the change at 13.912746 s for the 111 Parquet workflows.

The [shared declaration build](declaration-owners/README.md) reduced Parquet
SQL through Arrow from 14.446875 s to 14.125529 s with identical native
binaries. Its engine clock varied between observations.

The [shared label build](shared-label-positions/README.md) reduced Parquet
SQL through Arrow from 14.542350 s to 14.446875 s.

The [mixed group build](mixed-group-ordinals/README.md) reduced Parquet
SQL through Arrow from 15.451636 s to 14.542350 s.

The [signed membership build](signed-membership/README.md) became the
parent by maintainer exception. Its [tables](signed-membership/timings.md)
preserve the scored drop from 15.167200 s to 15.451636 s.

The [ordered witness index](ordered-witness-index/README.md) lowered
Parquet SQL through Arrow from 16.236823 s to 15.167200 s.

The [parallel join build](shared-match-ranges/README.md) reduced the
same workflow from 16.676712 s on the
[join measure build](matched-arithmetic/README.md) to 16.236823 s.

The [bound existence join build](oriented-witnesses/README.md) was the
previous four-input reference. The [bounded ORC decoder](packed-orc/README.md)
then lowered the ORC workflow from 24.226393 s to 21.602023 s. Use that
later ORC reference when comparing the shared change.

The [grouped decimal check](grouped-validation/README.md) increased the
complete direct Vortex time. Its planner change was dropped.

The [four-input comparison](columnar-inputs/README.md) adds ORC and
Arrow IPC. [Connected products](connected-products/README.md) recovered
the three IPC timeouts. [Selected compressed text](selected-text/README.md)
lowered direct Vortex Q13 time, but Q21 timed out. The
[sparse integer trial](packed-bindings/README.md) completed all 444
answers. The [exact scan predicate trial](predicate-domains/README.md)
completed on Parquet, direct Vortex and ORC before an app restart
interrupted IPC. None of these trials lowered the full Parquet workflow
against the prior reference.

[Timing and coverage tables](timings.md) · [All 111 requests](cases.csv) ·
[Environment and receipts](environment.json) ·
[Replay procedure](../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

The [earlier retained build](held-owners/README.md) verified all 111
answers on Parquet and direct Vortex. SQL through Arrow took 18.993151 s
and 28.597067 s, respectively. See the [timing table](held-owners/timings.md)
for the full clocks and the 109 answers shared with all three competitors.
The [first complete pair](sliced-frames/README.md) recovered the final
Vortex answer. Its Parquet performance verdict remains a drop against
the [previous retained parent](encoded-demand/README.md).

The [earlier coverage exception](shared-ranges/README.md) verified all 111 Parquet
answers in 19.796647 s from SQL declaration through Arrow return. Direct
Vortex verified 106 of 111, up from 99. The maintainer kept this coverage
gain despite a 295.549 ms increase on Parquet. The [four-engine table](shared-ranges/timings.md)
uses the 109 common answers. The generated timing verdict remains unchanged.

The [previous parent](selected-decimals/README.md) took 19.501098 s,
down from 28.382157 s on the [first-use parent](first-use/README.md).
The [direct Vortex control](direct-vortex/README.md) verified 99 of the
same 111 calls on that build. Its incomplete run has no full score.
The [bounded input trial](bounded-inputs/README.md) recovered six of
those twelve calls. Its complete Parquet time missed the parent.
The [shared execution trace](shared-execution/README.md) is unscored.
The [typed decimal trial](bound-decimals-isolated/README.md) missed the
parent on the isolated pass. The earlier disturbed run is kept separately.

The [shared relational fixes](relational/README.md) restored all 21 missing
answers. The [updated comparison](relational/timings.md) covers 109 answers
common to all four engines. The original 89-case comparison below remains
the historical reference for those cases. The [ordered join run](join-demand/README.md)
also completed all 111. It improved the original 89 but missed the 110-case
workflow control by 0.48%. The interrupted attempt has no score.

The first local comparison completed 444 calls. Each of the four engines
received the same statements, one execution each, on identical Parquet bytes.
The **89 common answers** include 80 standard synthetic cases, eight constrained
cases and TPC-H Q04. Only these rows enter the initial comparison. The 21
unsuccessful ShardLoom queries are separate coverage obligations. Missing
times carry no score. The initial retained workflow reference is **9.008863 s**
for the 89 verified ShardLoom answers. Adding six measured session setups gives
9.209074 s. Both totals exclude unsuccessful or semantically different cases.

## Local controls

- Apple M5, arm64, macOS 27.2.1, CPython 3.13.13, PyArrow 26.0.1 and NumPy 2.5.5.
  Four workers or target partitions were requested. macOS CPU affinity was
  unrestricted. One session ran at a time, with separate processes per profile
  and budget. Session creation, registration and import occur once per context.
- The local wheel came from `56f775ef92202495094935c3c3d66914a17779ad`,
  with the same runtime sources as the #1879 merge. The harness revision is
  `9024325d5bf00c37f3ca428b4fdbfc5083b32776`. The environment file records
  the local binary, package and worker identities. No external engine supplied
  a ShardLoom result.
- Polars 2.2.0, DuckDB 2.0.1 and DataFusion 55.0.0 used their public Python
  SQL entry points. DuckDB and DataFusion combine execution and Arrow export.
  ShardLoom and Polars expose a separate collection call. Only ShardLoom
  supplies the engine-only clock. ShardLoom collection disables result reuse
  and checks errors. Independent comparison follows Arrow return.
- The standard request was 2 GiB and the constrained request was 256 MiB.
  Memory policies differ. Polars ran uncapped and is excluded from constrained
  winner selection. Its column is descriptive. The ShardLoom deadline was
  five seconds. The external worker reply limit was nine seconds.
- The 89 synthetic requests use 5M rows per fact profile. The additional
  22 queries use eight TPC-H tables at scale 0.83 with 4,981,134 lineitems.
  This workload is unaudited. It carries no official TPC-H score. Repeated
  SQL shapes on different distributions and budgets remain separate cases.

## Failures and differences

| Local evidence | Requests | Next check |
| --- | --- | --- |
| Numeric domains and exact arithmetic | Q01, Q06, Q11, Q14, Q17, Q18, Q19, Q20, Q22 | Decimal domains, comparisons, branch types and reductions |
| SQL binding | Q07, Q08, Q09, Q13 | Year extraction, aggregate composition and scoped aliases |
| Owned input | Q12 | Preserve encoding and memory ownership |
| Deadline | Q02, Q03, Q05, Q10, Q15, Q16 | Reduce work before joins and state construction |
| Native reservation denied | Q21 | Bound retained join and correlated state under the same budget |
| Cast semantics | monthly_like | ShardLoom, Polars and DataFusion truncate. DuckDB rounds to nearest even. |
| DataFusion fractional aggregate | Q01 | Keep the strict fractional tolerance and record the differing value |

The initial Q19 reference used `LG BAG` instead of `LG CASE`. The input SQL
and all engine calls were correct. Correcting that one reference changed
2,596,516.4289 to 2,666,803.5307. The three rivals' stored answers match the
corrected value. ShardLoom returned an error. The [recheck](../../../benchmarks/traditional_analytics/query_surface/overall_workload/recheck.py)
pins the original four receipts and proves that reversing that one expected
cell reproduces the prior answer hash. The original receipts remain unchanged.

## Historical comparison

The supplied ZIP and independent CSV match on every exported byte. The
archived 444 observations support the separate Linux table. That run used a
warmup and three timed calls on four pinned logical CPUs. Its CSV omits
derived TPC-H ratios, including Q04. The report computes eligible ratios
from verified medians. The archive's wheel hash in package requirements
differs from its metadata. The archive identifies the CI revision and its
tree matches #1879. Binary identity on that Linux machine is unverified.
The supplied timings omit the component clocks. Do not infer local speedups
from differences between hosts or protocols.

The [decision policy](../../skills/benchmarking.md#overall-parquet-workload-from-december-22)
keeps the immediate retained Parquet parent, same-host controls and complete
answers. Earlier trials and their failures retain their original observations.
