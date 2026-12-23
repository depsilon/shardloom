<!-- SPDX-License-Identifier: Apache-2.0 -->

# Thirty experiments for ordinary analytical requests

A join has already identified its matching rows. A scan may already know
which values are valid. A grouped reduction often needs only an ID and a
weight from the preceding operator. Start by asking what the next consumer
can safely omit when the current owner lends it that information.

This is the December 17 intake for [item 20](phased-execution-plan.md)
and RFC 0044. It keeps CG-5, CG-6 and CG-19 through CG-21 in scope.
The target is one shared single-node engine. Bind the same operation
through the existing public surfaces. A file adapter can supply physical
evidence at the boundary. The decision to use it belongs to the existing
shared Rust operator.

## Results on the retained build

The [intake](../benchmarks/native-requests-source-reuse-2026-12-16/native-domain-proofs/observations.csv) and [last retained build](../benchmarks/native-requests-source-reuse-2026-12-16/grouped-list-spans/observations.csv)
used the same 489 requests. Across 30 measured changes, 7 lowered both
complete engine totals. The remaining 23 changed at least one for the worse.
Four other proposals stopped at inspection. Retain only the successful
changes. Single passes do not establish repeatability or isolate the
cause of a change in an unrelated family.

| ShardLoom engine seconds | Intake | Retained | Change |
| --- | ---: | ---: | ---: |
| Matched files (318) | 9.033485 | 7.669422 | -15.10% |
| Prepared Vortex (159) | 6.862604 | 5.424282 | -20.96% |
| Interface controls (12) | 0.021292 | 0.020842 | -2.11% |
| All 489 | 15.917380 | 13.114546 | -17.61% |

The controls stay outside the two decisions. Compare only public
`collect()` with saved Polars calls. There is no corresponding Polars
engine clock. Prepared Vortex and the interface controls have no match.
Each share divides the family’s public difference by the total matched
public difference. The [offline verifier](../benchmarks/verify_native_requests.py)
checks that the six families partition the same requests without overlap.

| Family | Calls | ShardLoom engine s | ShardLoom public s | Polars public s | Public gap s | Share | Faster calls |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 56 | 1.891202 | 2.216966 | 0.754898 | 1.462068 | 29.83% | 0 |
| Windows | 26 | 0.909916 | 1.050857 | 0.695737 | 0.355120 | 7.24% | 3 |
| Grouped aggregation | 60 | 1.632393 | 1.963430 | 0.856810 | 1.106620 | 22.58% | 1 |
| Sets | 24 | 0.843016 | 0.906256 | 0.353321 | 0.552935 | 11.28% | 2 |
| Strings | 14 | 0.459650 | 0.527753 | 0.152020 | 0.375733 | 7.67% | 0 |
| Other families | 138 | 1.933245 | 2.607283 | 1.558126 | 1.049158 | 21.40% | 18 |
| All matched | 318 | 7.669422 | 9.272546 | 4.370911 | 4.901635 | 100.00% | 24 |

### Public comparison by format

Each column totals the same 159 queries and input profiles in seconds.
The [retained ShardLoom observations](../benchmarks/native-requests-source-reuse-2026-12-16/grouped-list-spans/public-clocks.csv)
come from `4e6986705`. The two [saved Polars columns](../benchmarks/native-requests-source-reuse-2026-12-16/deferred-python-owners/lifecycle.csv)
cover those requests on Parquet and Arrow IPC. The same workloads on
prepared Vortex have no same-format Polars measurement. Twelve additional
interface controls stay outside this table.

| Clock | ShardLoom Parquet | Polars Parquet | ShardLoom IPC | Polars IPC | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 10.256 | 0.052 | 10.293 | 0.048 | 10.253 |
| Engine execution | 3.976 | Unavailable | 3.694 | Unavailable | 5.424 |
| Other work inside `collect()` | 0.920 | Unavailable | 0.683 | Unavailable | 0.751 |
| **Public `collect()`** | **4.896** | **2.043** | **4.377** | **2.328** | **6.176** |
| Result delivery | 0.019 | 7.032 | 0.020 | 7.177 | 0.023 |
| **Complete workflow** | **15.172** | **9.126** | **14.689** | **9.553** | **16.452** |

Setup starts after package import and includes first use and declaration.
The engine clock is nested inside public `collect()`. Other work is the
difference. Polars exposes only the public call. Delivery includes Polars
conversion through Arrow to Python rows and the ShardLoom public result
rows. Complete workflow adds setup, public collection and delivery before
rounding. Source preparation, output writes and process startup are outside
that sum. Compare one row across engines on the same format.

Run `python3 -IB docs/benchmarks/verify_native_requests.py` from the project
root. It checks all 32 recent clock files against the observation hashes
and prints the last measured candidate and the retained build separately
when they differ. To reconstruct a clock file with the original local
archives, pass its sibling `observations.csv` and the corresponding
`packets` directory to [the extractor](../benchmarks/native_request_clocks.py).
It verifies the raw archive and declaration identities before writing CSV
to standard output. Neither command executes a query.

### What reached main

Each retained experiment starts from the preceding retained build.
These seven changes cover the 30 measured operator experiments. The
trial revisions identify the measured binaries. The merge commits also
include integration checks, so their hashes differ. No timing is
attributed to an unmeasured merge.

| Shared Rust work | Measured revision | Merged PR | Merge commit |
| --- | --- | --- | --- |
| [Distinct integer contributions](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_distinct_merge.rs) | [`635c40634`](../benchmarks/native-requests-source-reuse-2026-12-16/exact-contributions/requests.json) | [#1812](https://github.com/depsilon/shardloom/pull/1812) | `283b79b35` |
| [Stable integer ordering](../../shardloom-vortex/src/local_primitives/native_relational_order_histogram.rs) | [`a4f0bc8a8`](../benchmarks/native-requests-source-reuse-2026-12-16/stable-integer-order/requests.json) | [#1814](https://github.com/depsilon/shardloom/pull/1814) | `5af98b445` |
| [Vortex token runs on repeated join selections](../../shardloom-vortex/src/local_primitives/native_relational_match_onpair.rs) | [`276bc8ff8`](../benchmarks/native-requests-source-reuse-2026-12-16/shared-token-directory/requests.json) | [#1815](https://github.com/depsilon/shardloom/pull/1815) | `4d541e4cb` |
| [Bounded rolling windows](../../shardloom-vortex/src/local_primitives/native_relational_window_rolling.rs) | [`d7ae065aa`](../benchmarks/native-requests-source-reuse-2026-12-16/ordered-rolling-frames/requests.json) | [#1816](https://github.com/depsilon/shardloom/pull/1816) | `b64d0f160` |
| [Final integer group ownership](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_count_owners.rs) | [`b9ef75679`](../benchmarks/native-requests-source-reuse-2026-12-16/terminal-count-ownership/requests.json) | [#1816](https://github.com/depsilon/shardloom/pull/1816) | `b64d0f160` |
| [Dense integer quantiles](../../shardloom-vortex/src/local_primitives/native_order_statistic_dense.rs) | [`9a1d7e3d4`](../benchmarks/native-requests-source-reuse-2026-12-16/dense-quantile-intervals/requests.json) | [#1817](https://github.com/depsilon/shardloom/pull/1817) | `5cac8250c` |
| [Parent groups for list children](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_span.rs) | [`4e6986705`](../benchmarks/native-requests-source-reuse-2026-12-16/grouped-list-spans/requests.json) | [#1818](https://github.com/depsilon/shardloom/pull/1818) | `3bbe636e0` |

## Results by proposal

The experiment IDs below refer to the original questions. A proposal may
have several materially different implementations. G1 and G3 share a
single terminal merge. Count that result once. The [trial ledger](../benchmarks/native-requests-source-reuse-2026-12-16/README.md)
preserves the complete losses as well as gains.

| ID | Comparison and decision | What the evidence covers |
| --- | --- | --- |
| W1 | [Integer window ranks](../benchmarks/native-requests-source-reuse-2026-12-16/window-ranks/observations.csv) (drop)<br>[Integer partition domains](../benchmarks/native-requests-source-reuse-2026-12-16/ranked-window-domains/observations.csv) (drop)<br>[Stable integer order](../benchmarks/native-requests-source-reuse-2026-12-16/stable-integer-order/observations.csv) (retain) | Exact rank placement and a separate bounded-domain trial each lost a full cohort. Stable buckets for non-unique ranks and NULLs retained order and improved all twelve shuffled inputs. |
| W2 | Inspection only | Stop after inspection. Runs of at most nine rows on shuffled inputs do not warrant merging. |
| W3 | [Partition prefix offsets](../benchmarks/native-requests-source-reuse-2026-12-16/ranked-partition-boundaries/observations.csv) (drop) | Only a leading ROW_NUMBER has a strict within-partition rank bound. Keep full ranks for descending output. |
| W4 | [Shared navigation rows](../benchmarks/native-requests-source-reuse-2026-12-16/shared-navigation-domains/observations.csv) (drop) | Two workers split the skewed LAG partition in four matched cases. The worker count and shared order both changed. |
| W5 | [Source-order rolling frames](../benchmarks/native-requests-source-reuse-2026-12-16/ordered-rolling-frames/observations.csv) (retain) | Prove source order across pages, then use one small ring per partition. All six million-row and larger sums improved. The six smaller or shuffled sums each added under 0.5 ms. |
| J1 | [Borrowed match positions](../benchmarks/native-requests-source-reuse-2026-12-16/matched-input-positions/observations.csv) (drop) | All 30 target observations slowed even with borrowed positions. Do not carry that cache forward. |
| J2 | [Dimension key labels](../benchmarks/native-requests-source-reuse-2026-12-16/repeated-build-labels/observations.csv) (drop) | Reuse label identity only inside the same validated dictionary owner and repeated match cache. |
| J3 | [Verified integer join steps](../benchmarks/native-requests-source-reuse-2026-12-16/verified-integer-steps/observations.csv) (drop) | Nine joins retained zero filter bytes where the parent retained 512 to 131,072. Seven improved. Neither complete cohort improved. |
| J4 | [Grouped match contributions](../benchmarks/native-requests-source-reuse-2026-12-16/matched-group-contributions/observations.csv) (drop) | Weight only checked matches for a resolved group. The 20 matched inner and entity joins improved in total but their Vortex counterparts slowed. |
| J5 | [Selected OnPair text](../benchmarks/native-requests-source-reuse-2026-12-16/selected-onpair-text/observations.csv) (drop)<br>[Hidden Vortex token runs](../benchmarks/native-requests-source-reuse-2026-12-16/shared-token-directory/observations.csv) (retain) | One selected proof per take added work in 791. The later trial keeps physical token runs under the repeated build owner. The probe still has a new owner in every batch. |
| G1 | [Shared grouped row counts](../benchmarks/native-requests-source-reuse-2026-12-16/shared-file-group-count/observations.csv) (drop)<br>[Terminal integer count merge](../benchmarks/native-requests-source-reuse-2026-12-16/terminal-count-ownership/observations.csv) (retain) | An unranked stored-key count has no direct frozen match. One owner per complete integer at the last scan merge improved eleven of twelve ranked counts. |
| G2 | [Dedicated grouped states](../benchmarks/native-requests-source-reuse-2026-12-16/dedicated-group-state/observations.csv) (drop)<br>[Promoted integer moments](../benchmarks/native-requests-source-reuse-2026-12-16/promoted-grouped-moments/observations.csv) (drop) | The first change removed general state. The next kept one integer inline. All twelve shuffled and million-row statistical calls improved in that trial but the complete prepared group slowed. |
| G3 | [Terminal integer count merge](../benchmarks/native-requests-source-reuse-2026-12-16/terminal-count-ownership/observations.csv) (retain) | Combine every overlapping count before ranking. The four-worker test proved 4,096 overlapping keys and 37 retained positions. The single-worker control took the ordinary path. |
| G4 | [Indexed median blocks](../benchmarks/native-requests-source-reuse-2026-12-16/dense-quantile-intervals/observations.csv) (retain) | A packed interval replaces tree descent for dense samples. All three million-row medians improved by 44–45 ms. Sparse groups keep the same tree. |
| G5 | [Distinct integer contributions](../benchmarks/native-requests-source-reuse-2026-12-16/exact-contributions/observations.csv) (retain) | The target gain is under one millisecond across nine cases. The total improvement cannot all be assigned to this change. |
| S1 | [Shared IPC header bytes](../benchmarks/native-requests-source-reuse-2026-12-16/retained-ipc-headers/observations.csv) (drop) | Both million-row inputs delivered 348,776 fewer rows. The complete cohorts still regressed. |
| S2 | [Grouped membership bits](../benchmarks/native-requests-source-reuse-2026-12-16/filtered-set-bits/observations.csv) (drop) | One bit per group saved work in seven matched calls. The six prepared calls together slowed. |
| S3 | [Union count weights](../benchmarks/native-requests-source-reuse-2026-12-16/filtered-union-count/observations.csv) (drop) | A count weight removed 348,776 delivered rows from each million-row Parquet and Vortex case. IPC retained replay. All three prepared counts improved, but the full prepared total rose. |
| S4 | [Dictionary and integer pairs](../benchmarks/native-requests-source-reuse-2026-12-16/compound-key-directory/observations.csv) (drop) | A snapshot of exact dictionary bytes and integer range allowed repeated pairs to borrow a group ordinal. Both target sums rose. |
| S5 | Inspection only | Stop after inspection. Every tested midpoint has overlapping keys. |
| T1 | [Counts of required fields](../benchmarks/native-requests-source-reuse-2026-12-16/required-field-counts/observations.csv) (drop) | Eight matched filters read one field in place of two. Keep the read savings distinct from the timing decision. |
| T2 | [Character threshold bounds](../benchmarks/native-requests-source-reuse-2026-12-16/character-thresholds/observations.csv) (drop) | Byte bounds decided some character predicates. The total time for the matched filters increased. |
| T3 | [Referenced dictionary counts](../benchmarks/native-requests-source-reuse-2026-12-16/dictionary-count-frequencies/observations.csv) (drop) | Eleven of twelve filters improved. The focused worker checks removed code copies across independently encoded chunks. Both full totals rose. |
| T4 | Inspection only | Stop after inspection. The only compressed stream observed holds six dictionary labels. T3 addresses the repeated operation. |
| T5 | [Ordered byte lengths](../benchmarks/native-requests-source-reuse-2026-12-16/winner-byte-lengths/observations.csv) (drop) | A text payload retained 200 to 217 more bytes per peak prefix than the integer length. Eight of nine requests slowed. |
| O1 | [Three-valued membership](../benchmarks/native-requests-source-reuse-2026-12-16/bound-lookup-truth/observations.csv) (drop) | The three-valued anti filter improved both target sums. The full prepared total rose. |
| O2 | [Grouped list spans](../benchmarks/native-requests-source-reuse-2026-12-16/grouped-list-spans/observations.csv) (retain) | All nine listed reductions improved. A long list crossed batches and required five parent mappings for 6,147 children. Keep integer checks on held pass-through fields. |
| O3 | [Total ordered projections](../benchmarks/native-requests-source-reuse-2026-12-16/total-ordered-projection/observations.csv) (drop) | All nine calendar extractions improved and retained smaller buffers. Integer and nullable expressions retained wider buffers. The full prepared cohort slowed. |
| O4 | Inspection only | Stop after inspection. Ordered DISTINCT already uses groups. A distinct aggregate requires a finer identity. |
| O5 | [Counts over two retained readers](../benchmarks/native-requests-source-reuse-2026-12-16/retained-count-selection/observations.csv) (drop) | All nine calls improved. One million rows and one reuse remained visible on each large input. A shared truth mask avoided a second group mapping. Prepared Vortex increased overall. |

## First experiments at intake

1. **Windows W1.** Eight shuffled calls account for 0.600081 s, or
   9.57% of the entire public gap. Four Arrow IPC calls contribute
   0.29775 s and four Parquet calls contribute 0.30233 s. A linear pass
   could replace many comparisons across all four window functions.
2. **Joins J1, then J2.** The three largest join shapes together account
   for 1.016803 s. First borrow the positions. Only add label identity
   if the consumer still compares the same build values across frames.
3. **Grouping G1.** Count remaps and partial ownership on large groups.
   If routing costs more than it saves, move to G5 on exact distinct
   contributions. Keep G3 dependent on complete, disjoint groups.
4. **Sets S1 and S3.** Six IPC calls with a right subset account for
   0.262204 s. Establish whether the existing binding suffices before
   touching the reader. The weighted count is a separate consumer test.
5. **Strings T1, then T2.** First eliminate a column read. Reassess the
   remaining Unicode work on the retained build before changing it.
6. **Other O1 and O3.** Send the exact membership result into the
   existing source demand, then test late projection across three
   expression families. Keep the winning positive membership cases.

The measured protocols already in flight stay in sequence. This list
orders the new engineering work. A prototype has focused local coverage
only at intake. “First” marks a new priority, “Next” a follow-on and
“Conditional” a test that needs stronger evidence or another proof first.
A candidate can end at inspection if the proposed work is already absent.

## What the percentages measure

The [retained comparison](../benchmarks/native-requests-source-reuse-2026-12-16/native-domain-proofs/observations.csv)
on `4cfb042b7` includes 318 matched calls on the same files. ShardLoom
spent 9.033484581 s in the engine and 10.643095 s inside public
`collect()`. Saved Polars calls total 4.370911 s. The adapter exposes
no comparable Polars engine time. The public gap of 6.272183 s includes
20 ShardLoom wins. Its largest three families account for 66.06%.

| Family | Calls | ShardLoom engine s | ShardLoom public s | Polars public s | Public gap s | Share |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 56 | 1.892092 | 2.218655 | 0.754898 | 1.463757 | 23.34% |
| Windows | 26 | 1.979778 | 2.121193 | 0.695737 | 1.425456 | 22.73% |
| Grouped aggregation | 60 | 1.778937 | 2.111191 | 0.856810 | 1.254381 | 20.00% |
| Sets | 24 | 0.855259 | 0.918743 | 0.353321 | 0.565422 | 9.01% |
| Strings | 14 | 0.465688 | 0.534211 | 0.152020 | 0.382190 | 6.09% |
| Other families | 138 | 2.061730 | 2.739102 | 1.558126 | 1.180977 | 18.83% |

Each row below names a **slice of requests to inspect**, measured
against the same total public gap. Slices overlap and include work
outside the proposed optimization. They give neither eligible row
counts nor predicted gains. W1 restricts the four window shapes to the
shuffled profile. S1 restricts EXCEPT and INTERSECT to Arrow IPC.
Other percentages span the named shapes across matched files.
J5 has no matched call. Its comparison is within the separate set of
159 prepared Vortex requests. The 12 interface controls stay separate.

Use the frozen [request definitions](../benchmarks/native-requests-2026-12-13/requests.json)
and [observed operator work](../benchmarks/native-requests-source-reuse-2026-12-16/native-domain-proofs/work.csv).
Compute each public difference by subtracting `polars_collect_s` from
`current_collect_s` before summing. Filter on `role == matched` and group
by `family`, then `query`, `profile` and `format` as indicated. Sum
`current_engine_s` independently. Round only after aggregation.

## Windows

Window order and frame state in the shared operator. See the existing
[window group order](../../shardloom-vortex/src/local_primitives/native_relational_window_group_order.rs),
[order source](../../shardloom-vortex/src/local_primitives/native_relational_order_source.rs),
[window workers](../../shardloom-vortex/src/local_primitives/native_relational_window_workers.rs),
[window retained](../../shardloom-vortex/src/local_primitives/native_relational_window_retained.rs).

The [generator](../../benchmarks/traditional_analytics/query_surface/datasets.py)
uses row indices and shuffles physical layout. The [window expressions](../../benchmarks/traditional_analytics/query_surface/expanded_windows.py)
order by that integer. Requests 245, 249, 260, 340, 348, 368, 377 and
380 each delivered 100,003 rows. None reported an existing ordered
window stage. The engine must inspect the actual key, with no dependency
on the generator, the field name or the row count. The rank experiment
changes ordering work. The [compact scatter](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#compact-partition-scatter)
and [bounded navigation](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#bounded-navigation-results)
attempts both lost a complete cohort. W3 needs proof before the current
winner heap. W4 needs observed imbalance after the order change.

| Test | Request slice | Share of total gap | Change | What would decide it |
| --- | --- | ---: | --- | --- |
| **W1 · Prove every rank once** (First) | Four shuffled window shapes | 9.57% | After the existing forward and reverse proofs decline, test whether a bounded integer key covers a whole interval exactly once. Index original positions by rank, then use the current partition scatter in that order. | Count comparisons inside partitions and peak reserved bytes. Reject duplicates, holes, NULLs, mixed types and a refused reservation before touching the output. |
| **W2 · Merge ordered runs** (No useful runs here) | All window shapes with candidate runs | 22.73% | Carry verified endpoints and direction from the selected source. Concatenate disjoint runs, or merge the run heads by key and original position in the same ordering owner. | Count whole runs reused and positions compared. Test overlapping endpoints, equal keys at a seam, reversed ties and an inversion in the last batch. |
| **W3 · Skip losing blocks** (Conditional) | Top-k after navigation | 13.06% | Give the existing bounded result owner exact upper bounds on completed ranks or shifted values. Skip heap work for a block only when even its best row loses under every ordering key. | Count candidates presented to the heap after all required validation. Keep equality at the cutoff, NULL neighbors, ties spanning a block, large offsets and invalid losing rows. |
| **W4 · Split one skewed partition** (Conditional) | Long navigation partitions | 10.52% | Use admitted Capillary units for disjoint output spans. Lend each span the exact preceding or following input positions needed by its offset. PulseWeave may advise on imbalance within the applied grant. | Check the longest lane and duplicated reads with one versus two granted workers. Cross a batch boundary, a partition boundary and a cancelled span. No split for a balanced or short input. |
| **W5 · Keep rolling state in source order** (Next) | Bounded rolling sums | 9.67% | For proved input order within every partition, keep a bounded ring per active group and write to original positions. Avoid retaining a full permutation for a fixed ROWS frame. | Count retained positions and peak credits. Test A, B, A interleaving, all-NULL frames, the first checked overflow, late inversion and insufficient state budget. Preserve the ordinary error order. |

## Joins

Build identity, accepted positions and grouping in the shared operator. See the existing
[join](../../shardloom-vortex/src/local_primitives/native_relational_join.rs),
[match frame](../../shardloom-vortex/src/local_primitives/native_relational_match_frame.rs),
[match dictionary](../../shardloom-vortex/src/local_primitives/native_relational_match_dictionary.rs),
[aggregate matches](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_matches.rs),
[payload validation](../../shardloom-vortex/src/local_primitives/native_payload_validation.rs).

Read the exact [selected-field evidence](request-costs-2026-12-17.md#which-values-converted)
for J5. The separate Vortex request 791 used 1.299770 s, 18.94% of
prepared engine time. The [whole-chunk trial](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#hidden-build-text-coverage)
improved that request but raised the matched total. J5 limits coverage
to actual demand. J1 and J2 must also work with repeated and absent
positions on translated inputs.

| Test | Request slice | Share of total gap | Change | What would decide it |
| --- | --- | ---: | --- | --- |
| **J1 · Lend match positions to grouping** (Prototype) | Three biggest join shapes | 16.21% | Let the exact group-key cache borrow accepted positions and a resident integer or text buffer directly from the match frame. Save a gather and a second key walk. | Count materialized keys and repeated comparisons. Check reordered duplicate positions, NULL extension, sparse matches, a changed owner and a split buffer. |
| **J2 · Resolve a dimension label once** (Next) | Repeated labels on the build side | 16.21% | Map a build ordinal to an exact label ID once per bound dictionary and grouping scope. Combine it with the probe group ID in the existing aggregate. A repeated label can then avoid text lookup across match frames. | Count label comparisons per distinct build value and bytes retained. Swap codes between dictionaries, repeat a label under different codes, change generation and include unseen labels. |
| **J3 · Reject impossible probes early** (Conditional) | Existence and selective builds | 3.69% | Send the completed build membership proof into bound source demand. Use exact absence to prune a semi probe, retain an anti probe or emit the unmatched side of a left join before requesting build payload. | Count payload rows and bytes avoided. Exercise holes inside a key range, a Bloom false positive, residuals, NULLs and required hidden validation. Decline incomplete build evidence. |
| **J4 · Reduce repeated pairs before expansion** (Next) | Many probes to one build key | 16.21% | After pair acceptance, coalesce repeated group and build IDs into checked COUNT weights. Extend to sums only with proof of the same intermediate overflow and input order. | Count state updates per accepted pair. Test duplicate build keys, fanout, late residual rejection, zero contributions and intermediate overflow that would cancel in the final sum. |
| **J5 · Prove only selected OnPair values** (Prototype) | Prepared Vortex join 791 | Vortex only | Use the immutable encoded owner and the sorted unique present positions of one request to prove dictionary codes, token lengths and UTF-8. Reuse those covered positions in the existing hidden-value validator. | Count selected values actually converted, proof bytes and unproved cells. Keep repeated positions, masks, a damaged token, split UTF-8, mixed encodings and the first error. Never credit a whole chunk. |

### Bound existence joins

A join condition can prevent the product binder from seeing that an
enclosing count is independent of input order. After key types and hidden
validation fields are bound, the count can recover that proof through an
existence test backed by exact minimum and maximum signed values. Require
a single ownership class across the tree. Reorient only a plain inner
equijoin on signed columns between independent, engine-owned scans with
known relative costs. Reverse the key lists and column origins together.
Keep every occurrence, output alias, validation slot, filter and semi or
anti join in place. Limits, observable first occurrences, ordered reductions,
unproved comparisons, mixed owners and external providers keep their order.

Each witness stores owned integers. Use the same normalized hash as an
ordinary key batch, computed from the integer already read. Internal batch
sources with only signed build fields need no detached copy when the
witness consumes every input before the next callback. The ordinary build
and its certificate accounting remain in force for retained payloads.

### Selected text after exact scan predicates

Vortex evaluates an installed comparison before returning its selected
rows. A direct equality or positive membership comparison with bounded
UTF-8 literals limits each surviving string to validated bytes. Use the
physical scan predicate and the same held source, field, type and ordinal
that own the join value. Nulls carry no text bytes. The ordinary binder
continues to follow direct aliases. A range, negative comparison, unrelated
column, residual, derived-field rewrite or computed alias supplies no
such proof. Keep the scan filter and all observable values. A narrower
output may remove the duplicate hidden-field validation and projection.

### Selecting compressed values across retained batches

Vortex 0.93 already offers `Chunked` take, FSST and OnPair take, integer
child execution, validated OnPair dictionaries and symbol tables. A native
take binds each participating chunk again on every scattered batch. Its
dense decode option can expand a whole source, while the join owes checks
only for coordinates that matched. For repeated, sparse reads, reuse the
immutable physical metadata from those providers and ShardLoom's admitted
integer decoder under the retained owner's memory limit. No query engine
integration or reader-specific execution is involved.

The existing gather owns ordinal validation and result order. Reuse needs an
exact immutable source, valid slice boundaries, host storage, a supported
non-null representation and sufficient memory. Other inputs keep the native
selected take. A decoder must prove the selected byte range and symbol or
token lengths before writing a row. UTF-8 is checked across the entire row,
including split code points. Results must own their bytes after release of
the build side. Verify masks, errors, duplicates, cancellation and memory
release with independent fixtures before assessing the four input controls.

## Grouped aggregation

Group ordinals, merge policy and statistical state in the shared operator. See the existing
[aggregate ordinals](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_ordinals.rs),
[aggregate count weights](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_count_weights.rs),
[statistics](../../shardloom-vortex/src/local_primitives/native_relational_statistics.rs),
[quantiles](../../shardloom-vortex/src/local_primitives/native_relational_quantiles.rs),
[aggregate distinct merge](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_distinct_merge.rs).

The [request catalog](../../benchmarks/traditional_analytics/query_surface/expanded_catalog.py)
binds the distinct expression as `AVG(DISTINCT signed_value + group_key)`
grouped by a nullable flag. The median coalesces missing values to zero.
The [resident median](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#compact-resident-quantiles)
already packs nearby integer frequencies. G4 needs evidence of costly
rank traversal in that state. G5 must preserve both parts of the average.

| Test | Request slice | Share of total gap | Change | What would decide it |
| --- | --- | ---: | --- | --- |
| **G1 · Assign an exact group to one owner** (First) | Many groups over several ranges | 6.99% | Use certified disjoint key ranges or an admitted exact partition of group IDs to update one state per group. Bypass repeated partial directories and remaps when their cost exceeds routing. | Count remapped IDs, duplicated states and bytes routed. Compare uniform, clustered and one-hot keys. Require deterministic first positions, a collision check and credit for every queue. |
| **G2 · Promote statistical state on the second value** (Conditional) | Sparse moments | 4.64% | Store an inline singleton for a group with one non-NULL value. Promote to the current moments state on a second contribution or a merge with another nonempty partial. | Count promotions and resident state bytes against added branches. Check empty and singleton population and sample semantics, extreme values, repeated merges and floating-point order. |
| **G3 · Select winners before combining final rows** (Conditional) | Ranked groups with a limit | 7.84% | Once group ownership is disjoint and complete, feed each owner’s best K plus offset to the existing final comparator. A losing local group cannot enter the global prefix. | Count final rows and keys materialized. Prove all aggregate errors first. Test a group that recurs in another batch, equal totals, NULL ordering, offset and ties at K. |
| **G4 · Index exact median blocks** (Conditional) | Repeated exact rank selection | 3.02% | Add coarse cumulative counts only over sufficiently populated blocks in the existing integer rank state. Use them to locate both middle ranks before visiting fine frequencies. | Count frequency blocks visited per answer versus updates to the index. Exercise long sparse tails, negative values, even counts, retraction and COALESCE to zero. Stop if maintenance dominates. |
| **G5 · Track distinct contributions by exact value** (Next) | AVG(DISTINCT expression) | 2.79% | Where signed expression results fit narrow local spans, mark each exact value once per group. Update the checked numerator and denominator only on first occurrence, including when combining disjoint contributions. | Count probes and retained bytes. Test duplicates across ranges, NULL groups, negative offsets, wide outliers, checked addition and averaging order. The current count-distinct merge alone is insufficient. |

## Sets

Proved populations, set membership and aggregate weights in the shared operator. See the existing
[filtered set](../../shardloom-vortex/src/local_primitive_relational_filtered_set.rs),
[batch replay](../../shardloom-vortex/src/local_primitive_relational_batch_replay.rs),
[set](../../shardloom-vortex/src/local_primitives/native_relational_set.rs),
[set dictionary](../../shardloom-vortex/src/local_primitives/native_relational_set_dictionary.rs),
[set integer](../../shardloom-vortex/src/local_primitives/native_relational_set_integer.rs).

The [filtered-set rewrite](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#shared-subset-grouping)
already removed a replay on held Parquet and Vortex inputs. The
[IPC attempt](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#shared-ipc-subset-reads)
read 272,960 metadata bytes instead of 5,312 on request 581. It lost
the prepared cohort. S1 must avoid a second directory read. In S2 use
the existing exact group rather than reviving the [second ordinal scheme](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#shared-right-ordinals).

| Test | Request slice | Share of total gap | Change | What would decide it |
| --- | --- | ---: | --- | --- |
| **S1 · Prove the IPC subset at binding** (First) | IPC EXCEPT and INTERSECT | 4.18% | Derive an exact same-generation, same-population proof from the already bound IPC demand. Pass it to the existing filtered-set rewrite that serves held Parquet and Vortex. | For request 581 check whether 1,348,776 delivered rows fall to one million with no extra footer bytes. Replace the file, leave a gap in coverage and vary a projection. |
| **S2 · Record membership in one bit per group** (Next) | Set output consumed by a reduction | 5.17% | Replace a filtered counter with an exact ever-matched bit only for existence consumers. Keep the first left representative and set the bit even if the first qualifying duplicate arrives late. | Check duplicate state writes and bytes per key. A NULL tuple, signed zero, a later matching duplicate and a matching last batch must agree with full set semantics. |
| **S3 · Feed multiplicities into COUNT** (Next) | Repeated population under UNION ALL | 3.14% | For a whole source plus a filtered copy of it, send the existing group counter a weight of one plus predicate truth. Apply argument validity without replaying a second stream. | Count visits and rows replayed. Include a NULL predicate, a NULL argument, a zero-weight group, checked overflow and differing sources. Only admit compatible COUNT consumers. |
| **S4 · Use dictionary identity for compound keys** (Conditional) | Repeated category and integer pairs | 5.33% | Use the bound dictionary domain to select a narrow exact integer directory per repeated label when profitable. Keep a distinct NULL position and confirm equality across changed dictionaries. | Count full tuple hashes, comparisons and allocated words. Test reordered codes, duplicate labels, a sparse extreme outlier, NULL fields and an invalid late dictionary value. |
| **S5 · Retire sealed ranges early** (No closure here) | Disjoint ordered or partitioned inputs | 5.17% | Where source bounds prove that both sides have finished a key range, finalize that range in the same set owner and release its membership state. Retain first-occurrence ordering when visible. | Measure peak retained keys and spill bytes. Use overlapping ranges, missing statistics, NULLs, late duplicates and cancellation. Without exact closure keep the normal lifetime. |

## Strings

Validity, encoded lengths and selected text in the shared operator. See the existing
[source demand](../../shardloom-vortex/src/local_primitive_relational_source_demand.rs),
[scalar batch](../../shardloom-vortex/src/local_primitives/native_relational_scalar_batch.rs),
[dictionary expression](../../shardloom-vortex/src/local_primitives/native_relational_dictionary_expression.rs),
[utf8](../../shardloom-vortex/src/local_primitives/native_utf8.rs),
[payload validation](../../shardloom-vortex/src/local_primitives/native_payload_validation.rs).

Parquet request 755 projected two fields and recorded 17,499,762 copied
input buffer bytes. These are observations for the whole request.
T3 requires an actual frequency consumer after the
[dictionary-mask loss](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#dictionary-predicate-masks).
T4 is an encoded-provider question. The
[FSST history](../benchmarks/native-requests-operator-trials-2026-12-16/README.md#selected-fsst-validation)
does not establish that the matched readers expose an eligible owner.

| Test | Request slice | Share of total gap | Change | What would decide it |
| --- | --- | ---: | --- | --- |
| **T1 · Remove the count-only field** (Prototype) | COUNT of a required integer | 4.86% | Use bound lineage and required source type to turn a count-only argument into a count of selected rows. Carry the original result name and type through the shared aggregate. | For request 755 check whether the projection shrinks from two columns to one. Verify nullable handles, outer joins, expressions that can fail and a field still required elsewhere. |
| **T2 · Decide character thresholds from byte bounds** (First) | `LENGTH(unicode_text) > 3` | 4.86% | With a proved valid UTF-8 owner, reject lengths up to 3 bytes and accept lengths above 12. Count Unicode scalar values only in the uncertain band, stopping after the fourth scalar. Generalize to checked thresholds. | Count values decided by offsets and bytes visited. Compare 3 and 4 scalars, 12 and 13 bytes, combining characters, NULLs and a malformed suffix without a validity proof. |
| **T3 · Evaluate repeated text once per dictionary value** (Next) | Repeated encoded values | 4.86% | Pass selected dictionary frequencies directly to the existing grouped or scalar count. Evaluate the condition once per referenced value when that replaces both a mask expansion and a second value walk. | Count distinct evaluations and expanded rows. Compare one code per row, heavy repetition, missing codes, selected NULLs, changing domains and unselected malformed entries. |
| **T4 · Count across compressed token boundaries** (Conditional) | Text filter, if compressed blocks reach it | 4.86% | For an admitted Vortex provider, summarize a token’s effect on UTF-8 validation and scalar count. Compose summaries over selected codes and escapes. Retain normal validation of demanded values. | First prove the layout reaches this predicate. Compare avoided decoded bytes with table cost. Split a scalar over two tokens, truncate an escape and corrupt a suffix. Decline unsupported encodings. |
| **T5 · Read byte lengths only for winners** (Next) | OCTET_LENGTH after ordered LIMIT | 1.24% | Preserve a verified offset owner until the final ordering by event time and row ID returns its positions. Gather just the 31 winning lengths where totality and validity are already proved. | Count text bytes and lengths inspected. Require the same output for NULLs, equal timestamps, multi-batch slices and an invalid losing row. Keep data-dependent sort keys eager. |

## Other families

Shared consumers across the eleven smaller families in the shared operator. See the existing
[subquery ready](../../shardloom-vortex/src/local_primitives/native_relational_subquery_ready.rs),
[subquery lookup](../../shardloom-vortex/src/local_primitives/native_relational_subquery_lookup.rs),
[unary explode](../../shardloom-vortex/src/local_primitive_unary_explode.rs),
[order completed](../../shardloom-vortex/src/local_primitives/native_relational_order_completed.rs),
[temporal](../../shardloom-vortex/src/native_temporal.rs),
[batch replay](../../shardloom-vortex/src/local_primitive_relational_batch_replay.rs).

These five tests target subqueries, nested values, numeric, temporal,
nullable, distinct, global aggregation and CTE composition. Keep the
remaining multiway joins, predicates and ordering in the controls.
The NULL-aware anti shape alone accounts for more than the net subquery
gap because positive membership wins offset it. O1 requires fewer
payload positions beyond the prior [integer lookup](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#integer-membership).
O2 starts after [bound list positions](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#bound-list-positions).
O4 starts after [ordered DISTINCT grouping](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#shared-ordered-distinct-groups).

| Test | Request slice | Share of total gap | Change | What would decide it |
| --- | --- | ---: | --- | --- |
| **O1 · Carry three-valued membership into the scan** (First) | NULL-aware NOT IN | 3.25% | Use the completed exact build, including empty and contains-NULL state, to classify a probe batch. Pass only surviving positions to the current grouped MIN consumer before asking for its payload. | Count payload positions and bytes requested. Test an empty set, NULL on either side, duplicate build values, holes within the range and an error in a rejected row. Retain the successful positive membership cases. |
| **O2 · Reduce list spans without expanding parents** (Next) | Grouped SUM of list children | 2.18% | After proving the stored child ranges, lend the current aggregate a parent group ordinal and each validated child span. Avoid repeating the parent key for each element. | Count expanded rows, key lookups and charged scratch. Cover empty, NULL and sliced parents, NULL children, overlapping or invalid ranges and checked overflow at a child boundary. |
| **O3 · Project safe expressions after ordering** (Next) | Integer, date and nullable projections | 4.48% | Carry source positions through the bounded ordering owner. Use exact range or type proofs to postpone total integer, date and nullable expressions until the final 31 positions. | Count evaluations before and after ranking. Include an overflowing losing row, leap days, a temporal limit, NULL ordering and a tie at the cutoff. Decline when proof or lineage is incomplete. |
| **O4 · Share exact identity with DISTINCT consumers** (Conditional) | Ordered tuples and scalar cardinality | 3.29% | Where a complete exact domain already exists, expose its first positions or cardinality to the relevant consumer without rebuilding a second row set. Use the declared equality and NULL policy of each operation. | First demonstrate duplicate indexing. Count stored keys and final comparisons. Distinguish SELECT DISTINCT NULL from COUNT(DISTINCT NULL), signed zero, collisions and paginated ties. |
| **O5 · Give both CTE consumers one retained selection** (Next) | Materialized projection plus a filtered consumer | 1.77% | Use Chrysalis coverage of the same generation and fields to lend immutable base columns plus a selection to the second consumer. Keep one Capillary charge until the last reader releases it. | Count copied bytes, lease duration and peak memory. Verify mismatched generations, different fields, partial coverage, cancellation of either branch and last-reader release. Preserve materialization semantics. |

## What these inputs can prove

The [fixture inspection](../../benchmarks/traditional_analytics/query_surface/operator_inputs.py)
uses the [frozen declarations](../benchmarks/native-requests-2026-12-13/requests.json)
and row generator. The inspector checks the SHA-256 of the manifest
and observations file, using only profile and query names from the
observations. It does not execute any query.
To reproduce it from the repository root, run
`PYTHONPATH=python/src:benchmarks/traditional_analytics python3 -B -m query_surface.operator_inputs`.
These observations decide which hypotheses to test. They cannot authorize
a runtime rewrite or establish a speedup.

**W2.** On the shuffled input, scan rows in physical order and keep the
last order key per partition. Continue across ties. Count a new run at
every inversion in the requested direction.

| Partition | Runs across 100,003 rows | Longest run | Rows in runs of at least eight |
| --- | ---: | ---: | ---: |
| Group | 50,036 | 9 | 25 |
| Nullable flag | 50,018 | 8 | 16 |
| Skewed key | 50,479 | 8 | 16 |

The other three profiles already have strictly increasing source IDs,
which permit forward traversal or a strict reverse. With so few useful
runs left, defer merging until an input has multiple long ordered runs.
The shuffled rows still admit an independent test of exact ranks.

**G1, G2 and G3.** Count all rows by the generated high key in physical
order. For the direct COUNT and population standard deviation, distinguish
a group that exists from one that has observed a non-null argument. The
last column measures group count only. It does not estimate bytes or time.

| Profile | Groups | Present in both halves | No values | One value | Two or more | At most one |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| small | 2,571 | 648 | 226 | 1,478 | 867 | 66.28% |
| shuffled | 63,082 | 15,604 | 23,698 | 30,385 | 8,999 | 85.73% |
| million | 632,184 | 154,753 | 59,558 | 363,412 | 209,214 | 66.91% |
| scale | 3,161,324 | 773,078 | 297,752 | 1,817,728 | 1,045,844 | 66.92% |

The key domains overlap in every profile. Cutting at the midpoint alone
cannot justify throwing away locally losing groups. G3 needs G1 or a
complete merge first. On the two largest inputs, two thirds of groups
have at most one value. Test the G2 singleton representation and charge
for its promotion table, null handling and merge work. Compare peak
memory with the current dedicated state. Keep empty groups in the result.

**S5.** Before adding a new lifetime rule, split each left population
at its midpoint. Compare the complete key tuples including NULL across
halves. In the million-row EXCEPT input all 20,020 distinct keys in
the first half appear again. In INTERSECT all 20,010 appear again.
The shuffled cases have 10,240 and 16,923 shared keys respectively.
The small cases have 161 and 184. A physical midpoint does not close
either key domain. Keep ordinary state lifetime for these inputs and
revisit when both sides can prove a completed range.

**T4.** Match each Vortex fact file to the frozen SHA-256. The
[physical inventory](../../shardloom-vortex/examples/physical_encoding_inventory.rs)
at provider `=0.93.0` assigns only `fastlanes.bitpacked.v2` to the
`unicode_text` row stream. Its `values` child contains `vortex.fsst`
and `vortex.primitive`. The small file also uses FSST in its zones.
The small, shuffled, million and scale files have 1, 13, 123 and 611
flat references respectively in each of the row and value paths.
These are references in the files. They do not count query reads.

The [generator](../../benchmarks/traditional_analytics/query_surface/datasets.py)
uses six possible labels. On admitted dictionary input the
[shared expression owner](../../shardloom-vortex/src/local_primitives/native_relational_dictionary_expression.rs)
already visits codes and evaluates the transformation once per referenced
entry per batch. The reports alone cannot prove runtime admission.
There is no evidence here of a row stream of compressed strings reaching
this predicate. Defer token summaries. Test the code traversal and the
consumer of the transformed dictionary instead (T3).

To check existing `physical_encoding_inventory ARTIFACT.vortex --summary-only`
outputs, name them `<profile>-fact-00000.json` and add
`--inventory-dir DIRECTORY` to the fixture command above. This reads only
the four reports and the manifest. A mismatched artifact, incomplete
inspection or missing field path invalidates the observation.

**O4.** Trace row identity before introducing a second index. The
[order binder](../../shardloom-vortex/src/local_primitive_relational_transform_bind.rs)
calls `group_ordered_distinct`. The
[aggregate binder](../../shardloom-vortex/src/local_primitive_relational_aggregate_bind.rs)
converts whole-key unary DISTINCT to grouping without measures. The
[aggregate owner](../../shardloom-vortex/src/local_primitives/native_relational_aggregate.rs)
uses the grouped positions for that case. A scalar DISTINCT measure
has no group-key set to build. A grouped DISTINCT measure needs both
the group domain and the finer pair of group ordinal and non-null
argument. They cannot be substituted for one another. Keep the existing
[ordered DISTINCT sharing](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#shared-ordered-distinct-groups).
No duplicate equivalent index was identified on these requests. G5
separately tests repeated contributions within the pair domain.

## How to decide

1. Start at the [ordinary request](source-aware-execution-review-2026-12-13.md#what-an-ordinary-request-can-use).
   Prove the expensive work actually occurs under the existing grant.
   Locate the current Vortex provider or shared owner before adding code.
   For a previous loss, record its original scope and the changed physical
   precondition. Reject a duplicate or unreachable idea at this step.
2. Test both admission and refusal on the same action. Compare values,
   types, order and the first error with the original native semantics.
   Include cross-batch ties, denied optional memory, cancellation,
   generation changes and final credit release. Keep required validation
   even for discarded rows. No new user switch or parallel executor.
3. Confirm actual work removed with existing receipts or focused
   correctness-test counters. Look for extra bytes, remapping, state,
   conversion or reads transferred to a different stage. Keep
   [diagnostics](request-costs-2026-12-17.md) outside scored requests.
4. After local checks, compare one isolated change with its last retained
   parent under the [benchmark policy](../skills/benchmarking.md).
   Preserve every answer, both original failures, controls and individual
   regressions. A speed change must lower both complete engine totals
   (318 matched and 159 prepared) after identity, ownership, memory and
   correctness checks. A failed target hypothesis ends that line of
   investigation even if unrelated requests move. Record the timing
   disposition independently. No competitive claim follows from these
   local observations.
