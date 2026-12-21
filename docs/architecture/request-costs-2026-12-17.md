<!-- SPDX-License-Identifier: Apache-2.0 -->

# What ordinary ShardLoom requests spend time doing

December 17, 2026 · diagnostic evidence for [item 20](phased-execution-plan.md#remaining-work-within-item-20)

**Fresh DataFrame requests spend most of setup compiling Python source.
Large prepared joins spend substantial time converting text they will discard.**
The narrowest fix is different in each case. The first needs less code on the
import path. The second needs a proof about specific rows in a specific native
array. Neither requires a second execution path.

These are [84 instrumented observations](../benchmarks/evidence/native-request-costs-2026-12-17/requests.csv).
They explain where to look. Use uninstrumented requests for decisions about
speed. The [phase plan](phased-execution-plan.md#remaining-work-within-item-20)
owns the order and acceptance criteria.

## Two findings to follow to their owners

### The hidden join values

Prepared Vortex request 791 joined five million fact rows to an entity table,
grouped the matches and returned 31 rows. The measured engine interval was
1,344.202 ms. [The recorded stages](../benchmarks/evidence/native-request-costs-2026-12-17/observations.csv)
and [their callers](../benchmarks/evidence/native-request-costs-2026-12-17/consumers.csv)
distinguish three different costs.

| Active on at least one instrumented thread | Calls | Elapsed ms |
| --- | ---: | ---: |
| Hidden value validation, including children | 24,420 | 1,219.241 |
| Payload text conversion inside hidden validation | 6,898 | 972.405 |
| Vortex offset reads | 617 | 23.107 |

The middle row sits inside the first. A further conversion took 1,542 ns
under final top-k. Together they account for all 6,899 payload text
conversions. The text conversion family was the only observed family for
356.401 ms. This is elapsed coverage across threads. Reads can overlap
conversion and include waiting. None of these durations predicts the gain
from changing a particular encoding or the cost of physical disk access.

The [match frame](../../shardloom-vortex/src/local_primitives/native_relational_matches.rs)
walks columns in order. A matched value can owe a validation even when it
never reaches a key, a measure or the output. The [bound column](../../shardloom-vortex/src/local_primitives/native_relational_match_source.rs)
already remembers some successfully checked build rows. The [shared validator](../../shardloom-vortex/src/local_primitives/native_payload_validation_typed.rs)
can inspect selected offsets, dictionary entries and views. A failed proof
goes through the existing value checks. Query errors remain observable.

#### Which values converted?

A separately authorized field trace of **791 alone** reproduced the same
31 rows, schema and conversion count. It attributed the 6,898 calls to
[three of ten hidden fields](../benchmarks/evidence/native-request-costs-2026-12-17/hidden-fields.csv).
There were 2,442 match frames and 4,901,137 matches. The field trace covered
982.219 ms of conversion. Keep its intervals separate from the original
972.405 ms above.

| Field | Distinct owners | Conversions | Present slots in converted selections | Active ms |
| --- | ---: | ---: | ---: | ---: |
| Build `entity_label` | 1 | 2,015 | 502,515 | 911.473 |
| Probe `unique_text` | 2,442 | 2,442 | 4,901,137 | 74.119 |
| Probe `long_text` | 2,442 | 2,441 | 4,899,124 | 38.204 |

[Conversion intervals overlap](../benchmarks/evidence/native-request-costs-2026-12-17/hidden-overlap.csv).
For 870.656 ms the label was the only hidden field converting. Other engine
work could run at the same time. The label belongs to one immutable build
column. Coverage skipped 427 frames completely. Another 2,006 used a mask
that made the selection nullable and blocked the exact-type proof. Nine
reached a chunked column with no applicable proof. The 2,015 selections
contained 3,563,134 slots, including 3,060,619 masked positions. Vortex
already skips masked positions when grouping child work. A present
position can recur within or across frames.

The [layout counts](../benchmarks/evidence/native-request-costs-2026-12-17/hidden-layouts.csv)
identify an important limit on reuse. Unique text used 1,480 OnPair and
962 FSST batches. Long text required 2,437 conversions over shared
dictionaries and four over dictionaries with OnPair values. One shared
dictionary passed without conversion. The seven remaining fields passed
the existing selected checks throughout. A persistent build bitmap would
not help a probe column that changes every batch.

The build reader exposed 245 parts. Independent inspection of the same
file found 61 OnPair chunks covering 499,712 rows and a final 288-row
FSST chunk. Physical and reader boundaries differ. A proof can apply
only while the owner, generation, validity and covered positions agree.
Malformed unused dictionary entries must stay unobserved. An invalid
selected value must fail in the same order, even when later discarded.

A [whole-chunk proof](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#hidden-build-text-coverage)
reduced the uninstrumented join in its own comparison from 1.318 s to
0.779 s, but the complete matched total rose by 0.749 s. We dropped that
build. The next proof must consume the admitted coordinates. It can
check the token sequence and declared length of a present value. It
cannot confer coverage on another row in the same chunk. The ordinary
ordered validator owns the first error whenever the proof cannot decide.

### Six declarations for one action

The [DataFrame adapter](../../benchmarks/traditional_analytics/query_surface/adapters.py)
constructs two file inputs, an equality join, a scoped projection, a grouped
sum, a sort and a limit. The [connected graph](../../python/src/shardloom/_connected.py)
batches contiguous typed operations and sends string expressions to the
[SQL binder](../../python/src/shardloom/_relational_sql.py). Every one of
the twelve traced DataFrame joins had this sequence.

| Stage | Why the declaration exists | Boundary to test |
| --- | --- | --- |
| Typed, typed | One native scan per source | Keep a single owner for each source and its lifetime. |
| SQL | The join condition is a string | Preserve scope and the right binding. |
| SQL | The projection renames fields on both sides | Keep alias order, ambiguity and unknown-field errors. |
| SQL | The grouped sum is supplied as an expression string | Preserve the aggregate type, NULL rules and whole-stage binding for mixed expressions. |
| Typed | Sort and limit share a native relation | Retain tie order and the declared null policy. |

Each action had one native session, admission, bind, compile and execution.
There is no evidence of six executions. The SQL binder itself accounted
for 4.48 ms over these twelve joins. A large setup improvement needs a
different intervention. Any consolidation belongs in the existing graph
and Rust binder. Keep the submitted strings and compare against both the
direct SQL and typed relation actions. Adding a special parser for a test
query would leave the general problem intact.

These [small Parquet controls](../benchmarks/evidence/native-request-costs-2026-12-17/observations.csv)
have identical case and answer digests across interfaces. Each number is
one observation in milliseconds. Declarations can move between setup and
collection across interfaces. Compare the complete action as well.

| Request and interface | Setup | Collect before engine | Engine | Collect after engine | Delivery |
| --- | ---: | ---: | ---: | ---: | ---: |
| 20 DataFrame join | 64.826 | 5.477 | 1.759 | 0.176 | 0.186 |
| 797 SQL join | 0.766 | 0.702 | 1.019 | 0.004 | 0.210 |
| 798 typed join | 0.642 | 0.580 | 1.033 | 0.004 | 0.223 |
| 63 DataFrame top-k | 65.442 | 2.855 | 2.132 | 0.177 | 0.262 |
| 801 SQL top-k | 0.716 | 0.627 | 1.767 | 0.005 | 0.271 |
| 802 typed top-k | 0.619 | 0.520 | 1.790 | 0.005 | 0.270 |
| 4 DataFrame window | 66.283 | 5.111 | 1.324 | 0.177 | 0.118 |
| 805 SQL window | 0.898 | 0.599 | 0.875 | 0.004 | 0.192 |
| 806 typed window | 0.798 | 0.502 | 0.904 | 0.004 | 0.196 |

#### Binding named join outputs

The [shared stage builder](../../python/src/shardloom/_workflow_stages.py)
can send a join and a list of explicit output aliases together. The
[renderer](../../python/src/shardloom/_relational_sql.py) keeps the
join's wildcard inside the statement. Rust still resolves a field on
the output of that join. Putting the aliases directly on the join lost
[required checks on hidden Vortex values](../../python/tests/native_join_selection_cases.py)
and moved a probe filter ahead of those checks. A discarded field can
still [contain an invalid matched value](../../python/tests/test_native_shared_provider_binding.py).

Ordinary joins can use the two bound source names directly. As-of
joins keep their derived inputs and explicit scope. Predicate
expressions beyond a simple equality retain their own declaration.
Wildcards, computed expressions, additional owners, rejected fragments,
invisible sides and duplicate aliases also keep separate declarations.
The original expression strings still reach Rust.

For the join in request 20, two typed scans still own their inputs. The
join and its named projection now use one SQL declaration. The grouped
aggregate needs the resulting aliases and keeps its own declaration.
The last typed relation applies the order and limit. A single public
action still reaches the same Rust binder.

Across the 13 small DataFrame join shapes on each of seven inputs, the
15 joins per input included two second joins and two as-of joins.
SQL declarations per input fell from 43 to 28. Typed declarations
remained at 50. Each count comes from wrapping the native session during
declaration on nonexistent paths. The depth of the graph and its
immediate child count can change. Source references, repeated uses and
the visible schema still have to agree.

The [graph checks](../../python/tests/test_connected_programming.py)
cover one-shot ownership, reused right inputs, late overrides,
parameterized SQL and first errors, including a missing key before a
duplicate projection. The [three interface checks](../../python/tests/test_native_join_demand_binding.py)
compare source declarations for the join, window and top-k above on all
seven inputs without starting the resident runtime. Fresh input checks
also compare complete answers with independent references. The
[first-use comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/README.md#decision-on-the-integrated-reader-build)
measured this change together with declaration inputs, resource checks
and optional imports. It does not isolate the cost of one SQL call.

## Inside the public action

The balanced subset contains 72 DataFrame requests. Each of six shapes ran
once for every combination of four sizes and three formats. The six
additional SQL materializations and six interface controls remain separate.
The rows below sum the same 72 observations in milliseconds.

| Part of the action | Total | Selected exclusive costs within this part |
| --- | ---: | --- |
| Setup and declaration | 4,811.503 | Package compilation 3,965.275, dataclass creation 499.928, dependencies 143.78, package execution 130.53, source reads 29.80 |
| Inside collect before engine | 407.135 | Lazy compilation 159.39, metadata 104.89, runtime 40.29, Python binding 25.50, Rust preparation 20.02, Rust declaration 12.59 |
| Engine as reported | 5,933.956 | Parallel attribution below |
| Outer timer edges | 0.003 | Difference between the measured guard and engine counter |
| Inside collect after engine | 13.512 | Report assembly 7.065, Python envelope 3.67, native delivery 1.83 |
| Delivery and consumption | 10.849 | Row delivery 5.27, field mapping 2.58, result access 1.83 |
| Complete action | 11,176.956 | Includes collect of 6,354.605 |

Compilation of `query.py` alone took 2,579.742 ms and `client.py` took
611.372 ms. The package had no precompiled Python files in this source
checkout. A reused interpreter or an installed wheel may behave differently.
The worker had already loaded the native library. Fresh worker launch,
harness imports, loading the library and checking answers are outside the
public action. This is a first-use measurement with uncontrolled file caches.

The [later operation split](../benchmarks/native-requests-formats-2026-12-19/first-use/lazy-operations/README.md)
kept unrelated join, set, batch, inspection and export modules out of
ordinary collection. Across 459 DataFrame declarations, median setup
fell from 20.743 to 18.989 ms. Both native binaries matched. The first
CLI launch still added 0.566 s outside execution against its parent.
Measure process launch separately before changing the public adapter.
The installed checks compare what loads and which plans bind. They do
not predict a repeated call's latency.

The [fragment validation comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/fragment-facts/README.md)
checked whether lexical analysis was the limiting cost. Across 47
DataFrame shapes for a single input, setup made 13 tokenizer calls
instead of 156. The larger reduction came during binding, from 1,960
to 100. Median setup on the 459 timed DataFrame requests rose
from 18.926 to 18.961 ms. Other work inside collection fell 0.031048 s
on all 489. Neither observation justifies moving a second parser into
the adapter. Keep the existing binder and measure the work that
still runs before the first declaration.

The [deferred member comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/shared-members/README.md)
kept the implementation modules deferred and shared how Python installs
the names on each public class. Setup fell on 453 of 459 DataFrame
requests, with the median moving from 18.926 to 18.114 ms. The original
489 workflows saved 0.328398 s despite an increase of 0.089286 s in
public collection. Keep the native observations separate. The next
first-use question is how much of the remaining common module work the
first request actually uses.

The [unique build position comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/unique-positions/README.md)
kept the Python declarations fixed. Setup still moved by 0.043818 s
across the 489. The five-million-row joins produced the same 4,901,137
matches. Direct and prepared Vortex both carried ten additional fields
into validation. The logical cell counts include values with proofs.
Use those counts to identify obligations, and separate actual reads,
decodes and validation work before attributing the difference.

The [client dependency comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/report-owners/README.md)
loaded report fields only on serialized results and used the same
argument owners for native and command paths. The 459 DataFrame setups
fell from 8.278287 to 7.906555 s. Complete 489-request workflows saved
0.327803 s. Public collection and both engine groups rose with the
same native binaries. Preserve the native observations independently.

The [inline key sample trial](../benchmarks/native-requests-formats-2026-12-19/first-use/key-admission/README.md)
stopped after 33 or 34 lookups on repeated validated keys while retaining
the ordered check of all 256 direct dictionary codes. The three largest
original joins saved 0.037171 s in the engine. The complete 489 added
0.026581 s. Keep the existing sampling rule. The focus for a new
proposal is avoiding group updates or repeated identity construction
across a whole admitted batch. Preserve visit order, equality and
accounted memory even if an early sample contains only one key.

The [resident dictionary trial](../benchmarks/native-requests-formats-2026-12-19/first-use/label-domains/README.md)
checked five referenced labels in a 3,000-label dictionary without
gathering codes or text. Prepared and direct Vortex join 791 improved
by 18.458 and 1.048 ms respectively. The timed calls included no
activation counters. The original 489 workflows took 0.084979 s longer.
Keep the existing proof and avoid assigning changes in CSV setup or
collection to the Vortex validation fixture.

The [frame action trial](../benchmarks/native-requests-formats-2026-12-19/first-use/frame-actions/README.md)
removed 8,949 bytes of common Python source and lowered DataFrame setup
by 0.268029 s. Other work in DataFrame collection rose 0.084816 s.
The first CLI request added 0.617957 s end to end. Excluding it changes
the direction of the comparison, so keep it in the decision and preserve
the launch history by executable digest. Neither that observation nor
a matching binary establishes a cause. The
[CLI control](../../benchmarks/traditional_analytics/query_surface/adapters.py)
uses a fresh subprocess with persistent workers disabled. Retain the
prior implementation.

[Caller detail](../benchmarks/evidence/native-request-costs-2026-12-17/dataframe.csv)
also separates file opening (1.693 ms) from reading Parquet footers
(75.191), Vortex footers (26.349) and IPC footers (0.996).
Creating the worker pool accounted for 39.465 ms. Native binding took
4.859 ms, lowering 3.302 ms, typed lowering 1.349 ms, resolution 2.846 ms,
installation 2.014 ms and compilation 0.261 ms. The resource helpers
merged limits 2,532 times and resolved them 684 times. Repetition alone
cannot establish that a policy or a fresh limit check is redundant.

### Engine overlap

The [worker intervals](../benchmarks/evidence/native-request-costs-2026-12-17/engine.csv)
cover 2,776.606 ms with at least two different categories active at once.
The left column includes overlap with other categories. The right excludes
it. A waiting coordinator can overlap productive work. Use the disjoint
[combinations](../benchmarks/evidence/native-request-costs-2026-12-17/overlap.csv)
to reconcile elapsed time, never a sum of the left column.

| Deepest measured category | Active ms | Only category active, ms |
| --- | ---: | ---: |
| Group state | 1,811.483 | 932.955 |
| Windows | 1,226.265 | 1,218.707 |
| Text conversion | 1,065.284 | 373.020 |
| Value gathering | 1,055.308 | 96.609 |
| Other value validation | 882.508 | 76.525 |
| Source decode | 375.448 | 114.380 |
| Source identity | 144.986 | 25.267 |
| Offset reads | 108.725 | 11.212 |

Prepared top-k 792 spent 637.932 ms in execution. Payload copying was
active for 521.225 ms including children and 488.197 ms excluding them.
The top-k consumer accounted for 418.455 ms of gather activity and final
ordering for 89.294 ms. Offset reads covered 9.394 ms. A range worker
spanned 632.942 ms, including waits. Treating that interval as time spent
reading would point at the wrong component.

### What the top-k copies did

A second look at the [14 saved top-k traces](../benchmarks/evidence/native-request-costs-2026-12-17/ordering.csv)
separates checking discarded inputs from building the retained result.
The [streaming prefix](../../shardloom-vortex/src/local_primitives/native_relational_sort_streaming.rs)
validates a large batch before reading its ordering keys. For rich
records, [complete validation](../../shardloom-vortex/src/local_primitives/native_payload_validation.rs)
enters the copier with retention disabled. Counting all copier calls as
output materialization would misidentify the largest cost in request 792.

| Disjoint work across 2,442 input batches of request 792 | Elapsed ms |
| --- | ---: |
| Check incoming values without retaining them | 430.665 |
| Bind the batch to the sort | 3.590 |
| Choose the prefix | 35.642 |
| Gather the changed prefix | 147.885 |
| Bind the retained rows | 0.914 |
| Time inside batch handling outside these markers | 12.333 |
| Total from unrounded batch intervals | 631.028 |

All five million rows reached validation. The prefix changed 1,566 times
and stayed the same 876 times. Each change detached 31 rows, for 48,546
rows over the action and 3,773,216 reported buffer bytes. The 2,442
validation visits included only 7.163 ms of text conversion. The 3,132
copier visits inside retained gathers accounted for 90.533 ms. Three
final visits after the input batches used another 0.028 ms. Together
these account for the 5,577 visits covering 521.225 ms. The earlier
consumer totals classify work by the closest marker on the stack,
including nested ordering operations. This table uses the enclosing
batch and keeps each child in its phase.

For the large Arrow IPC and Parquet actions, no corresponding incoming
copier call appears inside prefix selection. Their late payload reads
occur outside those batches. Keep the source coverage obligations in
view when comparing formats. The [retained value proofs](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#resident-decimal-and-list-validation)
now use the decimal representation when every coefficient fits the
declared precision and validate complete list extents without expanding
element positions. The four prepared top-k requests fell from 0.774 s
to 0.392 s on their own uninstrumented comparison. This combined change
does not tell us how much each proof contributed.

## Ingest before the first query

The [four writer observations](../benchmarks/evidence/native-request-costs-2026-12-17/README.md#separate-writer-observations)
include 80 real Vortex files and independent readback. The final writer
spent 13.757 of 14.019 seconds encoding and writing. The largest fact
file accounted for 11.075 seconds from preparation through publication.
The 20 sources took 14.531 seconds on the unchanged parent. Avoid
discarded layout probes inside the existing bounded writer. Changing
query startup cannot remove that first write. Reuse of a prepared
file must still satisfy the source generation and schema checks.

## Where the work belongs

The [operator experiments](operator-experiments-2026-12-17.md) divide
the retained public gap into six groups. Each proposed change has a
shared owner, a test for the work it would remove and a refusal case.
The separate trace below helps decide whether the work is present.

The [measured decisions](../benchmarks/native-requests-source-reuse-2026-12-16/README.md)
keep original increases even for patterns that look promising here.
In particular, the [first declaration](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#first-python-declaration)
and [optional client imports](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#optional-client-imports)
remain dropped. The second comparison had uneven package bytecode.
Two later comparisons recorded each source state before launch and
verified identical native binaries. [Workflow declarations](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#shared-frame-declarations)
and [optional methods](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#optional-client-and-frame-methods)
reduced setup on all 459 fresh DataFrame calls in each comparison.
The latter also lowered both engine and complete workflow totals in
each cohort against its direct parent. Both changes leave the earlier
native references intact.

[Typed set declarations and optional reports](../benchmarks/native-requests-source-reuse-2026-12-16/README.md#typed-set-declarations-and-optional-reports)
then removed four native session starts during declaration. Setup fell
on 458 of 459 DataFrame requests. Complete workflow time fell by 2.095168 s
across the 489 requests. Both engine observations increased with
byte-identical binaries. Retain the change under the [complete workflow rule](../skills/benchmarking.md#python-setup-on-the-frozen-request-series)
and keep the native references unchanged.

The [declaration check](../benchmarks/native-requests-formats-2026-12-19/first-use/README.md)
covers the next change. Carry source bindings and ceilings from the same
rendered values. Preserve the immutable prefix's effective limit and
admit only new operations against it and the current client policy.
A replaced window key releases only its own inputs. Explicit constraints
and live, source-free subqueries still apply. Optional transforms,
inspection and summary models load when requested. The 343 ordinary
declarations match the parent. No new workflow timing follows from that
check.

The next [import checks](../../python/tests/test_public_exports.py) keep
process binary discovery, command routing, incremental batch consumers
and optional expression constructors out of a plain file declaration.
All file-specific names still call the same
[source declaration](../../python/src/shardloom/query.py). Loading a
constructor resolves the original function through the existing export
table. No file, command or native session is opened by discovery.
The [paired release check](../benchmarks/native-requests-formats-2026-12-19/first-use/optional-owners/README.md)
retains this change. With byte-identical native binaries, all 459
DataFrame setups improved. Total workflow on 489 requests fell from
30.409991 to 28.261692 seconds. One CLI control contributed most of
the reduction inside collection. The 477 workflows outside the interface
controls also improved. Keep the engine increase of 0.020552 seconds
visible and preserve the native references.

The [delivery check](../benchmarks/native-requests-formats-2026-12-19/first-use/row-delivery.md)
found a cost that moved from setup to export. Loading specialized
codecs on demand saved setup work. Exporting a plain integer still
loaded UUID support in Rust. The retained exporter resolves Python
constructors per batch on the first value that needs them and reuses
column names across independent output dictionaries. Preserve the
separate lost observation, the slower Rust control and both earlier
engine references.

The [structural research](native-execution-structural-research-2026-12-12.md#decisions-in-order-of-value)
records the underlying sources. The [component inventory](source-aware-execution-review-2026-12-13.md#what-an-ordinary-request-can-use)
distinguishes applied behavior from advice. These are decisions about
ShardLoom's own components. The external engines supply no execution.

| Research or observation | Existing owner and decision | Evidence that controls the decision |
| --- | --- | --- |
| Polars and DuckDB selection and join work | [Selections](../../shardloom-vortex/src/local_primitive_relational_selection.rs) and [match identity](../../shardloom-vortex/src/local_primitives/native_relational_join_identity_tests.rs) already carry identity and source order. Extend the selected-value contract for hidden join fields and top-k. | Reject foreign owners, duplicates masquerading as identity, unseen invalid values and holes. Prove fewer conversion calls on selected rows. |
| DataFrame declarations and native initialization | [Graph binding](../../python/src/shardloom/_connected.py) owns composition. [The native session](../../shardloom-python/src/session.rs) owns declarations. Keep expression semantics and validation in Rust. | Compare the three interface triples, including scoped strings. Count native method calls, public setup, binding and complete consumption separately. |
| First import and repeat use | [Query construction](../../python/src/shardloom/query.py) and [the client](../../python/src/shardloom/client.py) own first-use imports. Avoid loading optional features on ordinary scans. | Record bytecode actually available. Preserve a fresh action, an installed client, reused dependencies, export identity and a replaced registration. A faster setup cannot reverse a lost engine decision. |
| Top-k and rich values | [Record validation](../../shardloom-vortex/src/local_primitives/native_payload_validation.rs) visits nested parents and decimals in field order. [Streaming order](../../shardloom-vortex/src/local_primitives/native_relational_sort_streaming.rs) still owes errors on discarded rows. | Reuse selected coordinates and leaf proofs. Compare a late bad loser with a bad key, null parents, invalid offsets, signed zero and ties. Keep scratch charged through consumption. |
| DataFusion state lifetime | [Aggregate spill](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_spill.rs) uses complete-order evidence. [Group ordinals](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_ordinals.rs) own remapping. Frame state belongs with the window, under the same grant. | Distinguish key insertion, resize, remap and partial merge. Require global order before freeing a group. Test A, B, A across batches, a skewed partition, retreating bounds, sparse outliers and NULL. |
| Iceberg visibility and Snowflake predicate inversion | The [table reader](../../shardloom-vortex/src/universal_format_io/demanded/table/iceberg.rs) and [expression binder](../../shardloom-vortex/src/local_primitives/native_relational_expression.rs) can use proved constants, empty manifests and exact integer widening. Keep those decisions in source demand. | Keep delete keys, missing counts, physical overrides and lossy casts observable. Measure footer work and demanded bytes apart from offset reads and decode. |
| Databricks snapshot identity | [Generation validation](../../shardloom-vortex/src/source_identity.rs) and [resident reuse](../../shardloom-vortex/src/resident_source_segment_cache.rs) bind data to its owner. The 72 DataFrame calls had 116,333 generation checks. Coalesce only within the same proven lifetime. | Replace the path while the old result is held. A fresh bind sees new data. Stale actions fail. A sparse Chrysalis proof covers exactly the recorded generation, fields and positions. |
| Inference serving and storage I/O | [Segment ownership](native-execution-structural-research-2026-12-12.md#ownership-lessons-outside-query-engines) already distinguishes a hit from an avoided copy. Capillary units retain credit until consumers finish. | Require one physical charge, bounded reads, last-owner release and no cancelled publication. Compare same-generation reuse and disjoint ranges under pressure. |
| Skew, placement and adaptation | [PulseWeave](../../shardloom-exec/src/pulseweave.rs) can propose a grant. The [pool](../../shardloom-exec/src/compute_pool.rs) and [work sizer](../../shardloom-vortex/src/native_work_sizing.rs) apply limits. Keep automatic feedback conditional. | Order 7 needs measured imbalance after pruning, busy and blocked workers, queue depth and a slow consumer. No additional scheduler. |
| Reports and public result delivery | [The native backend](../../python/src/shardloom/_native_backend.py) and [result models](../../python/src/shardloom/models.py) translate the same terminal evidence. The maintainer closed delivery optimization on December 21. Preserve the timing column and correctness checks. | Check field order, certificate, refusals, explicit export and complete delivery. Avoid materializing the same values twice or moving required work into an accessor. |
| Ingest and persistence | [Bounded ingest](../../shardloom-vortex/src/ingest_bounded_layout.rs) and [writer probes](../../shardloom-vortex/src/vortex_ingest_layout_probe.rs) own producer progress and layout choices. [PR 1807](https://github.com/depsilon/shardloom/pull/1807) addressed the stall and discarded dictionary work. | Prepared requests reuse files. Evaluate preparation independently with readback of real Vortex payloads. A placeholder cannot prove persistence. Order 6 requires repeated same-region misses before adaptive layout work. |
| Historical drops | Keep [retired mechanisms](source-aware-execution-review-2026-12-13.md#further-decisions) out until a physical precondition changes. This includes speculative preparation, duplicate overlap queues and Resonance. | Record the original failure, changed proof, actual caller and a negative control. Separate a correctness repair from a speed decision. |

## Checks at the shared callers

The [84 stored diagnostics](../benchmarks/evidence/native-request-costs-2026-12-17/README.md#coverage-and-identity)
include six SQL materializations and six interface controls in addition
to the 72 DataFrame actions. These are historical call counts. The
[offline verifier](../benchmarks/evidence/native-request-costs-2026-12-17/verify.py)
checks each request before summing. A worker span can overlap another
span. Neither a count nor the time in overlapping spans is a saving.

| Input | Requests | Opens | Footers | Generation checks | Source reads | Vortex reads |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 32 | 38 | 38 | 33,570 | 11,188 | 0 |
| Arrow IPC | 26 | 30 | 30 | 62,089 | 23,731 | 0 |
| Prepared Vortex | 26 | 30 | 30 | 23,488 | 90 | 11,474 |

**File identity.** The 119,147 generation checks include 116,333 on
the DataFrame calls. A check can examine both a path and a held file.
The [reader](../../shardloom-vortex/src/source_identity.rs) validates
before a positioned read and after it completes. Keep both boundaries.
[Reusing a segment](../../shardloom-vortex/src/resident_segment_reuse_io_tests.rs)
must still detect replacement after the scan and mutation before a
cache hit. [The final consumer](../../shardloom-vortex/src/local_primitive_relational_source_demand_tests.rs)
can also change the source. To reduce checks, reduce the number of
physical requests under the same owner. A successful earlier check
alone cannot establish the next generation.

**Selected dictionary codes.** Within one discarded text column, the
[reference set](../../shardloom-vortex/src/local_primitives/native_payload_dictionary_codes.rs)
tracks only the codes used by selected, present rows. A packed match
fixture gathers zero codes instead of 8,037 and checks 129 referenced
labels. This is independent of reuse across match frames. The
[separate comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/selected-codes/README.md)
retains the lower 489-request workflow and records both outcomes for
the 34 joins. Engine time fell 16.543 ms on prepared Vortex and rose
15.595 ms on direct Vortex. The timed records cannot assign either
change to a specific code layout.

**Footers.** All 84 actions read one footer per open, including two
per join. There is no second footer per input here to cache. Keep
[one shared range directory](../../shardloom-vortex/src/local_primitive_relational_source_demand_indexed_tests.rs)
and the union of demanded columns before replay. Insufficient credit
must refuse independent IPC reads before opening the header. Missing
Parquet statistics must keep the residual and all candidate groups.

**Groups.** The 9,659 calls to the instrumented intern function all
belonged to the 14 joins. All twelve high-cardinality groupings recorded
other group work with zero calls to that function. Count remaps at
[partial merge](../../shardloom-vortex/src/local_primitives/native_relational_aggregate.rs).
Reuse the charged map per batch. A count-distinct merge keeps it through
the union because its keys contain worker-local ordinals.
[Reordering two groups](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_distinct_merge_tests.rs)
requires two fresh hashes after an identical partial required none.
A group can [return after a different group](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_count_partial_tests.rs)
even when its dictionary code has changed. Keep its state live.

The [aligned count trial](../benchmarks/native-requests-formats-2026-12-19/first-use/aligned-counts/README.md)
covered the last merge of two integer directories. Visiting their shared
range once reduced slot visits from 4,608 to 3,328 on the overlap test.
Each of the three largest counts improved. The 489 workflows together
took longer, so the original merge stays in the engine.
The [integer batch trial](../benchmarks/native-requests-formats-2026-12-19/first-use/integer-batches/README.md)
instead changed updates and partials. Borrowing the integer slices once
per batch lowered engine time on nine of twelve counts. Their workflows
saved 0.016993 s. The other 477 cost an additional 0.172330 s, so keep
the existing update as well.

**Windows.** The 14 window calls recorded 140 frame spans. These
count calls, not values read. The [moment test](../../shardloom-vortex/src/local_primitives/native_relational_window_moments.rs)
tracks input reads across three disjoint ranges. Repeating the same
112 positions reads none. Shrinking to 40 positions inside those blocks
requires reading all 40. Expanding to 80 reuses 40. Clearing the frame
and returning to those same 80 positions requires 80 reads. Keep only
complete blocks in the current partition. Also check
[near matches and exclusions](../../shardloom-vortex/src/local_primitive_relational_window_shared_tests.rs)
and [denial, cancellation and retry](../../shardloom-vortex/src/local_primitive_relational_window_frame_tests.rs).

**Scheduling.** The [ORC stripe run](../benchmarks/native-requests-formats-2026-12-19/orc-stripes/README.md)
used a second reader on 53 requests without changing which stripes were
read. Only 32 also gained an operator worker. Keep those two counts
separate when evaluating the existing grant and queue. A
[partition with a seven-row tail](../../shardloom-vortex/src/local_primitive_relational_window_worker_tests.rs)
must keep the tail and release the grant. The [pool tests](../../shardloom-exec/src/compute_pool_wait_tests.rs)
separate idle workers from blocked admission and result retention.
[Held results](../../shardloom-vortex/src/resident_file_serving_tests.rs)
can deny a scan while still allowing metadata requests.
The [shared grant test](../../shardloom-exec/src/compute_pool_group_tests.rs)
parks one operation without taking capacity from a ready sibling.
The [worker comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/worker-grants/README.md)
verifies the retained reader counts. Its two-worker schedule cannot
show what a wider pool would do. The optional summary counts
completed limit waits and intervals separately and includes workers
with no jobs. The saved trace lacks these measurements after pruning.
It cannot justify changing PulseWeave's placement decisions.

**Reports.** Keep result ownership in the existing native handle.
The 72 DataFrame calls recorded 72 report assemblies and 72 Python field
mappings during collection. Explicit row delivery and field lookup
followed collection. These are totals across actions. The
[public collection test](../../python/tests/test_native_unary_collection.py)
counts one plan, one collection and one report on a single action.
Reading its certificate and fields exports no rows. Logical and wire
requests each export once. A refused export cannot replay the plan.
The [process test](../../python/tests/test_native_bounded_workflows_binding.py)
removes the source after collection to check delivery without reopening.
Keep typed fields authoritative over legacy duplicates.

**Writer probes.** None of these query actions rewrites its stored
input. Keep the [Vortex layout probe](../../shardloom-vortex/src/vortex_ingest_layout_probe.rs)
when a dictionary is still possible. [Writer tests](../../shardloom-vortex/src/vortex_ingest_numeric_encoding_tests.rs)
check the lower bound for omitting the probe, compare actual file bytes
and read back the values. A constant array compressed by a probe can
be discarded by the dictionary strategy. Only the storage writer
establishes which representation persisted. Measure new writer choices
on regenerated files with independent readback.
The [ingest controls](../benchmarks/evidence/native-request-costs-2026-12-17/README.md#separate-writer-observations)
already covered both probes on 20 sources each. All four builds produced
the same Vortex bytes and matched the independent IPC reference. The
single fixed-order comparison cannot separate run order from probe cost.

### Ordered worker results

An empty work queue does not tell us whether the caller has anything
to merge. The [test observer](../../shardloom-vortex/src/local_primitives/aggregate_chunk_result_observation.rs)
adds one summary per stage and one sample per live window slot when
wait observation is on. It records successful ordered joins only.

| Interval | What it includes |
| --- | --- |
| Job returns before join starts | Time before the caller asks for the result. It can include publication or work on an earlier result. |
| Join starts before job returns | Time waiting for that job, including any time in the queue. |
| Handoff | The rest of the measured join, including the pool and channel. A job return does not establish that the channel is ready. |
| Join ends to merge callback | Time holding a joined receipt before merge starts. The callback can still fail. |
| Merge starts to release | The callback, cancellation checks and cleanup until the permit is released. |
| Join ends to drop without merge | Time held if the callback never runs, including cancellation before merge. |

Only the second and third rows sum to the existing join clock. Other
intervals can overlap across slots. Joined bytes use the lease after
resizing. Peak held bytes include only simultaneous joined receipts,
excluding pending work, the destination state and other allocations.
The [ownership tests](../../shardloom-vortex/src/local_primitives/aggregate_chunk_jobs_tests.rs)
check borrowed and owned merges, cancellation before entry, unwinding,
abandoned receipts, inline work and worker pools. The earlier traces
cannot supply these new measurements. No scheduling decision consumes
them.

## Reader work at the format boundary

The shared engine still owns demand, filtering, execution and memory limits.
Each reader translates that demand into work on its own physical input.

| Input | Work removed | What still happens |
| --- | --- | --- |
| CSV and TSV | Keep discovery on one open source. Bind field types and decimal parameters once. After the profile sample, validate fields without retaining a row of scalar values. | Check every record, including hidden fields and observed nulls. The reader can reuse fully checked, credited pages on the same held input. Quoted empty strings and unquoted nulls remain distinct. |
| Avro | Reuse the admitted file header and skip compatible runs of omitted fields in source order. Size sequential reads against available credits and any explicit serving limits. | Read the blocks and traverse the record encoding. Check union tags and boolean bytes, including omitted fields, before returning a batch. |
| ORC | Move the same projected reader forward to the next admitted stripe, including across a gap. Retain the file schema and reader workspace. | Open stripe streams separately. Reject an unfinished selection, a rewind or a filtered reader. The shared row limit still applies within a stripe. |

The Avro checks exercise the [binary encoding](https://avro.apache.org/docs/1.12.0/specification/#binary-encoding)
with malformed values in both selected and hidden positions. Two files with
independent headers exercise ordinary reads and an explicit limit on in-flight
bytes. An unconstrained request must not divide two unlimited values into a
one-byte read. The tests also check that dropping each reader returns its
credits. The ORC tests cover both contiguous and separated stripes. The text
tests put malformed values beyond the sample and split escaped quotes at a
buffer boundary.

For an Avro array or map, a negative count supplies the byte length of
one block of items. The [reader](../../vendor/arrow-avro/src/reader/record.rs)
checks the count and lends only that extent to the item decoder, including
when the field is omitted. A short or oversized payload cannot shift
the next field. The [literal container tests](../../shardloom-vortex/src/universal_format_io/avro_batch_tests.rs)
check projections against the complete read, including the first bad
boolean or nullable tag, terminal failure and full memory release.

The [source inventory](../../shardloom-vortex/src/universal_format_io/demanded/admission.rs)
supplies the same held file for discovery, preparation and query replay.
Each cursor owns its position. Optional content fingerprinting uses physical
text bytes from discovery, before gzip or Zstandard decompression. The
[public SQL checks](../../shardloom-cli/src/public_relational_format_demand_tests.rs)
compare the digest with the original file across two actions. Only successful
discovery of the held generation exposes a digest.
These bytes count once as schema discovery. Fingerprint read bytes report
only additional reads, including the separate pass for binary formats.
The [compressed member checks](../../shardloom-vortex/src/universal_format_io/text_stream/tests.rs)
compare against an independent digest of the original compressed file.
Query replay still reads the record stream.

The [held reader](../../shardloom-vortex/src/resident_local_read.rs)
splits large reads at the session's per-request share. Callers needing a
complete range still receive the exact bytes. Avro and full-file fingerprint
reads share buffer sizing and reservation. The [IPC check](../../shardloom-vortex/src/universal_format_io/demanded/ipc_count_tests.rs)
computes a requested digest for a file with a 1 MiB field under a 512 KiB
grant. Its count reads only headers. The [serving check](../../shardloom-vortex/src/universal_format_io/demanded/admission_tests.rs)
replays 12,000 CSV rows with an 8 KiB limit shared by two requests and
verifies that a 9,000-byte exact range arrives in three reads.

The [text reader](../../shardloom-vortex/src/universal_format_io/text_stream.rs)
lends CSV, TSV and JSON Lines records to the adapter while the complete
record and line ending are in the current buffer. The grammar, UTF-8 and
cancellation checks apply to borrowed and copied bytes. An owned header,
a record spanning reads or a final record without a line ending still needs
credited storage. In the [delimited adapter](../../shardloom-cli/src/sql_local_source_runtime/delimited.rs),
up to 16 selected field spans fit on the stack. Wider requests use the
same parser and grow with the selected width.

The [Avro controls](../../shardloom-vortex/src/universal_format_io/avro_batch_tests.rs)
check that a 32-bit integer with more than five bytes fails even when its
numeric value would fit. This matches the [Apache reader's width check](https://github.com/apache/avro/blob/release-1.12.0/lang/java/avro/src/main/java/org/apache/avro/io/BinaryDecoder.java#L143-L165).
A run of omitted non-nullable longs may advance several complete values
per eight bytes. The [cursor tests](../../vendor/arrow-avro/src/reader/record_semantics_tests.rs)
compare positions and errors with scalar skipping for all 256 combinations
of continuation bits and for malformed or truncated values.

[Avro Deflate](https://avro.apache.org/docs/1.12.0/specification/#required-codecs)
uses a single raw stream. The
[fastavro 1.13.1 writer](https://github.com/fastavro/fastavro/blob/1.13.1/fastavro/_write_py.py#L343-L350)
can retain the first three big-endian bytes of the Adler-32 checksum.
The [Deflate reader](../../vendor/arrow-avro/src/compression_reserved.rs)
accepts that suffix only after a complete stream and only when every byte
matches the decoded payload. Standard streams skip the checksum calculation.
Truncation, different lengths and mismatches fail. The three bytes are a
compatibility check and provide no guarantee of data integrity.

The [codec checks](../../vendor/arrow-avro/src/compression.rs) for Deflate
and Snappy apply both with and without a block reservation. Discovery for
[projected Avro files and in-memory manifest bytes](../../shardloom-vortex/src/universal_format_io/budgeted_projection.rs)
borrows a single cursor. The projected reader keeps the parsed header,
the cursor and any buffered bytes from the first block. Tests cover a
one-byte buffer, read-ahead across the header and an empty projection.

These are correctness and work-count checks. They leave the
[original 636 observations](../benchmarks/native-requests-formats-2026-12-19/README.md)
unchanged.

## Direct Vortex imports

A direct file import now uses the native table writer for held local scans and
column-only projections. The [source walk](../../shardloom-vortex/src/local_primitive_relational_source_path.rs)
recognizes aliases, duplicates, reordered fields and compacted stages. The
[sink](../../shardloom-vortex/src/local_primitive_native_sink.rs) uses the
[bounded ingest layout](../../shardloom-vortex/src/ingest_bounded_layout.rs)
to finish one columnar subtree at a time. It reserves metadata as nonempty
batches arrive, checks the footer and reopens the staged file before publishing.
There is no second input pass to count batches.

Filtered or computed results and caller-supplied batches retain the existing
fragment writer. The existing flat layout also applies below 32 MiB, above
1,024 top-level fields, for empty schemas and for managed binary objects.
These conditions govern the output layout. They do not change which inputs
the query engine accepts. Existing flat files remain readable and gain the new
layout only on rewrite.

The original [import test](../../shardloom-vortex/src/local_primitive_relational_source_demand_import_tests.rs)
wrote two IPC batches of 4,096 and 4,097 rows with three columns. Fresh
sessions read one field and then all fields. The flat control requested 200,532 bytes in five segments
for either read. On the columnar file the one-field read requested 604 bytes
in five segments and the full read requested 21,860 bytes in 15 segments.
Those counts apply to the original split. The current fixture supplies a full
8,192-row batch and a final row. It requires two native submissions, identical
values and fewer bytes and segments for a narrow read.

The [public checks](../../python/tests/native_adaptive_resource_cases.py)
write IPC, Parquet, CSV, Avro and ORC through DataFrame, typed relation,
Python SQL, embedded workflow and CLI SQL declarations. They verify field
order, values and narrower reads after reopening. The original direct Vortex
window failure and its [separate repair check](../benchmarks/native-requests-formats-2026-12-19/README.md#direct-vortex-window)
still refer to the original flat file.

## Checking work at input boundaries

The December 19 follow-up belongs to item 20 under RFC 0044. Vortex 0.93
already provides typed chunks, slicing, dictionary codes, decimal byte
parts, file projection and row ranges. Use those operations inside the
existing scan, payload and sink owners. ShardLoom must still establish
selection coverage, preserve error order and hold memory credits until
the last consumer releases each buffer. In particular, resolving a whole
decimal chunk is safe only for a complete observed domain. A sparse take
or a masked parent can hide an invalid coefficient in the same chunk.
The generic decimal builder can narrow it before validation.

The [direct top-K test](../../shardloom-vortex/src/local_primitive_relational_source_demand_ranked_vortex_tests.rs)
uses four IPC batches, a Vortex file and an independent ordered reference.
Across 8,192 records the former validator made 8,226 provider calls. The
revised test allows four whole parts plus 34 copied winners for an offset of
three and a limit of 31. A native scan can lend the complete input batch to
one prefix while preserving the original payload and key checks on each
2,048-row page. A losing row can still invalidate the result. No second
source read, unchecked late fetch or change to client page size is required.
The unfiltered import also lets Vortex choose separate dictionary codes and
values for repeated text on full batches. Short fragments stay on the
ordinary compressed layout to limit the number of footer entries.

The same source contract applies to row-oriented inputs. CSV owns
record framing and type discovery. Avro owns its container blocks and
writer schema. Both must supply ordered, generation-checked results under
the shared grant. SQL, DataFrame and CLI callers use the same native
operators. Keep explicit preparation separate from direct reads.

For large Avro containers, the admitted header can inspect the two lengths
at each block boundary and, for Snappy, the decoded size prefix. These
lengths are only scheduling hints. No row, checksum, field or sync marker
is certified by that inspection. The ordinary reader must still consume
each complete block, including skipped fields, under its decoder credits.
Use the existing ordered range controller and one bounded reader per
contiguous slice of a held file. No parallel admission for a prefix,
an unbounded decoder estimate, a reused producer or a partial directory.
Count directory reads even when range admission declines. Require serial
answer and first-error agreement, cancellation and credit release.

### Sizing Avro batches

An admitted Avro block also bounds the next decode. A short block alone
does not set the target for the next block. Keep the shared controller's
observed widths, headroom checks and recovery after real pressure. The
[variable-block test](../../shardloom-vortex/src/universal_format_io/demanded/avro_block_tests.rs)
needs eight batches for seven raw or Snappy blocks. Only the 8,193-row
block crosses the 8,192-row ceiling. The same fixture previously needed
fourteen batches.

The decoder can reserve a selected column's fixed-width values or parent
offsets on its first append. The existing memory owner must admit the
request. A declined hint leaves incremental growth in place. Byte lengths,
child counts and validity still follow the data. The
[provider tests](../../vendor/arrow-avro/src/reader/record_memory_tests.rs)
check one reservation for 721 integers in place of eleven, malformed input
before allocation, cancellation, tight grants and the lifetime of slices.
The [Avro comparison](../benchmarks/native-requests-formats-2026-12-19/avro-blocks/README.md)
checked all 159 answers and retained the change. It saved 61,307 batch
handoffs with identical physical reads and rows. Most of the engine gain
came from the twelve largest requests. The small profile got slower.
The [input inventory](../benchmarks/native-requests-formats-2026-12-19/input-work/README.md)
separates framing, decompressed lengths and projection. The 113 fact-only
requests leave 93.1% of top-level positions unprojected. They still have
to traverse the row encoding. Check grouped skips and branch validation
before revisiting the block directory.

### Narrowing nested Vortex offsets

The retained direct files use eight-byte offsets for lists and nested
text where prepared files use four. The scale top-K needs the list but
not the text record. Its referenced segment bytes differ by 20,041,576.
The difference in completed reads is larger. The two file layouts alone
cannot establish which merged ranges a new writer will produce.

Use one [provider writer](../../shardloom-vortex/src/vortex_ingest_nested_offsets.rs)
at the existing flat layout boundary. For a budgeted chunk with at least
256 rows, try a narrower resident integer type using the full child length
or backing byte length. Check every offset for order and bounds. Reserve
the replacement buffer and any additional heap slots before constructing
the parent. Keep the original owners, child data and validity through
serialization. Leave the source chunk intact on pressure, equal or wider
types, device coordinates or encoded offsets. Timestamp-bearing subtrees
keep their current compressor.

The [writer checks](../../shardloom-vortex/src/vortex_ingest_nested_offsets_tests.rs)
cover masked text, slice tails, width boundaries and exact release.
The [native readback](../../shardloom-vortex/src/local_primitive_relational_source_demand_nested_layout_tests.rs)
checks real stored offsets and typed results from both preparation and
direct writing. The [comparison](../benchmarks/native-requests-formats-2026-12-19/offset-width/README.md)
keeps the shared change for newly written files. Direct Vortex gained
more than prepared Vortex lost. Keep the file preparation receipts
separate from the read decision.

### Borrowing complete Avro blocks

A full compressed scan can request a 512 KiB buffer when the pool
has at least 128 MiB available. Keep the existing one part in 256
headroom limit above the 8 KiB minimum. A row prefix, raw input or
missing header retains the previous 128 KiB ceiling. The held byte
range and serving limit can reduce either request further. No codec
owns a second read cursor.

The [block decoder](../../vendor/arrow-avro/src/reader/block.rs)
uses the same count, size and sync states for every input. When a
compressed payload and its complete marker fit in the current read,
lend those bytes until the [reader](../../vendor/arrow-avro/src/reader/mod.rs)
checks the marker and decompresses them. The output remains charged
even when a block crosses batches. Keep the owned path for fragments.

The [literal tests](../../shardloom-vortex/src/universal_format_io/avro_batch_tests.rs)
use two nine-byte Snappy payloads that expand to three bytes each.
A complete block fits within a three-byte block allocation in addition
to the input buffer. Splitting its final sync byte requires twelve bytes
for the first block. A two-byte grant rejects both cases. Cross-check
the [actual file reads](../../shardloom-vortex/src/universal_format_io/demanded/avro_block_tests.rs)
under pressure, with serving limits and with a one-row prefix.
[The paired Avro runs](../benchmarks/native-requests-formats-2026-12-19/avro-buffer/README.md)
record 127,253 and 32,002 data reads for the same bytes, rows and batches.
Keep the block loan and buffer limit together for this trial.

### Checking omitted Avro byte lengths

[The projection cursor](../../vendor/arrow-avro/src/reader/cursor.rs)
advances over omitted byte values with one- or two-byte nonnegative
lengths only if the complete payload fits in its current slice. This
also applies inside sized collections. Other encodings and short values
use the ordinary byte reader, preserving its position on a failure.
The [Avro comparison](../benchmarks/native-requests-formats-2026-12-19/reader-validation/avro-bytes/README.md)
kept the same reader counters and saved 1.357859 seconds in the engine
across 159 requests. The four higher engine observations came from the
small profile. Reusing decoded block capacity remains a separate question.
A larger retained allocation would have to fit alongside the next payload,
including fragments and returned batches, without weakening the grant.

### Recording delimited file boundaries

For uncompressed CSV and TSV only, the held discovery cursor can record
the byte following a complete record every 8,192 rows. Compute the offset
from completed input bytes less unread bytes in the same buffer. Keep at
most 64 starts, doubling the row stride when necessary. Only positional
decoders without a row cap may publish this index. A quoted line break
does not advance the row count. Range zero starts before the header and
only its decoder skips that header. Preserve ordinary replay for compressed
inputs, named records, small inputs, repeated producers and limited scans.
Use the same range controller, generation checks, bounded cursor and
physical row accounting as Avro, with no extra I/O for the directory.
The original grammar and complete discovery remain authoritative.

In the delimited adapter, keep structural syntax checks independent of
conversion. Once discovery has filled the profile, a declared integral
field may establish representability directly from its digit count and
sign. The ordinary scalar parser handles the remaining cases, including
limits and diagnostics. Replay must still check syntax and width. No
delimiter shortcut may turn an invalid hidden field into a successful
answer. No retained column, inferred schema or cache crosses generations.

### Reusing declared CSV and TSV columns

Each static input can suggest a narrow set of fields before schema
discovery. [Typed declarations](../../shardloom-cli/src/sql_native_relational_pruning.rs)
and [SQL](../../shardloom-cli/src/sql_canonical_projection_hint.rs) share
the same state across child declarations. An outer positive limit can
still require a full scan for grouping or a sort. A limit nearer the
source must have its own proof. Decline plain prefixes, zero or unresolved
limits and application callbacks. A lone unqualified
`*` without `DISTINCT` can pass through known demand. It cannot name
fields on its own. Keep hidden sort keys, window inputs, partition and
order columns. The hint never authorizes a plan.

Follow joins, set operations and the projected inputs to distinct and
explode through both declaration forms. Union demands on repeated leaves
before creating any pages. The normal binder still owns name resolution.
Check each source against its own header, then require coverage of every
bound ordinal at read time. Cardinality-only plans still need their first
physical field. A whole row needs an explicit lower projection to bound
its width. Limit speculative traversal of shared declarations to 256
visits. Reaching the limit leaves the ordinary reader in charge.

The [page owner](../../shardloom-vortex/src/universal_format_io/text_stream/projection.rs)
reserves the complete buffer capacity before appending values. Integer,
floating-point, boolean, date, microsecond timestamp and decimal columns
use their physical widths. Each short UTF-8 column has its own 96 KiB
payload budget per 8,192-row page, plus offsets, validity and overhead.
A single field can use the entire payload. A nullable int64 list has
room for 16,384 children including nulls per page. Check child capacity
before appending any part of a list. After the profile sample,
the [adapter](../../shardloom-cli/src/sql_local_source_runtime/direct_text.rs)
passes checked text directly to the builder. Doubled quotes need temporary
unescaping. Quoted empty strings and literal `"NULL"` stay distinct from
unquoted nulls in both discovery and replay. Observe all fields and
finish generation and schema validation before exposing any page. The
reader independently checks the actual bound projection and applies final
nullability, output order and adaptive row limits.

Limit this handoff to one operation and up to eight held sources. They
share one sixteenth of the live grant, capped at 128 MiB. Release only
the affected source on invalidation and reclaim all unread pages under
pressure. Sliced arrays continue to own their live memory credit. A
reader that loses the next page resumes at the exact record boundary on
its original held cursor. If a value or the next allocation exceeds its
budget, discard the unfinished page. Retain only preceding complete pages
and validate the rest of the file. Every missing, consumed or mismatched
page requires ordinary decoding. No page transfers across operations.

The [credit test](../../shardloom-vortex/src/local_primitive_relational_source_demand_delimited_tests.rs)
keeps seven complete pages under a 16 MiB grant. The first reader
reads the 208,915 remaining bytes of a 755,333-byte file. The
[oversized text test](../../shardloom-cli/src/public_relational_delimited_demand_tests.rs)
requires the same suffix with one or two workers, checks embedded newlines
and escaped quotes, then checks a fresh read and a malformed hidden field.
The [CSV-only comparison](../benchmarks/native-requests-formats-2026-12-19/csv-handoff/README.md)
checks all 159 frozen requests separately. It records 58 additional
complete handoffs and one partial handoff. Discovery still visits all
fields on both builds. The [subsequent branch comparison](../benchmarks/native-requests-formats-2026-12-19/declared-pages/branches/README.md)
matched all 159 requests on the later integrated control. It records
43 additional complete handoffs and 17 additional partial handoffs.
The full discovery byte count remained unchanged.

The [paired reader results](../benchmarks/native-requests-formats-2026-12-19/shared-inputs/README.md)
include validation, retained row, segment and reader byte counts. Each
profile uses the ordinary execution path. The work on CSV and Avro also
applies to callers that use the same Rust reader through SQL or the CLI.

### Checking declared records on the admitted workers

The discovery cursor is the only authority for complete records, source
offsets, read counts and the optional fingerprint. Keep the profile and
the first page in file order. When the header has a declaration at every
position, subsequent pages have no cross-row type decisions. The same
positional observer can validate a bounded group of complete records
independently. Use the session's ordered range workers, including the
calling lane, under the current CPU limit. Keep temporary records,
validation scratch and projected values under the source's memory grant.

Combine presence and null observations in source order. Publish a page
only after every preceding page succeeded. If retention stops, discard
later speculative pages and keep validating. Preserve the first error,
including when reading a later record fails. A partial schema, compressed
input, row limit, one lane or insufficient headroom keeps the ordinary
cursor. An oversized record must continue at that exact position.
Keep the existing page, generation, cancellation and replay contracts.
The [CSV-only pass](../benchmarks/native-requests-formats-2026-12-19/declared-pages/README.md)
checked the same input bytes, rows and batches. Keep the ordered split.
Every public collection improved, with most of the savings before or
after the engine clock. No TSV timing was taken.

### Validating declared numeric cells

The [delimiter iterator](../../shardloom-cli/src/sql_local_source_runtime/delimited.rs)
compares every byte of an eight-byte word with both structural characters.
It visits the set bits from left to right and checks the remaining bytes
with the existing byte search. Quoting, UTF-8 boundaries, cancellation,
width checks and errors remain with the same record parser.

Once the profile sample is complete, a declared field outside the
requested projection still needs validation and a null observation.
A short digit sequence can prove that a value fits the declared width.
For decimal values, bound both sides of the point, counting leading
zeros. For a 20-digit unsigned integer, compare all digits to the
decimal spelling of the maximum. Accept only short JSON integers
without redundant leading zeros in a list. Every other spelling goes
through the value parser. Return actual values for demanded fields.

The [paired comparison](../benchmarks/native-requests-formats-2026-12-19/declared-pages/cells/README.md)
keeps discovery and data bytes, projections, workers and batches fixed.
It measures the two changes together on the same 159 CSV requests.

### Checking calendar fields during discovery

The [calendar checks](../../shardloom-cli/src/sql_local_source_runtime/delimited_calendar.rs)
apply only when an unrequested declared field needs validation after
sampling. For a four-digit, nonzero year, validate the day against
the engine's month length. For a UTC timestamp also prove the clock
bounds, separators and optional one to six fractional digits. An
unproved spelling always goes through the existing scalar parser,
including offset clocks and malformed tokens. Required values and
the sample still use that parser.

In the [CSV comparison](../benchmarks/native-requests-formats-2026-12-19/reader-validation/calendar/README.md),
all 159 requests preserved their file and batch counts. Work outside
the engine during collection fell by 12.753078 seconds. The complete
workflow fell by 12.576715 seconds despite higher setup and engine
totals. Preserve the small-profile increase. CSV and TSV tests cover
quotes, nulls and both orders of invalid calendar fields across pages.

## Verification

The diagnostic used the original frozen inputs, expected answers and
request order. The public declarations and collection clocks come from
the [ordinary adapters](../../benchmarks/traditional_analytics/query_surface/adapters.py).
The [verification packet](../benchmarks/evidence/native-request-costs-2026-12-17/README.md)
documents scope, attribution and replay limits. Run the offline check from
the repository root.

```sh
python3 -IB docs/benchmarks/evidence/native-request-costs-2026-12-17/verify.py
```

For changes at these owners, use the native feature and the project's
matching Python build. Use the native test environment with PyArrow, setting
`SHARDLOOM_NATIVE_TEST_LIBRARY` and `SHARDLOOM_SURFACE_TEST_BINARY` to
the matching extension and CLI binary.

```sh
cargo test -p shardloom-vortex --lib --features release-user-surfaces direct_vortex_top_k_
cargo test -p shardloom-vortex --lib --features release-user-surfaces delimited_ranges_
cargo test -p shardloom-cli --lib --features release-user-surfaces format_demand_tests::delimited
cargo test -p shardloom-cli --lib --features release-user-surfaces direct_text::projection_tests
cargo test -p shardloom-vortex --lib --features release-user-surfaces avro_ranges_
cargo test -p shardloom-vortex --lib --features release-user-surfaces avro_directory_
cargo test -p shardloom-vortex --lib --features release-user-surfaces direct_vortex_import_
PYTHONPATH=python/src:python/tests SHARDLOOM_REQUIRE_NATIVE_PYTHON=1 python3 -B -m unittest \
  test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_delimited_discovery_reuses_group_inputs_across_public_surfaces \
  test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_direct_vortex_imports_leave_columns_readable_separately_on_all_five_surfaces
cargo test -p shardloom-vortex --lib --profile ci-native --features release-user-surfaces native_relational_matches::coverage_tests
cargo test -p shardloom-vortex --lib --profile ci-native --features release-user-surfaces native_payload::validation_tests
PYTHONPATH=python/src:python/tests SHARDLOOM_REQUIRE_NATIVE_PYTHON=1 python3 -B -m unittest \
  test_native_join_aggregate_binding.NativeJoinAggregateTests.test_both_join_orders_and_pure_aliases_converge_on_shared_execution \
  test_native_join_demand_binding.NativeJoinDemandTests.test_fresh_count_mixed_multiway_and_rich_consumers_match_all_interfaces_and_formats \
  test_native_dataframe_aggregate_binding.DataFrameAggregateBindingTests.test_untyped_or_scoped_reductions_bind_the_whole_stage_once
```

Check nonzero discovery and run the workspace, feature and wheel gates
for changed code. Preserve original failures and complete populations under
the [benchmark policy](../skills/benchmarking.md). A single diagnostic
cannot establish a product speedup, cross-engine standing, repeated-use
performance or remote behavior.
