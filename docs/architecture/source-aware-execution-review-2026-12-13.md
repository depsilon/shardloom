# Source-aware execution review

This is the December 13 follow-up to the [whole-engine review](native-execution-design-review-2026-12-11.md)
and [request audit](native-request-optimization-coverage-2026-12-12.md).
It covers local item 20 under RFC 0044. The [phase plan](phased-execution-plan.md#current-execution)
still owns the queue and CG-1 through CG-23. The controls below record
correctness and actual work. The [integrated comparison](../benchmarks/native-requests-integrated-2026-12-13/README.md)
measures the changes through #1745. It predates the shared join filter in
#1746 and subsequent Arrow IPC intake changes. The [December 14 comparison](../benchmarks/native-requests-source-2026-12-14/README.md)
measures their combined effect with the later changes in the recorded tree.
It distinguishes reader bytes, intake copies, retained rows and engine time.
The [December 15 comparison](../benchmarks/native-requests-scans-2026-12-15/README.md)
covers subsequent changes through ordered partition scans. All 34 prepared
joins kept their result rows while requesting two fewer fact fields apiece.
The later changes to columnar admission and table control records are
outside that measured tree.

The [next combined run](../benchmarks/native-requests-grouping-2026-12-15/README.md)
kept the prepared match count while reducing direct validation by
10,190,970 cells. All 12 same-file two-dimension requests lost a
probe filter. In the two million-row products-first cases the same
4,933 aggregate inputs required 984,805 matches each, up from 9,866.
Parquet also decoded more rows. IPC decoded the same number. Check the
per-chain filter count and matches alongside the source-level count,
which stayed unchanged. The two populations now have separate references.

The [operator comparison](../benchmarks/native-requests-operators-2026-12-15/README.md)
restored the second filter in both join orders on the checked Parquet
and IPC inputs. Across 12 calls, 87,971 matches reached the same 43,980
aggregate inputs. The six prepared Vortex calls kept one filter. Unread
text on that source still requires a proof before skipping earlier matches.
Across the 24 largest same-file calls, identical reported work coincided
with higher total engine time. Use physical work counts to locate repeated
processing and keep the full timing decision separate.

## Where a source fact belongs

A source can prove something about its own data. The bound operator decides
whether that fact applies at its position in the query. Only the owner that
performed the work can report it. For example, an exact row interval on an
input is useful for an outer limit through a rename. It says nothing about
the first three results of an intervening sort.

1. Bind names, types, scopes, effect restrictions and source identities before
   opening an input. A quoted path cannot become a registered table. An unused
   registration cannot change the grammar.
2. Carry the consumer's real fields, predicate, order, positions and validation
   obligations back through the bound plan. A key, hidden payload, late error,
   or required end-of-stream check remains a dependency.
3. Ask the provider for evidence at the selected generation. Exact metadata
   can answer a request. Conservative statistics can exclude work. An
   approximate filter can only exclude a provable miss. A positive still
   needs the native operator.
4. Give the caller and workers the same bound expressions, key equivalence,
   state layout, credit and cancellation rules. Reuse a result only for its
   admitted lifetime. A selected output retains its backing storage until
   its last owner leaves.
5. Check values, schema, nulls, order and diagnostics before inspecting
   work counters. Compare with a case in which the optimization must decline.
   A worker grant, an available kernel or a certificate alone cannot prove
   that a read was skipped.

## What the review changed

| Boundary | Owner and decision | Evidence to check |
| --- | --- | --- |
| SQL and typed declarations | [Declaration](../../shardloom-cli/src/sql_native_relation_declaration.rs) and [dependencies](../../shardloom-cli/src/sql_canonical_dependencies.rs) keep lexical source use and replay requirements together. The ordinary binder accepts literal ranges and series. | Quoted names, self-joins, aliases, retained inputs, signed endpoints, rejected arities and both Python transports in [SQL regression tests](../../python/tests/test_native_sql_regressions_binding.py). |
| Source demand | [One bound traversal](../../shardloom-vortex/src/local_primitive_relational_source_demand.rs) handles static and execution-time roots. Local descriptors combine references. Independent scans keep their own intervals. Caller streams still owe completion. | Three requested rows across nested offsets and renames. Two independent consumers of a 40-row view receive five rows. Explicit retention reads 40 once and reuses the result. Both generated and reopened Vortex inputs exercise the contract. |
| Resident input | [Scan binding](../../shardloom-vortex/src/local_primitive_relational_scan_bind.rs) refreshes a prepared projection when a predicate or projection changes. Holding the input gives no waiver for hidden values. | A nullable key is required for the predicate. Only the payload reaches projection. Two matching rows out of four survive, including a null payload. Reusing the prepared owner restores its memory baseline. |
| Files and compatibility inputs | [Shared source controller](../../shardloom-vortex/src/local_primitive_relational_ranges.rs) gives [ordered readers](../../shardloom-vortex/src/local_primitive_relational_scan_parallel.rs) one grant and teardown policy. Vortex, retained arrays and admitted Parquet ranges supply their own read operations. IPC snapshots enter the shared columnar input owner. | Empty and partial ranges, denied memory, cancellation, retry, aliases and fresh Vortex readback. An IPC stream remains a completion-bearing producer. |
| Joins and grouping | [Join demand](../../shardloom-vortex/src/local_primitive_relational_join_demand.rs) preserves the original order of selected-value checks. Wrapped text and decimal access, actual probe selections, shared match bits and bound aggregate programs survive worker handoff. | Verify direct updates against complete answers. Keep duplicate keys, invalid hidden payloads, key collisions, unmatched rows and impossible grants as separate controls. A positive Bloom test cannot count as a match. |
| Ordering, windows and sets | Preserve stable source positions, reuse compatible window state and retain exact keys. One order does not license reuse for a different frame, direction, peer rule or null policy. | Compare memory and spill results, including evictions, equal keys, distinct nulls and a changed prefix. Count copies, lookups and visits separately. |
| Delivery | One result supplies native batches, consumers and translation sinks under explicit ownership. The [public checks](../../python/tests/test_native_binding.py) also write and reopen real Vortex data. | Close producers before consuming retained values. Check slow consumers, independent errors, and final release. A placeholder artifact proves only the artifact path. Actual Vortex payload checks are separate and do not close CG-3. |

The [SQL binder](../../shardloom-plan/src/sql_binder.rs) borrows the statement
while binding default names. A caller retaining a public logical plan can
request its owned text and ordered source list. Execution needs the resolved
dependencies instead. In a CTE self-join with an expression subquery, the
[inspection counter](../../shardloom-plan/src/sql_binder_tests.rs) went from
12 relation visits to zero for that discarded list. The public plan still
distinguishes a quoted path from an unquoted name and preserves the same
tree, parameters, projection syntax and diagnostics.

The [declaration tests](../../shardloom-cli/src/sql_native_relational_memory_tests.rs)
track three references to two generated inputs. Deriving each source identity
once reduced six derivations to two. Spelling out the default step preserves
identity. Changing the endpoint from exclusive to inclusive changes the
source. All seven rows still appear on each execution. The same declaration
keeps one case-insensitive index of registered names through lowering.

An explicit CTE retention choice or a view of existing fields needs no
reference count for retention. A union already determines how outputs are
named. In that case three reference walks became zero. A simple projection
can still need one walk for output naming. A computed CTE with two consumers
can [share its result](../../shardloom-cli/src/sql_canonical_plan_lowering_tests.rs)
unless the user explicitly asks to inline it.

## Encoded sequence contract

A signed or unsigned arithmetic sequence with a proved integer domain can
answer an additional question. Which contiguous interval, if any, contains
exactly the rows satisfying a predicate? This is an additive experimental
query on the existing encoded value description. It neither introduces a
public plan variant nor changes the selection vector wire format.

Vortex 0.93 supplies the native sequence representation, slice and comparison
kernels. Its constant comparison produces a Boolean buffer proportional to
the logical length. The source-demand binder needs two physical bounds
before allocating any value or mask buffer. Use the core encoded predicate
owner to derive those bounds with checked, widened arithmetic. Keep Vortex
arrays, scan execution, cancellation, memory ownership and certification at
their established boundaries.

- Admit non-null integer sequences, matching field identity and type, checked
  endpoints and exact comparisons. Intersect complete conjunctions. A gap,
  unsupported predicate, unknown validity, invalid arithmetic or incomplete
  binding gives no interval proof. An empty result is distinct from no proof.
- Combine a following offset and count in the coordinate system of matching
  rows. Preserve the original predicate and the limit as validation and order
  boundaries. Never move the request past an earlier limit, sort, computed
  projection, residual, shared definition or external producer.
- Check both directions and every comparison against decoded values. Cover
  non-unit strides, extreme signed inputs, equality misses, overflow,
  disjoint predicates, empty ranges and reuse after cancellation. Require
  exact same results through ordinary SQL and typed input declarations.

## What an ordinary request avoids

For example, this query has 19 matches before applying the offset and count.

```sql
SELECT value FROM range(0, 40) WHERE value > 20 LIMIT 3 OFFSET 2
```

The [sequence implementation](../../shardloom-core/src/encoded_sequence.rs)
proves the half-open interval `[21, 40)`. The source can deliver just
`[23, 26)` to the existing filter. The answer is 23, 24, 25. The
[public tests](../../python/tests/test_native_sql_regressions_binding.py)
check three delivered rows and include a trillion-row logical sequence
whose final two rows are requested. They also check a descending series,
empty selections, non-unit strides, overflow and an earlier limit. A
descending sort over the same 40-row source still needs all 40 inputs.

The [decoded oracle](../../shardloom-core/src/encoded_sequence_tests.rs)
checks the intervals and ordinary selection vectors against element-wise
comparisons. The [source tests](../../shardloom-vortex/src/local_primitive_relational_memory_tests.rs)
also exercise nested limits, shared definitions and completion obligations.

| Case | Observed work | What would make the shortcut unsafe |
| --- | --- | --- |
| Two uses of the same transparent SQL view | Five rows delivered in total for both a generated input and a reopened Vortex file | Explicit materialization requires a single 40-row result and two references to it. |
| Join with two selected text keys out of 64 | Two key hashes in the selected probe | A positive filter can still collide. Exact equality and payload validation remain necessary. |
| Outer join over 4,097 build positions | A shared 520-byte match bitmap, rounded up to whole 64-bit words | Match publication must finish before unmatched rows are emitted. |
| Arrow input with a change of unit | Convert only changed native fields. Both transports reject 1,234 ns as a whole number of microseconds. | Python calendar objects can round or wrap the source value before validation. Zoned, negative, nested, dictionary and null values retain source units. |

Inspect [Arrow input tests](../../python/tests/test_native_arrow_ipc_binding.py)
for IPC file and stream conversion, the process table edge and the native
65,537-row write and reopen. A direct native Arrow table continues to require
an exact declared schema. A declared format alone cannot certify payloads.
The [fanout tests](../../python/tests/test_native_binding.py) reopen Vortex,
Parquet, Arrow IPC, Avro and ORC and compare values. ORC also has an
independent PyArrow read. Unsupported types fail before the producer opens.

Two reporting fixes keep the evidence tied to the operation. The
[relational certificate](../../shardloom-vortex/src/local_primitive_relational_report.rs)
uses versions derived from the [manifest pins](../../shardloom-vortex/build.rs)
for each source adapter, independently of the sink. The
[version 1 plan tests](../../shardloom-plan/src/sql_binder_tests.rs)
require explicit unsupported nodes when the metadata schema cannot represent
a set or window operator. A two-input union has two scans. An unsupported
metadata node does not change executable SQL admission.

SQL admission also owns the diagnostic category. The first integrated check
rejected all 18 unsupported statements in the reference matrix but returned
the wrong code. The canonical binder and specialized syntax now identify
unsupported features when they reject them. Both transports report
`SL_UNSUPPORTED_SQL` for these policies. Bad values and missing columns
retain `SL_INVALID_INPUT`. The public regression tests exercise both outcomes.
No diagnostic depends on matching a fragment of the reason text.

### Sharing a completed join filter

The [join index](../../shardloom-vortex/src/local_primitives/native_relational_index_adaptive.rs)
owns membership for its completed set of non-null keys. For a hashed
set the
[probe scan](../../shardloom-vortex/src/local_primitives/native_relational_probe_filter.rs)
can share the same Bloom bits through an alias or a worker handoff. A definite
miss can exclude a row only for eligible join kinds. A possible match
still needs exact key equality. The join can publish a filter only
after the build finishes. Remapping must preserve the number of keys.

For a hashed set of 128 distinct keys the index reserves 256 bytes. The
[ownership tests](../../shardloom-vortex/src/local_primitives/native_relational_join_identity_tests.rs)
check that asking for a scan filter takes no second reservation, even
when there is no remaining credit. The last consumer releases it. At 127
keys the index declines a lookup filter. A scan that requests one can
still reserve it under the same memory policy. Predicate-only consumers
keep the bounds without requesting a Bloom filter. Scan decisions and
post-validation index probes remain separate observations.

### Sharing consecutive build keys with the scan

For an ordinary inner, left, right or full equijoin on one signed 64-bit
key, the [join](../../shardloom-vortex/src/local_primitives/native_relational_join_integer.rs)
can use positions in its existing index. Both key types must be known.
Once there are at least 128 distinct non-null keys, the index checks
every first occurrence against its actual position in ascending or
descending unit steps. Endpoints alone cannot establish the order.
Duplicates keep their full match lists. NULLs have no matching position.

The scan can use this same interval on inner and right joins. Left and
full joins preserve unmatched probe rows. A remapped key must still
identify the same field and type. An incompatible batch leaves that
mask unapplied. Gaps, inversions and a change to an unsigned probe type
retain ordinary lookup. Conditional and as-of joins keep their existing
admission rules. Hot groups still need their own grant.

A semi or anti join seals a compact set with one representative per
non-null key. Check those representatives in the same index order before
sharing a signed interval. The [membership tests](../../shardloom-vortex/src/local_primitives/native_relational_join_membership_order_tests.rs)
cover late inversions, sparse keys, missing values and integral limits.
Only a semi join can use this interval to exclude source rows. Both
consumers may use it for exact existence, including when emitting probe
positions for a later operator. Keep the compact set for batches with
a different physical key type. They still require exact equality.

In the [128-key control](../../shardloom-vortex/src/local_primitives/native_relational_join_ordinal_tests.rs)
the old build reserved 256 bytes for Bloom bits and 1,024 bytes for
128 position slots on a 64-bit host. The verified interval needs zero
additional bytes for those two buffers. The index and its rows still
occupy memory. The [public tests](../../python/tests/test_native_optimization_activation_binding.py)
check dense and sparse keys separately. An [admitted filter](../../shardloom-core/src/native_join_work.rs)
can use zero Bloom bytes and perform zero post-scan hash probes.

### Proving consecutive join rows before building hash buckets

A complete dimension with one signed 64-bit key may already use its
physical row number as the exact match position. The December 15
comparison includes a sorted 500,000-row dimension in the five-million-row
join. Its measured engine times cover the entire query. They do not
isolate the cost of indexing.

The [build owner](../../shardloom-vortex/src/local_primitives/native_relational_join.rs)
checks the actual bound integers across batches in either direction.
Every value must occupy its own consecutive position. A hole, NULL,
duplicate, type change or inversion ends the proof. Feed all retained
rows to the original hash index in encounter order, then append each later
batch once. Do not read the source again. The same index can still
prove consecutive first occurrences, preserve duplicate lists and prepare
hot groups at seal.

With a complete sequence and a compatible probe type at seal, the
[original interval](../../shardloom-vortex/src/local_primitives/native_relational_index_adaptive.rs)
serves the source filter and the exact join. Each entry names the same
physical row. No hash buckets, per-key entries or duplicate lists are
needed. If a subsequent batch changes numeric representation, use the
same exact numeric conversion and comparison as the original key
owner. Values outside the signed range and fractional values must never
round into a match. Keep the build payload, required validation and outer-match
tracking with their existing owners. The [ordered build tests](../../shardloom-vortex/src/local_primitives/native_relational_join_ordinal_tests.rs)
compare with a nested loop, including unmatched and repeated keys.
The [grouped test](../../shardloom-vortex/src/local_primitive_relational_join_selected_tests.rs)
checks that 2,048 build rows avoid hashing on both executions while
all 8,192 matches and 16,384 logical validation obligations remain.
These are work counts.

### Keeping candidate coordinates through an ON predicate

A negative source filter can rule a row out. A surviving probe still
needs an exact key comparison and any remaining `ON` expression before
it can mark a matched row. Both the resident index and the ordered
run owner now pass the same [candidate batch](../../shardloom-vortex/src/local_primitives/native_relational_join_condition.rs)
to the native predicate evaluator. It receives only the fields bound
by the condition. A right-only test needs no repeated left indices.

A run of source positions is an interval. Gaps retain their original
16-bit or machine-width coordinates until a consumer actually requests
a gather. [Stored runs](../../shardloom-vortex/src/local_primitives/native_relational_join_lookup.rs)
pack exact matches across blocks and keep global match positions only
for right or full outer delivery. An accepted local position still maps
back to its own build row, including repeated keys and hash collisions.

Semi and anti joins evaluate the entire current expression batch before
stopping on a match. This keeps a late invalid cast observable and leaves
later candidate batches untouched. A NULL condition never matches.
The [native checks](../../shardloom-vortex/src/local_primitives/native_relational_join_condition_tests.rs)
cover that boundary and an alternating predicate under a small grant.
The [public checks](../../python/tests/native_join_selection_cases.py)
compare results, schema and source field demand through five interfaces
on Vortex, Arrow IPC and Parquet.

### Keeping exact matches through grouping

A unique inner join can feed the ordinary aggregate directly. The
[match frame](../../shardloom-vortex/src/local_primitives/native_relational_match_frame.rs)
borrows probe and build positions for the life of the callback. If the
next join selects a consecutive part of the frame, each original source
still supplies a slice. A gap, duplicate or reversal requires credited
positions for the affected earlier sources. The new build positions
stay borrowed. An empty match still observes cancellation.

The [match consumer](../../shardloom-vortex/src/local_primitives/native_relational_matches.rs)
keeps fields in validation order. It can prove the same position bounds
once for adjacent fields of the same source and extent. Integer storage,
Boolean masks and checked text views can use that proof. Raw offsets,
dictionary references, nested children and strict floats still require
their selected values to pass. The coverage count in the join certificate
includes every field whose obligation was discharged.

A grouping key can already be in match order or still refer to a source
segment. The [key view](../../shardloom-vortex/src/local_primitives/native_relational_key_view.rs)
resolves the ordinal once for that access. This lets the same batch
cache serve one or two keys from either side, including dictionaries
whose codebooks differ across chunks. Initial sampling determines
whether to keep the table. Only exact comparison can publish a group.
When two keys pick the same slot, the [inline cache](../../shardloom-vortex/src/local_primitives/native_relational_key_cache_inline.rs)
checks the adjacent slot against both complete identities. A third
conflicting key goes to the ordinary index and may replace the neighbor
after comparison. The fixed allocation and batch lifetime stay unchanged.
Long values still require the ordinary index.

The [prepared join checks](../../shardloom-vortex/src/local_primitive_relational_join_selected_tests.rs)
compare all counts, sums, averages and extrema over 6,828 matches. The
previous implementation performed 6,828 exact group lookups. The new
test requires more than two thirds of those requests to reuse an exact
group and keeps the long values on ordinary lookup. It covers one
dimension chunk and a dimension split across chunks.

A held file can also omit unobserved Date32, timestamp and duration
fields after confirming the original name, declared type, metadata and
storage. Every tick in the admitted native width is valid. The
[temporal tests](../../shardloom-vortex/src/local_primitive_relational_source_demand_join_temporal_tests.rs)
keep requested aliases, Date64 whole days and time-of-day range checks
on the matched rows. The [public control](../../python/tests/test_native_join_aggregate_binding.py)
executes a 4,097-row request through all five interfaces on Parquet,
Arrow IPC and Vortex, checking the file projection and complete typed
answer. Work counts have a separate scope from the December 14 timings.

### Carrying source demand through a membership marker

A parent can ask for a group and a measure after filtering on `IN` or
`NOT IN`. An intervening projection may name every input column. The
[bound membership operator](../../shardloom-vortex/src/local_primitive_relational_subquery_bind.rs)
separates what the parent needs, what the keys and guard need and
what must still be checked before publishing each Boolean marker.

A held source can omit an unused outer field only under the
[same proof as a join](../../shardloom-vortex/src/local_primitive_relational_held_demand.rs).
The proof follows actual column references through aliases. A file
fact belongs to its generation, name and complete logical type. A
declared text type alone cannot discharge UTF-8 validation. Preserve
the original field order through narrowing, even when the physical
reader returns the remaining fields in another order.

[Boolean output](../../shardloom-vortex/src/local_primitive_boolean_output.rs)
reserves native values and validity once per batch. The predicate writes
each answer at its outer row. A skipped `EXISTS` starts false. A skipped
`IN`, `NOT IN` or quantified predicate starts unknown. A later write
replaces both bits. The same buffers serve resident, correlated and
ordered probes. Scalar subqueries keep their typed value owner.

The grouped exclusion test uses 4,099 rows, 38 outer fields and a
signed build with duplicates and gaps. It checks the four input fields
left after narrowing, the exact lookup on every row, the two hidden
fields that still require checks, the packed marker size and the final
group answers. Separate tests cover sparsely visited rows, overwritten
positions, empty batches and refusal of a second buffer allocation.

At [marker output](../../shardloom-vortex/src/local_primitives/native_relational_subquery.rs),
check the remaining hidden values on every outer row before the next
filter. The existing selected-value validator checks them without
constructing columns for the parent. A false guard can suppress a
predicate evaluation. It cannot hide an invalid outer value that
observation of the original record would have rejected. Keep the inner
held input, scalar and quantified relations, dynamic discovery,
parameterized evaluation and mixed ownership under their existing rules.

The [controls](../../shardloom-vortex/src/local_primitive_relational_subquery_demand_tests.rs)
include a 38-column Vortex input, nullable keys, duplicate matches,
a gap between present integers, swapped aliases, inactive guards,
late nonfinite values, spill, cancellation, pressure and reuse.

### Keeping membership as probe positions

For a left semi or anti equijoin, the completed native membership set
answers one question per probe. A key found twice still selects the
probe once. A null probe finds no witness. The
[ordinary join loop](../../shardloom-vortex/src/local_primitives/native_relational_join.rs)
can send these positions to the [grouped consumer](../../shardloom-vortex/src/local_primitive_relational_join_aggregate.rs)
without writing a joined batch. The same loop handles unique inner
matches. A membership stage contributes no addressable dimension row.
Later gathers preserve that absence, including through mixed chains.

A positive runtime filter cannot discard an anti result. An earlier join
still validates its declared output before the next match can reject it.
The [admission rules](native-join-aggregate-2026-11-16.md#membership-as-a-source-of-probe-positions)
preserve the existing treatment of outer joins, duplicate inner keys,
residual conditions and null-aware subqueries.

The [native controls](../../shardloom-vortex/src/local_primitive_relational_join_membership_aggregate_tests.rs)
use duplicate witnesses, both join orders and three batch sizes. Across
18 cases the original wrote 90 intermediate rows and 210 cells. The
position consumer writes none. These counts measure intermediate copies.
Stage-level row counts can differ when a filter moves. The
[public checks](../../python/tests/native_join_selection_cases.py)
verify the final contributions and work certificate on five interfaces.
The December 15 benchmark predates this change.

### Checking fields before moving a later join filter

An ordinary two-join request could drop a row before the first join
reported its invalid value. The same request with a grouped result
reported the error. Both consumers now use the [same field checks](../../shardloom-vortex/src/local_primitive_relational_join_probe.rs)
before forwarding a later filter. The earlier join still owns its key
preparation, residual condition and every declared value, including
fields used only for validation. Resolve aliases against visible outputs
only after proving those obligations safe.

[Regression controls](../../shardloom-vortex/src/local_primitive_relational_source_facts_native_tests.rs)
cover invalid probe and build text, a discarded key, an empty later
dimension, division by zero in four join kinds and both floating widths.
A finite held column still permits the filter when the exact generation
and footer prove its domain. Unproved fields retain earlier validation.
The [two-join control](../../shardloom-vortex/src/local_primitive_relational_join_aggregate_tests.rs)
also distinguishes an invalid row matched by the first join from a row
the first join itself legitimately rejected, with and without duplicates.
These checks postdate the December 15 comparison.

### Completing grouped outer joins

The December 15 large right and full joins both produced intermediate
records before grouping. A final equijoin with a unique build can lend
its probe positions to the same grouping owner as an inner join. Preserve
the join's original build index and its accepted-match bitmap. A missing
build value is an explicit null position, even for a nonnullable source.
Keep any unmatched build tail with the join's existing finish operation
and run the same bound column projections on those rows before grouping.

Only a terminal outer join can lend these positions. An earlier outer
join, a residual condition, a duplicate build or a physical decline keeps
the ordinary join's multiplicity, ordered validation and null extension.
No earlier filter can remove a preserved row. Vortex 0.93.0 owns selected
arrays and nullable indices. The Vortex-first decision is
`implement_shardloom_kernel` for the connection between existing match
evidence and grouped state. A Vortex take alone cannot represent the
unmatched build tail. Keep the same execution and native I/O certificates.

The [independent row calculation](../../shardloom-vortex/src/local_primitive_relational_join_outer_aggregate_tests.rs)
agrees for left, right and full joins across seven input pairs, two
projection plans and three batch sizes. Before this change all 42
original cases built payload rows. The same cases now send each eligible
probe result directly to grouping. The payload counters account for
every remaining row, including build-only rows and duplicate matches.
Additional checks cover a prior outer join, a preceding inner join, a
missing build payload, rejected nonfinite values, cancellation and retry.
The [public controls](../../python/tests/native_join_selection_cases.py)
exercise the same grouping over IPC, Parquet, Vortex and mixed inputs.
These are work and result checks. The December 15 timing predates them.

### Validating hidden fields on their own file

The earlier 489-request record for revision `70e1d4f32` shows why
field demand matters. Request 791 selected 13 fact fields, including
a decimal amount, and three dimension fields. Its direct aggregate
covered 68,615,918 field validations over 4,901,137 matches. A
validation count represents covered obligations. It does not count
physical reads.

[Join demand](../../shardloom-vortex/src/local_primitive_relational_join_demand.rs)
and [partitioned reads](../../shardloom-vortex/src/local_primitive_relational_provider_partitions.rs)
now share [validation of held files](../../shardloom-vortex/src/local_primitive_relational_source_facts.rs)
for decimal and floating payload evidence. A decimal requires the
original field identity, precision, scale, nullability and consistent
statistics on that file. For a populated domain, both exact signed
bounds must fit the declared precision in the original scale.
Contradictions, missing bounds, a nullable parent or an unsupported
type preserve the ordinary validation. An empty or proven all-NULL
domain needs no extrema. Only the existing finite float checks can
admit float predicate conversion or certify the corresponding join
filter.

[Join controls](../../shardloom-vortex/src/local_primitive_relational_source_demand_join_lifecycle_tests.rs)
hold the three matches and all four aggregate outputs fixed while
changing each file's evidence independently. With both proofs, the
scans project two fact columns and one build column. Each missing
proof keeps that file's hidden field. An out-of-range coefficient on
either side still fails, and the prepared owner releases its credit.

[Partition controls](../../shardloom-vortex/src/local_primitive_relational_source_facts_native_tests.rs)
cover two files and a bad value in the later file. A count can use
only the footers when each decimal field is proven. A UTF-8 type
alone cannot establish payload validity. The count, a numeric sum
and an ordered prefix must all preserve the earlier text failure.
Bounded scans and resident projections report the same Vortex cause
and explicit no-fallback status.

The [same rule](../../shardloom-vortex/src/local_primitives/native_relational_probe_filter.rs)
separates byte-wise key comparisons from payload validity. A later
inner join with no build rows used to reduce the final count to zero
even when a match from the first join had invalid text. The
[direct aggregate](../../shardloom-vortex/src/local_primitive_relational_join_aggregate.rs)
keeps that validation ahead of the filter. The test covers invalid
fact and build text with selective, disjoint and empty later builds.

A streamed build already validates each complete batch when it detaches.
For other [resident build columns](../../shardloom-vortex/src/local_primitives/native_relational_match_source.rs),
the same match owner can establish UTF-8 validity once, across all its
segments. A failed proof leaves the original selection in charge of
errors. The [dictionary control](../../shardloom-vortex/src/local_primitives/native_relational_matches.rs)
leaves a bad entry unobserved until a match selects it. Deferred columns
and unread fact fields cannot borrow a build proof.

The [public controls](../../python/tests/native_join_selection_cases.py)
check both join orders. An unproved fact field allows the first filter.
Selecting only the required numeric fields before the join allows both
filters. A computed predicate that could fail before either join allows
neither. Arrow IPC, Parquet and Vortex return the same groups.

An empty or all-NULL build can also bypass a probe key that the join
would have checked even if its output omits the key. The same coverage
test now includes earlier probe keys before moving another filter. The
[scan](../../shardloom-vortex/src/local_primitive_relational_scan.rs)
can skip the probe for an empty build only if the key type proves the required
validation. Invalid text remains observable with inner, left semi and
right joins.

The [source walk](../../shardloom-vortex/src/local_primitive_relational_source_path.rs)
retains the bound batch index through direct aliases and safe predicates.
Only the matching private reader can supply its checked text boundary.
Its own projection, row selection and schema checks still apply. Neither
an external producer nor an unread Vortex field acquires that guarantee.
This keeps the second filter when a required text grouping field comes
from the fact table. The control checks one match at each join for every
surviving aggregate input, in both orders. Corrupting the final selected
text in either local format still fails with no fallback.

### Keeping only the positions each exact index needs

The five-million-row [grouped counts](https://github.com/depsilon/shardloom/pull/1778)
at positions 742 and 750 return 31 ranked rows. The Parquet request built
3,161,324 distinct groups. Each group requires an exact key and a count.
The size of the output does not bound the size of this state.

The [shared row index](../../shardloom-vortex/src/local_primitives/native_relational_index.rs)
keeps one probe and collision rule. Its [directory](../../shardloom-vortex/src/local_primitives/native_relational_index_storage.rs)
addresses entries. The load limit bounds those positions even when a
join retains a large source row number. A zero bucket is empty. A stored
position plus one must fit before the row can be published. Growth charges
both directories during the rebuild and retains the old one on failure.

A [row set](../../shardloom-vortex/src/local_primitives/native_relational_set.rs)
assigns dense ordinals in insertion order. It verifies that a new ordinal
equals its entry position before committing the selected coordinate.
This permits storage of the full hash alone. The native batch still owns
the complete key for equality. Join owners that retain duplicate chains
keep their original first rows and links.

At 32,768 distinct set entries, the [reservation test](../../shardloom-vortex/src/local_primitives/native_relational_index_storage_tests.rs)
accounts for 262,144 hash bytes, 131,072 bucket bytes and 65,543 control
bytes. The previous layout required 1,376,263 bytes on a 64-bit host.
This excludes the source columns and aggregate state. The [grouped query](../../shardloom-vortex/src/local_primitive_relational_aggregate_tests.rs)
crosses the next width boundary, checks every nullable count in first-seen
order and checks the 31 winners under a total ordering. These checks
establish memory use and correctness. The last timing pass predates them.

### Carrying a bounded order into completed groups

For an ordered range, the [binder](../../shardloom-vortex/src/local_primitive_relational_transform_bind.rs)
can resolve each key through column projections to a slot in the grouped
result. Only integer keys and exact counts qualify. Every input and merge
finishes first. A predicate, computed projection, grouping set or missing
null placement on a nullable key prevents this reduction. A sum, decimal
conversion or unchecked text value can fail in a losing group. All such
finalizers and the spill owner keep their original output.

The [completed groups](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_prefix.rs)
borrow their original keys and count columns. They use the ordinary order
comparison and bounded selector for at most 16,384 positions and at most
one quarter of the population. The offset counts toward both limits.
Original group ordinals break ties. The [result buffers](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_output.rs)
receive the survivors in encounter order. Sort still owns final ordering
and the range still owns offset and limit. An unavailable grant for keys,
heap or positions leaves the groups intact for ordinary publication.

The Vortex-first decision is `implement_shardloom_kernel` for the binding
between existing ShardLoom state and its order selector. Vortex 0.93.0
owns native key arrays, validity, slicing and gathers.

The [batch controls](../../shardloom-vortex/src/local_primitive_relational_group_order_tests.rs)
consume nine chunks and all 12,297 input rows. The ordinary grouped
operator previously published all 4,099 counts to Sort. It now publishes
31, 30 or 16 according to each range. Nullable compound keys and three
counts agree with the complete stable order and the existing Vortex
file kernel. A [larger control](../../shardloom-vortex/src/local_primitive_relational_aggregate_tests.rs)
publishes 31 counts from 32,769 groups. These are work counts from
correctness tests. The December 15 timing pass predates this change.

### Checking numeric window output as each result is written

A window can finish five million frames and pass only 31 winners to
the final sort. Reading all five million completed results again to
prove that the other rows can be published is a separate cost.

All resident rank, fraction and optional floating values pass through
the same result writer. Keep the count of occupied slots outside the
representable rank range or with a nonfinite value. An ordinary finite
write needs no prior result read while the count is zero. Update the
count on replacement, including replacement by a null. Keep the current
output conversion and error order when the count is nonzero or the type
is unproved. Never raise a late conversion error in partition order.

This changes only how the bounded selector obtains its proof. Every
frame still observes the full population. Ordinary publication, spill,
the final ordering and the no-fallback contract remain unchanged.

### Retaining bounded numeric window results during evaluation

A final order by a rolling sum cannot drop a partition because its rows
occur late in the file. Any completed value may win. The frame cursor
still advances over every row and reports its original errors.

When one numeric result is written once per row, give the existing
order selector the original row ordinal and a reusable value slot. Bind
the same validated input columns, direction, NULL policy and source
tie breaker as the complete selection. The first K positions fill the
heap. K includes the outer offset. Reuse one candidate slot for further
comparisons. If the first key is the completed numeric value, compare it
with the worst retained value before storing it. Only a strictly worse
value can bypass the write. Ties still need the original ordering,
including any carried keys. With ascending row numbers and K of 19,
the 523-row control can skip 504 writes. Reversing the direction makes
every later row a winner, so it must skip none.

Validate losing conversions as well as winners. Preserve the first
invalid source coordinate through the rest of evaluation so an earlier
frame failure keeps priority. Deliver survivors in source order using
separate source and value positions. The public sort and range still own
final order and pagination. Multiple results, selection-valued outputs,
unproved domains and refused optional reservations keep the ordinary
result buffers. Count the heap, both publication maps, the order keys
and the minimum vector capacity against the value storage saved.

The [range tests](../../shardloom-vortex/src/local_primitive_relational_window_prefix_tests.rs)
evaluate all 523 rows and compare the selected range with a complete
sort. An offset of seven and a count of twelve require twenty value
slots. A split delivery test cancels after one batch and retries with
the same memory grant. These counts describe result storage. The
partition input remains resident.

The Vortex-first decision is `implement_shardloom_kernel` for retention
in the existing order selector. Native arrays, masks and gathering
remain with the original window input and output owners.

### Sharing a bounded frame across workers

A single validated resident window can lend the ordered positions, bound
program and immutable input batches to the shared range controller. Split
only between whole partitions. Each worker runs the existing frame cursor
and retains its own bounded winners. A row rejected within a range already
has a full prefix of rows ahead of it in the global order. Merge the
survivors with that same comparison, including the original row on ties.
Also merge the earliest deferred error and require complete row coverage.

Admit only one bounded positional integer SUM or AVG with validated keys,
an existing result heap and enough credit for the additional frame and
heap storage. One worker, a single partition, a short input or insufficient
headroom keeps the original traversal. No scheduler runs in the file
adapter. The caller counts toward the same grant and all work drains
before the owning window publishes a batch.

For a single bounded integer SUM or AVG in a fixed preceding ROWS frame,
a [source-order proof](../../shardloom-vortex/src/local_primitives/native_relational_window_rolling.rs)
can avoid the full permutation and partition-boundary search. Prove every
ordering page and seam first. Require a small complete signed key range,
a direct signed measure and enough credit for the ring at every key.
Store NULLs as positions. Add and remove with the original exact total,
then offer each completed value to the same writer at its source ordinal.
No other input can observe partial work if a later page fails validation.

The existing range controller owns disjoint key intervals. Each worker
inspects partition keys and consumes only its own values. One worker
traverses the source once and two workers inspect at most two copies of
each key. Larger grants keep the ordinary scatter. Compare both worker
counts with a narrow-key control, check extreme values and NULL frames
across pages, and require the original traversal for a final inversion.

### Sharing bounded output with completed windows

In the December 15 large rolling sum, the outer ordering received all
five million rows for a limit of 31. The window must evaluate all five
million frames. It need not build five million output rows to find the
same 31 winners.

[Completed ordering](../../shardloom-vortex/src/local_primitives/native_relational_order_completed.rs)
provides the bound, selector, comparison policy, memory admission and
source order tie break for both producers. Only direct column projections
can carry the bound. A [window](../../shardloom-vortex/src/local_primitives/native_relational_window_prefix.rs)
borrows validated integer input keys and completed numeric results once
all partitions have finished. It checks every result domain first. Unsupported conversions,
nonfinite values, deferred payloads, nested or selected sources and
unproved key domains require ordinary publication. Spill keeps its
existing ownership. Preserve final ordering, offsets and release through
the normal range and ordered result builders.

Vortex 0.93.0 owns arrays, validity and the final gathers. A take cannot
determine the visible subset of completed frame or group state. The
Vortex-first decision is `implement_shardloom_kernel` in the shared
native ordering owner. Admission, source evidence and public requests
are unchanged.

[Rolling sum controls](../../shardloom-vortex/src/local_primitive_relational_window_frame_tests.rs)
still compute 8,197 frames, including all departures and nulls. The
outer sort now receives 31 rows instead of 8,197. Both entry points
return the same ordered result. [Additional controls](../../shardloom-vortex/src/local_primitive_relational_window_prefix_tests.rs)
compare the selected rows with a complete stable order for multiple
functions, aliases, signed values, nullable keys, ties and offset.
These controls measure work. The timing pass predates this change.

### Merging completed counts as weights

The same Parquet request at position 742 produced 3,934,515 groups
across two partial owners. The first owner became the target. The
second contributed 1,962,621 groups. Until this change, each of those
groups required expansion into a general reduction record even though
the count was its only value.

The [range merge](../../shardloom-vortex/src/local_primitives/native_relational_aggregate.rs)
still checks that both owners share the same bound program. It interns
the exact keys and reserves the destination before reading the mapped
counts. A single COUNT now lends one weight per ordinal to the
[same checked update](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_count_weights.rs)
as a reduced input batch. The input has already accounted for filters
and nulls. A zero weight retains its group. No input contribution is
reported twice. Mixed measures retain their original per-group order
and COUNT DISTINCT still unions exact values.

The [merge tests](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_count_weights_tests.rs)
check every group against an independent reference across ordinary,
typed and promoted state. They include overflow, cancellation at a block
boundary and borrowed updates with all spare credit held. A
[public control](../../python/tests/test_native_grouped_state_binding.py)
checks the 31 winners on all five interfaces for Parquet, IPC and Vortex
and requires actual Parquet worker-state merging. The historical counts
identify the work affected. They do not measure the new runtime.

### Sharing exact integer membership

For one signed 64-bit key, a completed, uncorrelated `IN` or `NOT IN`
can use the [same directory](../../shardloom-vortex/src/local_primitives/native_relational_index_integer.rs)
as a join. The directory maps each present value to the exact entry
in the existing index. A missing slot between two keys is a miss.
The presence of a null on the right turns a miss into UNKNOWN. A null
probe is UNKNOWN against a nonempty relation, including a relation with
only nulls. An empty relation keeps the ordinary empty-set result.

[Batch evaluation](../../shardloom-vortex/src/local_primitives/native_relational_subquery_ready.rs)
waits for the first selected outer batch. It borrows a checked signed
key once per batch. Admission examines every distinct build representative.
The existing density, memory and cancellation checks still apply. Sparse
ranges, cross-width keys, correlations, tuple comparisons and ordered
runs keep their current exact comparisons. Parameterized execution
never constructs a directory for a single outer row.

The [prepared-query tests](../../shardloom-vortex/src/local_primitive_relational_subquery_integer_tests.rs)
compare integer widths, duplicates, holes, extreme values, guards,
cancellation and spill. Count hash probes separately from the work
needed to build the index.

### Reusing exact join coordinates

An [index probe](../../shardloom-vortex/src/local_primitives/native_relational_index.rs)
can return the first vacant bucket to its exclusive insertion owner.
A bucket survives growth of the entry vector. Rebuilding the directory
changes the mask, so the insertion locates a new vacancy after growth.
The preparation callback still has to succeed before the position can
be published. [Collision controls](../../shardloom-vortex/src/local_primitives/native_relational_index_metadata_tests.rs)
exercise wraparound, equality order, a failed admission and retry.
In the scalar collision case the earlier lookup walked eight slots again
to find the vacancy. The same test now requires zero repeated reads.
The control-byte case checks the same invariant.

The [retained table](../../shardloom-vortex/src/local_primitives/native_relational_batch.rs)
and the [matched key view](../../shardloom-vortex/src/local_primitives/native_relational_key_view.rs)
share one rule for regularly spaced segments. Each admitted segment
must begin at its ordinal times the width. A shorter last segment is
valid. Appending after it, an empty interior, an irregular start or
a multiplication overflow invalidates that calculation. A direct
lookup still checks the final position against the actual segment.
Other layouts keep the ordered search. The
[control with two rows per dimension chunk](../../shardloom-vortex/src/local_primitive_relational_join_selected_tests.rs)
previously required 11,009 binary searches for matched keys. It now
requires zero while preserving all match coordinates and group values.
These are work counts from correctness checks. They carry no timing claim.

### Looking up irregular segment boundaries

For an uneven run of batches the same
[position owner](../../shardloom-vortex/src/local_primitives/native_relational_segment_positions.rs)
narrows the ordered search to the starts that can affect the answer.
It records the first segment starting at or after each of up to fifteen
evenly spaced boundaries. Doubling the spacing preserves every second
boundary. A row can belong to a long segment that starts before the
narrowed interval, including when the interval contains no starts.
Equal starts from empty chunks keep their original order.

The boundaries cost 32 inline bytes per retained table or segmented key.
Owners with up to 16 segments or more than 65,536 use their full slice
for an irregular search. Regular owners keep the direct coordinate check.
A [reference walk](../../shardloom-vortex/src/local_primitives/native_relational_segment_position_tests.rs)
checked all 53,749 positions across 611 unequal segments. It compared
374,740 starts with the boundaries and 591,239 across the full slice.
These are comparisons on a synthetic fixture. The frozen runs through
`b11de4c1d` exclude this experiment.

### Resolving a group in an irregular table

Keep the same position owner and its 32 inline bytes. When two exact
cuts bracket many starts, try the row's proportional position inside
the interval. Check actual starts on either side before narrowing the
remaining search. A prediction never supplies a row. Short intervals,
the unbounded tail and arithmetic overflow keep the ordinary search.
Compare every result with the full ordered slice, including repeated
starts and severely skewed segment sizes.

During a [row index](../../shardloom-vortex/src/local_primitives/native_relational_index.rs)
resize, entries have already passed exact equality. The replacement
must still install them in insertion order. Use its existing eight-byte
control groups to locate the first empty slot even across wraparound.
No equality call, extra directory or read of the wide slot is needed
to locate that empty position. Without admitted controls inspect the
slots directly. Keep the old directory charged until replacement,
check cancellation within long clusters and across the rebuild, and
check again before publishing. Only full key comparisons establish
membership on an ordinary lookup.

These are post-comparison candidates. The checks count visited starts,
control groups and slot reads without timing the tests.

### Reusing validation for a hidden build field

A join can select the same dimension row in many match
batches. When a deferred text field is needed only for validation, the
[bound column](../../shardloom-vortex/src/local_primitives/native_relational_match_source.rs)
can keep one bit for each build row. The bit applies to that field in
that execution and is set only after successful selected-value validation.
It never supplies a key, measure, probe value or output buffer.

Every batch still checks its full source extent and coordinates. Only
a suffix of previously validated rows can be removed. For a chunked
Vortex build with at least one word of positions left to check, the
[checked selection](../../shardloom-vortex/src/local_primitives/native_relational_indices.rs)
can mask already verified rows inside the prefix. It shares the
original index buffer and charges a fresh validity bitmap. Vortex
groups the valid positions by chunk and restores their original output
coordinates. A new error keeps its place in the validator's input.

Only a hidden build field can use this mask. Keys, output columns
and other inputs retain their own obligations.
A dropped column releases its
[charged bitmap](../../shardloom-vortex/src/local_primitives/native_row_coverage.rs).
A 500,000-row build needs 62,504 bytes per admitted field for coverage.
If the current frame cannot afford an additional mask, it checks the
ordinary prefix. If the column cannot afford coverage, it checks each
complete gather.

The [coverage controls](../../shardloom-vortex/src/local_primitives/native_relational_match_coverage_tests.rs)
start with 257 matched positions. Eight already proven positions form
a suffix and 246 more stay in place as holes. Three positions still
require values. Separate checks cover all three index widths, the same
backing pointer, a malformed value behind earlier hits, independent
executions and an exhausted grant.

The [prepared join control](../../shardloom-vortex/src/local_primitive_relational_join_selected_tests.rs)
checks 8,192 matches and accounts for all 16,384 logical cells. At least
6,144 repeated text positions avoid a physical gather on each of two
independent executions. The [selection checks](../../shardloom-vortex/src/local_primitives/native_relational_match_coverage_tests.rs)
cover reordered positions, chunk boundaries, a later UTF-8 failure and
a sparse build under pressure. These are correctness checks. The saved
December 15 comparison predates this change.

### Checks on repeated hidden token runs

A hidden build label can recur across many join frames. A probe
column has a different owner per batch. Only the immutable build
column can retain evidence across its selections.

After a successful frame, a broad checked selection can bind a
[token directory](../../shardloom-vortex/src/local_primitives/native_relational_match_onpair.rs)
under the column's memory grant. It borrows resident row offsets
and dictionary bytes from Vortex. Each supported slice keeps
its own validated dictionary offsets and bounded interval of
16-bit token codes. Vortex's unpatched block iterator reads
packed codes. No row is covered by preparing that metadata.

For each position the existing mask builder first checks the
column's coverage. An uncovered position can also pass when its
exact token run contains complete UTF-8 tokens adding up to the
declared byte count. A split character, corrupt value or unsupported
child still reaches the native selected validator at its original
ordinal. Only a successful frame earns new coverage. The
[controls](../../shardloom-vortex/src/local_primitives/native_relational_match_onpair_tests.rs)
include empty and sliced children, a mixed FSST segment, an invalid
unused token, the first visible error, duplicate coordinates, grant
refusal, cancellation and a second independent source.

### Outer joins with missing build positions

The [physical encoding inventory](../../shardloom-vortex/examples/physical_encoding_inventory.rs)
in summary mode inspected the prepared and direct scale entity files
separately. For `entity_label`, both have 62 payload segment references
covering 2,559,856 referenced bytes, with OnPair, FSST, constant,
primitive and bit-packed encodings. Their zone references differ,
38,732 bytes for prepared and 26,288 for direct. Treat the files as
distinct. The [comparison](../benchmarks/native-requests-formats-2026-12-19/first-use/nullable-matches/README.md)
checks each against the same input on its parent.

The hidden build validator previously declined coverage if any position
had no match. The [checked indices](../../shardloom-vortex/src/local_primitives/native_relational_indices.rs)
now expose only present source coordinates to the field's proof.
Absent slots stay at their original ordinals. The suffix scan passes
over them without counting a hit. For the remaining prefix, only the
first unresolved value triggers a mask reservation. Pressure still
allows ordinary validation. An entirely absent selection cannot open
coverage or mark the row encoded by its placeholder.

The [mixed-encoding test](../../shardloom-vortex/src/local_primitives/native_relational_match_onpair_tests.rs)
shows 130 present values in 137 slots passing without another gather.
An unproved FSST position at offset 125 keeps a prefix of 126 slots,
including 119 masked values. Another execution or a probe cannot
inherit the result. The [width checks](../../shardloom-vortex/src/local_primitives/native_relational_match_coverage_tests.rs)
exercise all three index widths, bit boundaries, missing slots and
the credit returned to the caller. The original selected validator
owns first errors, cancellation and all remaining value checks.

### Applying field demand to Arrow IPC files

The [#1737 comparison](../benchmarks/native-requests-2026-12-13/README.md)
included 159 Arrow IPC requests. Their source reports counted
59,179,504,208 data bytes. Each request selected one to eight fields across
its sources. The projection reached the decoder, but each record batch
arrived there with its entire body. Narrow projection could still exceed
the memory grant because of a large unused field.

The [universal I/O envelope](../rfcs/0031-universal-native-io-envelope.md)
and [IPC ownership rules](native-adaptive-execution-2026-11-01.md#ipc-ownership-continuation)
apply at this boundary. Vortex 0.93 offers positioned reads, its own IPC
messages and Arrow array conversion. Apache Arrow IPC block framing,
dictionary generations, compression and projected field traversal belong to
the [pinned Arrow IPC provider](../../vendor/arrow-ipc/README.shardloom.md).
Keep the same source identity, byte accounting, cancellation and pool in
[the demanded reader](../../shardloom-vortex/src/universal_format_io/demanded/ipc.rs).
Only the file adapter supplies ranges. The shared decoder validates the
whole message directory, including skipped buffer extents, before asking
for selected buffers. Each request must return exactly the admitted bytes.
All selected values still use the same array, codec and ownership checks.

A file with a complete projection can keep its contiguous read. Streams
still consume complete messages and dictionary updates remain ordered.
Projection can reduce body bytes for a seekable file. It cannot shrink a
record batch's physical row count or turn a sliced result into an adaptive
decode. No SQL special case, external execution, additional scheduler or
alternate native conversion is involved. Check the actual read ranges,
complete values and final release separately. A change in read volume
alone establishes no timing result.

In the [public projection check](../../python/tests/native_optimization_breadth_cases.py),
six rows span two uncompressed batches. The query needs an identifier and
a hidden filter field on opposite sides of a large text column. All five
interfaces kept the same two rows, including a null identifier. The source
reported 393,920 data bytes in two requests before the change and 658
bytes in eight requests after it. Each read 304 metadata bytes separately
and decoded six rows. Asking for all fields still returns the full text.
The extra requests matter when evaluating the change on different storage.

The [range and memory controls](../../shardloom-vortex/src/universal_format_io/demanded/ipc_tests.rs)
also check an omitted one MiB column under a 256 KiB grant. Reading only
the identifier succeeds for the file. Asking for the wide field or reading
the complete stream still requires the original physical unit. Denied and
cancelled readers release their credits without invalidating held results.

### Applying field demand during text replay

A CSV, TSV, JSON, JSONL or NDJSON source still has to establish its schema,
frame complete records and check the held generation. A filter column can
be absent from the output and still be required. The [text reader](../../shardloom-vortex/src/universal_format_io/text_stream.rs)
lends the adapter its bound names, source positions and current cancellation
token. The positional callback remains an adapter to the same replay step.

The [delimited scanner](../../shardloom-cli/src/sql_local_source_runtime/delimited.rs)
checks quotes and width across the whole record before applying codecs.
It keeps borrowed spans for requested cells and unescapes them in request
order. The [JSON scanner](../../shardloom-cli/src/sql_local_source_runtime/json_record.rs)
reads the original UTF-8. It retains every field name and validates omitted
values, including nested number ranges and Unicode escapes. Only a requested
nested value needs a normalized JSON payload. Duplicate names retain their
first position and final value before declared coercion.

[Decoder tests](../../shardloom-cli/src/sql_local_source_runtime/text_projection_tests.rs)
count constructed fields and compare skipped-field errors with full discovery.
[Public checks](../../python/tests/native_text_projection_cases.py) exercise
hidden predicates, a changed projection and malformed late rows through all
five entry points. The work avoided is field construction during replay.
Framing, full discovery and the bytes required by each codec remain charged.

### Binding text names once for discovery and replay

The [text adapter](../../shardloom-cli/src/sql_local_source_runtime/direct_text.rs)
binds the declared codecs once per source. A CSV or TSV header maps
physical columns to those codecs once per file. Different files can
declare the same names in different orders. A JSON object may change
order on every row. Its keys use the same named declarations.

The [shared reader](../../shardloom-vortex/src/universal_format_io/text_stream.rs)
checks the complete record before applying a declared JSON conversion.
[Duplicate resolution](../../shardloom-vortex/src/universal_format_io/text_stream/record.rs)
preserves the first position of a name and the last value. Only that
value can reach the codec, sample profile and inferred type. A malformed
record still fails. A row of distinct known names needs no temporary name
table or permutation.

[Discovery](../../shardloom-vortex/src/universal_format_io/text_stream/discovery.rs)
retains the name index with the held source. Each reader owns its output
slots and current row positions under a separate reservation. Projecting
a different set of fields does not rebuild the source index. The adapter
entry points for an ordinary decoder and a projected decoder continue
to use this same reader.

[Resolution tests](../../shardloom-vortex/src/universal_format_io/text_stream/tests.rs)
compare 4,096 interleavings with a separate implementation, including
mixed known and newly encountered names. Two readers alternate between
different projections of 257 fields. [Adapter tests](../../shardloom-cli/src/sql_local_source_runtime/text_projection_tests.rs)
cover escaped JSON keys, missing values, malformed discarded syntax,
reordered headers, hint pressure and release. These are correctness
checks following the December 15 comparison.

### Carrying a private allocation into native intake

The [controlled reader contract](native-shared-performance-2026-10-29.md#candidate-3-controlled-reader-buffer-transfer-at-shared-intake)
requires a new decoder to prove ownership independently. A private reader
can retain each independently acquired, uncompressed IPC buffer with its
batch until validation. Wrapping it first for general
Arrow export hides its full capacity. A reported visible length can never
replace the allocation proof.

* Use the held reader's exact admitted allocation and its original grant.
  Retain the input reservation through decoding, alignment and checked
  conversion. Do this only for the private query consumer of a projected
  file. A stream, compressed buffer, complete message, dictionary and
  public producer retain their existing owners.
* The [shared intake](../../shardloom-vortex/src/ingest_arrow_ownership.rs)
  must recover the unique standard allocation, prove offsets, alignment
  and capacity, and reserve the full charge before adoption. It keeps the
  existing copy for a shared, misaligned or oversized region. For a
  zero-offset prefix, compare the full capacity to the actual copy
  charge. A shorter visible range never reduces that capacity. A denied
  reservation fails. Native Vortex validation and import, float semantics
  and the lifetime of surviving children stay unchanged. The transfer
  permission leaves field conversions unchanged.
* Verify values, validity, counts, complete allocation charges and final
  release, including a retained child after reader and session closure.
  Pair the positive case with compressed files, a stream, a short prefix,
  ordinary Arrow delivery, Parquet and Vortex controls. Use the same
  [five-interface checks](../../python/tests/test_native_reader_transfer_binding.py)
  across all formats.

On the six-row public fixture, all five interfaces went from copying 98
visible bytes to transferring them across six regions without another
intake copy. The retained allocations total 146 bytes. An independent
PyArrow read confirmed that the first batch has two 48-byte integer
buffers even though it exposes only three rows. The read ranges stayed
the same. These observations apply to this fixture and intake boundary.

The [ownership tests](../../shardloom-vortex/src/universal_format_io/demanded/ipc_transfer_tests.rs)
compare buffer addresses before and after native conversion. A unique
allocation keeps its address. A second live reference forces a copy.
With a 512-byte allocation and 256 bytes of alignment allowance, retaining
the first 32 integers and copying them cost the same capacity. Retaining
31 would exceed the copy charge. The tests check both decisions and
verify release when the final child drops on another thread.

### Keeping a paid-for integer buffer across a record boundary

A calculated window field can already occupy an entire Vortex integer
buffer allocated by the current execution. Rebuilding that field row by
row can exceed the grant during delivery. The [native payload owner](../../shardloom-vortex/src/local_primitives/native_payload_storage.rs)
checks the same physical facts as a whole join probe and a window
projection. The field must keep its exact type, cover the entire immutable
host allocation and need no separate validity buffer. The
[allocation proof](../../shardloom-vortex/src/owned_buffers.rs) checks
capacity, live grant and any additional lifetime obligations.

A record still admits its own schema. The [receiving allocator](../../shardloom-vortex/src/owned_buffers_credit.rs)
attaches that credit to the returned buffer, so a surviving child or slice
keeps both charges. This also prevents a later consumer from carrying
the receiver's extra credit into another result. Producer-owned inputs,
partial views, foreign allocations and masked values keep the checked
copy. An explicit selection must still apply its own coordinates.

The [ownership tests](../../shardloom-vortex/src/local_primitives/native_payload_integer_tests.rs)
check all integer widths, pointer identity, exact reserved capacity,
mixed fields and release after the last buffer slice. The
[computed window test](../../shardloom-vortex/src/local_primitives/native_relational_window_partition_tests.rs)
includes record delivery in its original grant. The producer release
checks still apply to every batch.

### Binding schema and buffer ownership when a reader opens

Each reader binds its logical projection on the first active decode.
[File and stream reads](../../shardloom-vortex/src/universal_format_io/demanded/generic.rs)
share that schema across decoder batches. Wrapped Parquet reads use the same
binding across groups. An uncovered subset of a group gets its own target.
The [adaptive controller](../../shardloom-vortex/src/universal_format_io/demanded/batch_work.rs)
visits the actual projected field types when estimating capacity. Physical
schema metadata need not be cloned to make that estimate.

[Alignment](../../shardloom-vortex/src/universal_format_io/demanded/generic_schema.rs)
can move an already aligned column vector into delivery. The provider still
determines who owns the arrays and their buffers. A fully credited text
batch keeps its original owner. Private intake retains structural credit and
ordinary Arrow delivery protects children that can outlive their batch.
Reordered fields, missing fields, partition values and encoded dictionary
types keep the explicit mapping and admission checks.

[Reader checks](../../shardloom-vortex/src/local_primitive_relational_source_demand_adaptive_tests.rs)
compare a projected prefix with a separate predicate demand on Parquet,
ORC and Avro. The ORC checks cover uncompressed, zlib, Snappy, LZ4 and
Zstandard stripes. IPC checks keep batches from two different projections
alive after both readers close. The [public checks](../../python/tests/native_adaptive_resource_cases.py)
change both the projected column and the hidden predicate across nine
formats and five user surfaces. Vortex records the pushed predicate
separately from the returned columns. A count of projected roots describes
decoder demand. Physical byte savings depend on the file layout and provider.

### From a bound scan to a prepared projection

The [relational binder](../../shardloom-vortex/src/local_primitive_relational_bind.rs)
takes the declared outputs from the checked
[scan plan](../../shardloom-vortex/src/local_primitives/scan_plan.rs).
The plan keeps its physical fields. Projection and sort resolve each
alias in output order and request each physical name at first use.
A reader may also need a predicate field that the result omits.

The [file provider](../../shardloom-vortex/src/local_primitive_relational_provider.rs)
can borrow that plan only when the predicate and ordered physical names
match at the held input. A different predicate, a change in field order
or a new combination of columns gets a fresh check. A residual keeps its
typed evaluation. The [resident reader](../../shardloom-vortex/src/resident_session.rs)
binds a named selection over the root, checks bounds and generation and
validates the source again at completion. The provider compares each alias
with the bound selection's result type. A permitted prefix belongs to the
consumer.

The [handoff test](../../shardloom-vortex/src/local_primitive_relational_source_handoff_tests.rs)
prepares a filtered, limited projection over a file with additional types.
Before reuse it recorded four scan plans, six calls to resolve projection
names and five file projection expressions. The same test records one of
each across preparation and two executions. The [negative controls](../../shardloom-vortex/src/local_primitive_relational_provider_view.rs)
change the predicate and the order independently.

[Delivery](../../shardloom-vortex/src/local_primitive_relational_provider_output.rs)
can forward a physical Vortex struct or a native selection view on an
exact name and order match with a non-nullable parent. In the
[file check](../../shardloom-vortex/src/local_primitive_relational_provider_normalization_tests.rs)
all three selection views pass through. An alias or repeated input creates
a new record over the logical fields. A nullable parent requires logical
field access to apply validity. The consumer still controls batch bounds,
cancellation and early failure.

A downstream computed predicate can select nonconsecutive rows from a
forwarded record. Gathering the record before extracting fields put
a Vortex selection under a dictionary and left an unevaluated field
lookup over it. The [join](../../shardloom-vortex/src/local_primitives/native_relational_match_source.rs)
correctly declined direct access to that storage. Both join orders in
the [star query](../../python/tests/native_join_selection_cases.py)
returned correct values but recorded zero direct batches.

The [selector](../../shardloom-vortex/src/local_primitive_relational_selection.rs)
now binds the row positions once, resolves each requested logical field
on the original record and applies those positions to its encoded column.
The storage checks stay in place. The file control requires the join to
admit all 85 selected rows. The star query still evaluates the computed
predicate before any probe exclusion and requires direct aggregation
in both orders.

### One file binding through aggregate execution

An admitted file request carries the ordered projection, typed predicate and
embedded column rewrites through worker selection, file reads, replay and
typed result construction. An ordinary call borrows this
[binding](../../shardloom-vortex/src/local_primitive_prepared_aggregate.rs)
for one execution. A retained call can use it again for the same generation.
Each execution creates its own state. A pressure retry starts with fresh
state and retains evidence of earlier reads. Explicit spill consumes one
pass and cannot replay partial writes.

[Request validation](../../shardloom-vortex/src/local_primitives/request_shape.rs)
borrows the original fields. Grouping, expression arguments, measures,
filter inputs and ordering still determine the first occurrence of each
name. Count and aggregate preparation reject extra operation payloads
before opening a file. Spill continues to require explicit policy, bounded
output and an empty diagnostic list. A caller-supplied loader has to return
the [requested file](../../shardloom-vortex/src/local_primitive_prepared_dispatch.rs)
in the same session. The binding retains the requested alias so a changed
symlink invalidates that use of the handle.

These debug controls measure separate operations. The earlier counts were
observed before each change on the same fixtures. They cover the indicated
input and consumers only.

| Control | Work counted | Earlier | Current |
| --- | --- | ---: | ---: |
| [Three aggregate and two unary preparations](../../shardloom-vortex/src/local_primitive_prepared_aggregate_tests.rs) | Declaration checks | 12 | 5 |
| [Three occurrences of one file](../../shardloom-vortex/src/local_primitive_aggregate_resource_tests.rs) | Field bindings / accessor batches | 4 / 6 | 1 / 3 |
| [Transformed scalar measure](../../shardloom-vortex/src/local_primitive_aggregate_resource_tests.rs) | Accessor batches for one chunk | 2 | 1 |
| [Three typed distinct outputs](../../shardloom-vortex/src/local_primitive_aggregate_owned_tests.rs) | Aggregate input rewrites | 7 | 1 |
| [Two exact distinct spill executions](../../shardloom-vortex/src/local_primitives/exact_distinct_spill_public_tests.rs) | Input rewrites / field bindings | 6 / 3 | 1 / 1 |
| [Weighted count with cancellation renewal](../../shardloom-vortex/src/local_primitives/weighted_count_spill_query_tests.rs) | Field bindings | 4 | 1 |

A partition with the first physical schema borrows its scan plan. Other
schemas must bind the required fields and literals again, even before
footer completion or exclusion. Every occurrence still contributes rows.
If an encoded update declines, the general update receives the same
[accessors](../../shardloom-vortex/src/local_primitives/aggregate_chunk.rs).
Both spill tests also cancel after finalization, verify cleanup, renew the
token, and check an independently computed result with one held source
open. Their certificates record the actual provider projection, pushed
predicate, delivered rows and pruning checks.

These controls do not measure a speedup. The December 14 comparison
predates the changes.

### Keeping the physical scan expressions with their owner

An ordinary query can name a column once and use it in several places.
The file scan, the downstream consumer and the file evidence need the
same physical types, field order and predicate. The [scan plan](../../shardloom-vortex/src/local_primitives/scan_plan.rs)
now binds those expressions together under a memory grant. The lease
lasts through the last reader. A prepared count or scalar aggregate
keeps the binding between calls. It still inspects the current file and
executes each request. Changing a field order, combining predicates or
meeting another physical schema requires a matching binding.

The [operator compiler](../../shardloom-vortex/src/local_primitive_native_pipeline.rs)
uses the final field demand. Range workers receive the immutable expressions.
A [projection](../../shardloom-vortex/src/local_primitive_relational_provider.rs)
can supply them to a scan below the operator only when it borrowed the
exact declaration. A new join predicate can reuse the projection. If
the [runtime key proof](../../shardloom-vortex/src/local_primitive_file_pruning.rs)
rules out a file, the reader records an exclusion and submits no new
filter. A broad range can decline pushdown, and missing statistics
cannot establish an exclusion.

A [session request](../../shardloom-vortex/src/local_primitive_execution_tests.rs)
for a filtered count, predicate, projection or combined filter and
projection now prepares its file inside the caller's grant. This removes
the independent immediate scan. The caller keeps the source identity
through its final I/O drain and validation, even after the scan releases
its view. Independent file preparation still owns its own drain.
Direct and borrowed projections both skip reader checkout when the
footer proves an empty answer. In the [no-statistics control](../../shardloom-vortex/src/resident_file_pruning_tests.rs)
the same two operations still check out two readers.

These checks count explicit ShardLoom expression bindings on the
calling thread. They exclude work inside Vortex, including the original
footer API's extra binding addressed below. They measure neither
elapsed time nor bytes saved. Each column below covers one invocation.

| Request | Before | After |
| --- | ---: | ---: |
| [Aggregate over three occurrences](../../shardloom-vortex/src/local_primitive_aggregate_resource_tests.rs), exact footer | 3 | 1 |
| Same input with a predicate | 12 | 2 |
| [Ordering](../../shardloom-vortex/src/local_primitive_sort_scan_tests.rs), report only | 2 | 1 |
| Ordering with streamed, retained or collected payload | 4 | 2 |
| [Ordered union](../../shardloom-vortex/src/local_primitive_relational_provider_normalization_tests.rs) with three references to one file | 8 | 2 |
| Ordered union with a hidden filter across two files | 11 | 3 |
| [Inner join](../../shardloom-vortex/src/local_primitive_relational_source_demand_join_tests.rs) after preparation, with a disjoint file and a matching file | 6 | 1 |

The join still produces the independently expected key and value.
Its build and matching probe use two file views. The disjoint input
records zero provider scans and zero delivered rows. The matching
input records the pushed key, one provider scan and one delivered row.
The sort still visits all required inputs before gathering winners.
The tests check each payload window independently, including 8,193
rows split across provider batches.

The first parallel validation of these changes caught two calls
returning with 144 bytes of I/O metadata still held. Vortex can drop
the driver that opened the file after its last blocking read finishes.
The [operation](../../shardloom-vortex/src/resident_execution_context.rs)
now holds a reader reservation until the driver releases it. The
[ownership check](../../shardloom-vortex/src/resident_io_ownership.rs)
requires the opening reader to be registered while the footer is in
use. It checks the final zero balance on success, failure and reuse.
Independent retained files can still outlive their preparation.

### Checking each footer with the bound scan predicate

The [file reader](../../vendor/vortex-file/src/file.rs) used to bind
a logical predicate again for a statistics check. A prepared projection
also kept another copy of the logical filter for that check. Both the
file proof and scan now start from the same typed expression. The
[scan plan](../../shardloom-vortex/src/local_primitives/scan_plan.rs)
keeps a second tree only when optimization rewrites the original. It
charges that tree to the same grant. The scan takes the optimized form
while the footer uses the original form to preserve the existing proof.

The [Vortex extension](../../vendor/vortex-file/README.shardloom.md)
checks that the result is boolean and every root has the file's dtype.
A constant needs no root. The two entry points share the same statistics
proof. Only the predicate travels between files. For example, the
[provider test](../../vendor/vortex-file/src/tests.rs) binds
`key > 9` once. It can exclude the file containing 1, 2 and 3. It
keeps the file containing 10, 11 and 12, and also keeps a file with
1, 2 and 3 whose statistics are missing. A wrong root or nonboolean
predicate fails even on a file without statistics.

The [resident projection](../../shardloom-vortex/src/resident_session.rs),
[aggregate](../../shardloom-vortex/src/local_primitive_aggregate_scan_source.rs),
[ordered reads](../../shardloom-vortex/src/local_primitives/sort_scan.rs)
and ordinary readers now use the bound check. Physical bindings can
retain a footer through their root dtype. The [admission test](../../shardloom-vortex/src/local_primitives/compound_admission_driver_tests.rs)
checks the independent probe's credit before and after release, then
executes with and without worker pressure and checks that dropping
the last source returns all credit. No timing result covers this change.

### Reading one file and ordered partitions in the same loop

[Count, filter and projection](../../shardloom-vortex/src/local_primitives/scan_report.rs)
now share one loop for a held file, an immediate call and ordered
partitions. Each file keeps its own exclusion proof and split evidence.
On a matching physical schema the next file uses the current binding.
A changed schema requires new expressions and a check of both the
input fields and the declared outputs. The running count applies a
source-order limit across the entire sequence. Once the prefix is full,
the reader stops before requesting another array or opening another file.

On hosts that support retained file generations, an immediate multi-file
request uses the caller's session or creates one under the same resource
policy. [File intake](../../shardloom-vortex/src/local_primitives/partition_file.rs)
also serves footer counts, aggregates and ordering. It holds one extra
view only when the next path has exactly the same spelling. It validates
that file's identity before reuse and the operation checks it again
after draining. For a declaration of A, A, B, B, A, the final A therefore
opens again. A held input can instead identify a repeated owner across
the whole declaration. Each occurrence contributes its own rows. An
ordered payload can share the physical read after ranking has assigned
logical positions.

The [session control](../../shardloom-vortex/src/local_primitive_execution_tests.rs)
uses that five-entry sequence for a count, a filtered projection and a
bounded sort. A fourth call fills its prefix from the first two occurrences
before a malformed file. Together they went from 17 file opens and 15
expression bindings to 10 opens and five bindings on the calling thread.
The results still include all 25 input rows for the count, 15 filtered
rows, seven ranked values including ties and four prefix rows. Removing
the limit makes the malformed input fail. Replacing a file between two
occurrences also fails, even when the new file has identical contents.
The [three-occurrence aggregate](../../shardloom-vortex/src/local_primitive_aggregate_resource_tests.rs)
went from three raw opens to one. Its retained control still requires
zero opens. These observations count work in correctness tests.

### Reusing wide Parquet projections within the session grant

The [source planner](../../shardloom-vortex/src/universal_format_io/demanded.rs)
resolves visible fields and predicate dependencies in physical order.
It checks unknown names even for a wildcard. The caller still controls
output order. A [completed record](../../shardloom-vortex/src/resident_columnar_coverage.rs)
can hold more than 128 fields when its grant allows it. The limits
in [RFC 0045](../rfcs/0045-partial-native-source-coverage.md) still apply
to record and fragment counts and retained bytes, including metadata.
Only completed operations on the same held generation and region supply
reusable fields.

The store checks identity once per candidate and releases its lock before
looking up requested fields in the ordered ordinals. The first hit counts
all fields supplied by that record. The [reader](../../shardloom-vortex/src/universal_format_io/demanded/coverage.rs)
therefore visits each record's fragment metadata once per composition.
It can decline reuse before opening a decoder when the known delivery
costs exceed the available grant. For an entirely fresh read, publication
needs separate delivery metadata. If that optional reservation fails, the
reader returns the original intake and drops the ticket. A mixed delivery
must still pay for all of its actual fields and wrappers.

The [Rust checks](../../shardloom-vortex/src/universal_format_io/demanded/coverage_tests.rs)
start with 64 fields, extend through 128 and 257 and check source values
and release under a 64 MiB grant. A separate case leaves 6 MiB free for
a first read and again for a later read with completed coverage. The
[public test](../../python/tests/test_native_columnar_coverage_binding.py)
starts with 64 nonadjacent columns over three rows. A reversed 257-column
request must reuse 192 field values. The next wildcard must reuse all 771
and remain readable after closing the session and removing the file.

### Sharing one binding for wide unary operations

A file with 129 selected fields could run an explicitly prepared tail.
Optional preparation declined the same file, and a tail composed after
a relation refused its declared fields. A hidden duplicate key could
cause the same split with only 128 visible fields.

The [unary binder](../../shardloom-vortex/src/local_primitive_prepared_unary.rs)
reserves the input schema before expanding names or hidden fields.
File and relation inputs resolve the same declared roles in the
[scan plan](../../shardloom-vortex/src/local_primitives/scan_plan.rs).
The [schema binding](../../shardloom-vortex/src/local_primitive_unary_schema.rs)
indexes each input spelling once. Repeated and reordered keys use the
first ordinal. Hidden inputs never change the declared output, which
still requires distinct field names.

The [admission checks](../../shardloom-vortex/src/local_primitive_unary_admission_tests.rs)
cover wildcard and explicit requests, two uses of one retained file,
immediate delivery and compositions with one, three and five rows per
batch. They compare every selected value, check that denied credit
prevents plan expansion and retry after release. An unsupported nested
type or overlong name still prevents optional reuse. Cancellation and
invalid weights remain errors.

### Binding local files once for query and preparation

[File admission](../../shardloom-vortex/src/universal_format_io/demanded/admission.rs)
holds the ordered membership, generations, provider metadata and optional
fingerprints together. A Parquet query with physical field ordinals can
use them directly. A logical schema can instead require name alignment,
partition values, table visibility or a preparation layout. The same
inventory supplies both. The format adapter supplies the schema and
physical decoder. The caller retains control of projections, limits,
generation validation and the decision to read a complete input.

[Parquet framing](../../shardloom-vortex/src/universal_format_io/demanded/metadata_admission.rs)
and the [IPC file footer](../../shardloom-vortex/src/universal_format_io/demanded/ipc.rs)
serve schema inspection and source admission. A corrupt Parquet header
previously passed preparation. The direct read of a two-row file also
counted 557 bytes for 549 bytes of header, metadata and trailer. All
callers now require both file signatures and count the trailer once.
The extra 16 MiB Parquet footer cap still applies to direct queries
and explicit schema inspection. Preparation and mapped or table reads
retain their existing memory limits. Fingerprinting is a separate
opt-in read.

[Parquet row groups](../../shardloom-vortex/src/universal_format_io/demanded/parquet_reader.rs)
use the same projection and workspace checks for full groups, a prefix
or sparse positions. The reader reserves before requesting any selected
column and returns the workspace when the decoder drops. Preparation
chooses the logical string representation before binding a dictionary
view. The original two-row integer and text control kept 36,948 bytes
for an unchanged reader schema. If the provider requests no change,
preparation now keeps the schema it already holds. The numeric-only
control checks owner identity and the retained grant on both sides of
the large-stream threshold. The [table control test](../../shardloom-vortex/src/universal_format_io/demanded/table/metadata.rs)
also caught a 17,488-byte footer reservation that survived its records.
It now returns with the records while the snapshot still checks the file.

The [admission controls](../../shardloom-vortex/src/universal_format_io/demanded/admission_tests.rs)
exercise damaged inputs, footer limits, credit denial before reads,
end of input and physical versus mapped fields. The
[preparation controls](../../shardloom-vortex/src/universal_format_io/demanded/complete_tests.rs)
check dictionary and string-view columns on a single file and a directory.
These are work and ownership checks. The frozen comparison predates them.

### Checking bound keys before ordered operations

Sorting, windows, ordered collections, selectors and as-of joins now
consult [one check](../../shardloom-vortex/src/local_primitives/native_relational_key_checks.rs)
on the batch they actually hold. Storage and presence answer different
questions. A signed integer can use any bit pattern but still have a null
row. An all-present floating column can still contain a disallowed value.
A date in milliseconds must still land at midnight. A dictionary value
cannot establish that every code addresses a valid position.

The [key owner](../../shardloom-vortex/src/local_primitives/native_relational_keys.rs)
checks the physical domain and length. A matching validity mask can
satisfy an implicit non-null requirement for one batch. An unproved
domain keeps ordered validation. Each row owes its value checks before
its null policy. A selector observes only participating rows. Windows
validate the ordering prefix before considering each group's policy.
These checks do not discharge any hidden payload obligations.

The [window control](../../shardloom-vortex/src/local_primitives/native_relational_window_order_tests.rs)
previously visited 16,386 key cells and separately checked 8,193 null
positions. The admitted masks and types remove both traversals. A later
batch of the same nullable type still fails on its second row. The
[sort control](../../shardloom-vortex/src/local_primitives/native_relational_sort_prefix_proof_tests.rs)
also removes 16,386 key visits for the integer pair. Its float control
still visits all six cells. [Domain tests](../../shardloom-vortex/src/local_primitives/native_relational_order_domain_tests.rs)
exercise restricted dates, selected rows and failure order. The numbers
describe executed test work.

### Bounded ordering with temporal keys

A computed projection can return the byte length of a string and sort by
a timestamp that disappears from the result. In the saved request the
dictionary transformation ran, yet the timestamp kept the comparison
on the full population. The same issue occurred on a fresh stored
fixture with a secondary key, ties, nulls and an offset.

[Temporal admission](../../shardloom-vortex/src/native_temporal.rs) now
serves both join demand and [ordering after a projection](../../shardloom-vortex/src/local_primitive_relational_transform.rs).
Every physical value is legal for a properly bound day, timestamp or
duration. Millisecond dates and times of day still require value checks.
The [bounded comparator](../../shardloom-vortex/src/local_primitives/native_relational_sort_numeric.rs)
borrows the validated storage only within a common logical domain.
Different units, zones or widths keep the ordinary comparison rules.
Predicates and expressions still run before the limit.

The [stored test](../../shardloom-vortex/src/local_primitive_relational_provider_temporal_order_tests.rs)
checks all 8,192 rows, transforms dictionary entries and constructs 36
ordered rows for a 31-row result after an offset of five. A separate
[control](../../shardloom-vortex/src/local_primitives/native_relational_sort_numeric_tests.rs)
rejects invalid ticks beyond the requested range. These are correctness
and work checks. The frozen comparison predates this change.

### Reading ordered Vortex rows through one provider

The [bound operator](../../shardloom-vortex/src/local_primitive_relational_provider.rs)
may pass a complete order and limit to the file kernel. A fallible payload that requires
validation outside the prefix stays with the general sort. It still
checks discarded values. The
[provider control](../../shardloom-vortex/src/local_primitive_relational_provider_payload_tests.rs)
runs both implementations against the same declaration and checks the
schema, values, errors and released credit.

[One file binding](../../shardloom-vortex/src/local_primitives/sort_input.rs)
supplies the projected names, filter, ordering keys and row identity to
the [ordered scan](../../shardloom-vortex/src/local_primitives/sort_scan.rs).
Files with matching physical schemas share it. A different schema must
bind its own literals and fields before any metadata exclusion. Mixed
inputs cannot discard candidates under a local ordering assumption.
[Workers](../../shardloom-vortex/src/local_primitives/parallel_sort_topk.rs)
transfer their candidates in source order and hold their grants through
the merge. The same loop handles a single worker and explicit sort spill.

The [payload reader](../../shardloom-vortex/src/local_primitives/sort_payload.rs)
groups positions by file for each delivery, reads each requested position
once and restores every destination, including duplicates. Typed results
use the shared ordered gather. Only the diagnostic sink needs scalar
rows. The [public test](../../python/tests/test_native_primitive_binding.py)
alternates two files across 4,097 winners. Collection, streaming and a
reopened Vortex output must preserve a hidden sort key's order, nullable
integers and text.

[Selected segment planning](../../shardloom-vortex/src/resident_segment_prefetch.rs)
follows the physical positions through native chunk offsets. Independent
dictionary and list children do not inherit the parent's coordinates. The
planner bounds the group it can submit to the [scan owner](../../shardloom-vortex/src/resident_segment_reuse.rs).
The held provider owns coalescing, cancellation, allocation and completed
read observations. A planned group can produce several reads or none.

The second phase of the same operation can borrow an immutable segment
already admitted by the [session](../../shardloom-vortex/src/resident_source_segment_cache.rs).
The source owner, operation, memory pool and complete allocation must
agree. Another call still needs successful publication. The
[ownership test](../../shardloom-vortex/src/resident_source_segment_cache_tests.rs)
withholds publication and checks the last slice after both tables close.

| Local control | Earlier work | Work after the change |
| --- | --- | --- |
| Four chunks, ten columns, three winners, one or four workers | Four segments prefetched. Three projection bindings for one file and six for two. | One selected segment admitted and one binding in each case. |
| Repeated prepared order with eight flat chunks and a hidden key | Eight reuse hits and one additional 2,252-byte read. | No completed reads on repetition. |

The first control counts admitted segments, excluding coalescing gaps.
The second counts completed positional reads on one fixture. For the
same request with separate columns the first call needs eight key
segments and one payload segment. The flat layout needs only the eight
shared segments. These are misses after concurrent requests for a live
segment have been combined. Both layouts serve the second call from the
same generation without another file read.

The test measures persistent child metadata independently on the
reference file before scanning. The same grant must return to that level
after each delivery, excluding the reported cache. Dropping the prepared
plan releases the remaining credit. These work counts establish no
timing improvement. The December 14 comparison predates the changes.

### Selecting positions before copying sort candidates

An ordinary order with an offset of two and a limit of five needs
seven winners. A row outside the first seven in its own chunk
already has seven better rows in the whole input. The
[file operator](../../shardloom-vortex/src/local_primitives/native_sort_block.rs)
uses the same [position heap](../../shardloom-vortex/src/local_primitives/native_order.rs)
as a relational sort when the bound fits at most one quarter of
the chunk and at most 16,384 entries. It compares borrowed text
and the [original numeric widths](../../shardloom-vortex/src/local_primitives/native_numeric_owner.rs).
The final key is the input ordinal in the requested tie direction.
The merge owner trims each such prefix before the next transfer.

Each source must agree on the physical key domain before this
reduction. The operator validates every visible text value and
hidden row id, including losing positions. It reserves the key
views and positions before selection and charges copied text
for the surviving positions before ownership. Vortex still owns
provider allocations. Floating keys, numeric dictionaries, all
ties, spill and incompatible inputs keep their existing validation
and ordering contracts. The general materializer now receives the
same text view used to measure its scratch.

- A [mixed block](../../shardloom-vortex/src/local_primitives/native_sort_block_tests.rs)
  has 4,097 rows, nullable text, unsigned keys near their maximum and
  noncontiguous row ids. The first ordering previously owned all 4,097
  candidates and copied 154,862 text bytes. It now owns seven and copies
  217 bytes. An independent reference checks both directions and both
  stable tie rules. An invalid id at the end still fails.
- In the [file controls](../../shardloom-vortex/src/local_primitives/parallel_sort_topk.rs)
  the ordered consumer copied 12 candidates across four chunks,
  down from 1,029. Two matching files give the worker pool eight independent
  chunks. On a host with at least two lanes each chunk contributes
  seven candidates. The worker merge previously kept all 56 until
  final sorting. Now both cases retain seven, then return five. The test
  checks all returned keys and payloads.
- The all-ties control counted two text provider executions for the record.
  It now counts one for a record and one for a standalone column.
  The [numeric prefix check](../../shardloom-vortex/src/local_primitives/native_relational_sort_numeric_tests.rs)
  observes one comparison per additional key when the first two of
  8,192 increasing keys win. A general comparator still checks the
  final heap when its comparison domain is unproved.
- With 8,193 encoded text rows, the [retained source test](../../shardloom-vortex/src/local_primitive_relational_source_handoff_tests.rs)
  used to expect refusal at 1 MiB. Both filtered and unfiltered requests
  now return all seven expected ids and labels at that limit. Holding
  all but 128 KiB of free credit forces a reservation refusal. The same
  source then completes after the credit is released, with one open.

These are work counts on controlled inputs. They do not establish
a timing change for the December 14 population.

### Keeping the admitted files through the last consumer

A prepared partition names a logical input and holds the file generation
that supplied its schema. The [session](../../shardloom-vortex/src/resident_session.rs)
checks each requested name, including symlinks, before delivery and again
after the last consumer and I/O drain. One operation borrows one file view
per distinct prepared owner. Two names can share an owner. Two independent
preparations of the same file still have separate views.

The [aggregate](../../shardloom-vortex/src/local_primitives/aggregate_partitions.rs)
can finish before any checkout when every footer proves the answer.
Otherwise the same bound declaration scans all occurrences. A path input
keeps any files it opened while checking statistics. A held input uses its
resident view. [Ordered reads](../../shardloom-vortex/src/local_primitives/sort_input.rs)
carry every logical occurrence through comparison, ties and offset.
Only the [payload reader](../../shardloom-vortex/src/local_primitives/sort_payload.rs)
can combine equal winning positions of one owner within a delivery batch.

An ordinary [relational declaration](../../shardloom-vortex/src/local_primitive_relational_provider_partitions.rs)
over direct `UNION ALL` scans can use the same file operations. The binder
checks every branch, field and alignment before the provider can take
over. The admitted forms include exact counts, supported scalar reductions
and bounded ordering. A branch-local range, predicate, computed field,
coercion, fallible alignment or partitioned sort spill prevents this
substitution. A filter above the union can still participate in the
shared ordering when its semantics are proved.

The [partitioned controls](../../shardloom-vortex/src/local_primitive_partitioned_native_tests.rs)
and [provider comparisons](../../shardloom-vortex/src/local_primitive_relational_provider_normalization_tests.rs)
check the following work.

- Counting three occurrences of five rows used to reopen the path three
  times. Now the exact count of 15 takes zero views. A predicate leaves
  nine rows and takes one view. Both requests repeat with no new opens.
- Two prepared sort inputs previously reopened twice and rebound the
  result fields twice per call. Each call now borrows both files and uses
  the fields bound at preparation.
- Three occurrences of one handle contribute 15 rows to the order. After
  the offset, seven winners previously needed three payload scans and
  seven delivered positions. One gather now reads three physical positions,
  then restores all seven output rows. A control with two independent
  preparations needs two gathers.
- A consumer failure, cancellation, denied binding or changed alias
  cannot register a successful result. Aggregate and sort writers persist
  actual Vortex values. A fresh reader reopens each output and checks
  every row. Placeholder paths supply no payload proof.

A [public check](../../python/tests/test_native_shared_provider_binding.py)
reads a directory containing two Vortex files. SQL, DataFrame, typed,
workflow and CLI requests return the same schema and six ordered rows
after skipping the first winner. Every certificate records two ordering
scans delivering eight keys and six payload rows. All five surfaces
reject a non-finite value in an unselected row when alignment requires
checking that value.

The [terminal consumer](../../shardloom-vortex/src/resident_execution_context.rs)
attaches scan observations and keeps their memory reservation with the
result. A nested operation leaves the evidence in that same context.
Direct multi-file collection used to lose the observations. The
[prepared sort controls](../../shardloom-vortex/src/local_primitive_sort_scan_tests.rs)
also count bindings through report, streaming, owned and JSON delivery.
Previously these actions bound the requested path once, twice, three
times and twice respectively. Each now binds once, checks out one view
and validates its generation after delivery.

The returned Rust partition execution now owns a private reservation for
scan evidence in both read-only and writer builds. Use the operation methods
to obtain it. External struct literals and exhaustive patterns on the
former read-only result need updating. The public result fields, file
formats and certificate schema are unchanged.

### Carrying key selections into the Parquet payload

[One selected-chunk reader](../../shardloom-vortex/src/universal_format_io/demanded/parquet_decoder.rs)
opens ordinary groups, filter keys and surviving payload under the same
allocation checks and adaptive decoder. The key and payload estimates
keep independent width histories. Both contribute completed windows to
the read report. The group count still describes physical groups.

The [predicate provider](../../shardloom-vortex/src/native_mask.rs)
checks length, host storage and validity for retained inputs and filter
keys. A valid Boolean column can keep its existing bits and their grant.
A second predicate can intersect the first decision while packing the
result. The [key stage](../../shardloom-vortex/src/universal_format_io/demanded/early_filter.rs)
then applies the existing exact or conservative probe evidence. A key
which only the runtime predicate needs can leave after evaluation.
Original positions survive disjoint selections.

When payload and key batches split at different rows, the
[staged reader](../../shardloom-vortex/src/universal_format_io/demanded/early_filter_keys.rs)
uses the same retained Vortex fragments as
[column coverage](../../shardloom-vortex/src/universal_format_io/demanded/coverage.rs).
It advances only after the complete composition has credit. Only a
complete unfiltered read may begin a new coverage entry.

[Reader tests](../../shardloom-vortex/src/universal_format_io/demanded/contract_tests.rs)
check a pruned middle group, ranges across decoder windows, and a group
whose keys exclude the entire payload. A later complete read and a warm
read prove when coverage becomes available. The
[public matrix](../../python/tests/native_adaptive_resource_cases.py)
checks nullable keys and payloads on all five surfaces.

### Sharing physical positions across decoder windows

The [source reader](../../shardloom-vortex/src/universal_format_io/demanded.rs)
delivers the native source, its original row coordinates and the exact
filters already satisfied together. A reader cannot replace the coordinates
or filter evidence of a previous batch. A serial reader and an ordered
worker handoff check the row count and advance past the last selected
position. An overlap is an error even when the second batch starts later
than the first. A ranked input that needs consecutive rows rejects gaps.

For a key-first read, the [selection](../../shardloom-vortex/src/universal_format_io/demanded/selection.rs)
uses the Vortex bitmap directly for a single mixed key window covering a group.
Across multiple windows it merges adjacent runs. When the next reservation
for ranges would cost at least one bit per input row, it carries the runs
into a charged bitmap and copies subsequent masks at their original bit
offsets. An empty mask still advances the source position. The Parquet
decoder receives the same coordinates. Batches borrow portions of the
selection through their last consumer. A predicate-only key needs one
survivor count across the group and no retained key fragments.

[Window boundary checks](../../shardloom-vortex/src/universal_format_io/demanded/selection_tests.rs)
cover run and bitmap ownership, unaligned slices, denied memory, missing
keys, overflow and overlapping reads. The [stored-file test](../../shardloom-vortex/src/universal_format_io/demanded/contract_tests.rs)
selects every other row in a group of 32,771. The original range list and
staged keys held 524,736 bytes. The new check allows 4,097 bytes for the
bitmap plus 4,096 for descriptors. It verifies every selected text value
and physical position and the release of the credit. This limit covers
the retained selection at the handoff. Page decoding, transient allocation
overlap and the payload have their own resource checks.

### Accounting for rank keys and winning payload together

A bounded sort can inspect one projection to choose positions and reopen
the same generation for the winning groups. The
[ranked source](../../shardloom-vortex/src/universal_format_io/demanded/ranked.rs)
binds the two projections' physical roots once per file. It considers the
largest possible payload groups, including key rereads, before admission.
[Series 4C](universal-physical-execution-parity-2027-01-01.md#4c-access-cost-and-commitment)
checks sparse positions before whole groups regardless of prefix length.
It requires reusable keys, an unfiltered projection of ordinary integer
leaves, a source with exact row selection, at most one winner per 64
source rows on average, and at least a halving of projected field rows
at the decoder boundary. Disjoint Parquet columns request each physical
chunk at most once. Page decoding and compressed transfers may still
cover the whole chunk. Where separate streams share framing, the engine
also requires a strict worst-case saving including repeated footers.
When neither proof holds, the original scan handles the demand.

When the key reader closes, the [same source owner](../../shardloom-vortex/src/local_primitive_relational_batch_ranked.rs)
compacts its group list to the strictly increasing winners. Full-group
reads restore the complete projection in the original grant. Selected
reads reuse the original grant for just the non-key fields. A complete
region can supply its payload from the session. Sparse reads never
publish whole fields. The operator verifies each batch against the
winning positions and aligns the retained keys in physical order before
the final native sort. Both modes validate all ranking inputs before
any payload and every decoded row in a winning group. A zero-winner
selection completes without another metadata grant.

The input report adds the compressed chunks and field rows delivered in
both phases. A physical group read twice counts once in the source total.
The same rule applies to a region served from earlier completed coverage.
The [coverage tests](../../shardloom-vortex/src/local_primitive_relational_source_demand_ranked_tests.rs)
give both queries three physical key groups and one payload group. A
winner from the covered key group requires a fourth physical group.
A winner from a group already read leaves the count at three. The
[public checks](../../python/tests/test_native_ranked_demand_binding.py)
also reconcile each phase's data bytes with the selected chunks on
all five interfaces.

### Using indexed IPC batches for the same ranked demand

The December 15 [frozen requests](https://github.com/depsilon/shardloom/pull/1778)
include a five-million-row top-k with a hidden order key. The IPC request
at position 739 read seven of 38 fields for every row, totalling 348,068,250
data bytes. Its Parquet counterpart at position 751 ranked two fields and
read payload from eight of 611 groups. Both returned 31 rows. The difference
identified an opportunity to omit work. Different wire layouts make their
byte counts unsuitable for predicting a time saving.

The [admission check](../../shardloom-vortex/src/universal_format_io/demanded/ranked_admission.rs)
now considers dictionary-free IPC files with matching physical fields.
A stream, a dictionary, a schema remapping or a physical prefix keeps its
ordinary reader. The footer can reject a second read before any directory
probe. With n batches and k possible winners, the k largest projected
batches cost at least k/n of the full projection. If two passes over the
headers already use up the remaining share of even the entire file blocks,
a narrower projection cannot help.

Otherwise the [IPC reader](../../shardloom-vortex/src/universal_format_io/demanded/ipc.rs)
uses the same checked directory walk as metadata counting. It charges the
workspace before creating coordinates and counts the header reads even
on a declined plan. The [provider](../../vendor/arrow-ipc/README.shardloom.md)
reports the actual wire lengths per root. A complete block includes its
padding. The common cost check counts the directory pass, every projected
key read and the most expensive possible complete winning batches.
Admission requires that sum to be strictly smaller than one projected read.

One decoder per visited file and phase can advance directly between selected
batches. It retains the source generation, physical row positions across
files and the exact extent of every batch. The [native prefix](../../shardloom-vortex/src/local_primitive_relational_ranked.rs)
still applies the predicate, resolves ties and selects the output positions.
The [IPC controls](../../shardloom-vortex/src/local_primitive_relational_source_demand_ranked_ipc_tests.rs)
exercise empty and compressed batches,
changed generations, budget refusal, and a nonfinite value outside the
selection in a winning or losing batch. They check the work and the values.
The December 15 timing observations predate this change.

### Retaining a file generation across consecutive readers

A directory probe, the selected reader and adjacent worker ranges can
all borrow the exact same held file. Give consecutive reads one entry
in the operation's final generation check. Match only identical shared
descriptors. Keep independent opens even when their paths and metadata
are equal. Never cache validation across operations or skip the check
when opening a new reader.

A worker retains its own descriptors until the parent accepts its work.
Transfer the first worker's storage directly to an empty parent. At each
later boundary only the final retained descriptor and the next incoming
descriptor can coalesce. Keep both allocations charged during growth.
Each active reader still needs its own buffers, I/O grant and cancellation
checks. Drain readers before validating at delivery and release ownership
even when the file changed or admission failed.

### Independent batches behind the shared range grant

A held Arrow IPC file can describe independently readable batches. Use
this capability only for a query with one independent reader. A dictionary,
stream, table, remapped schema, source prefix or empty probe keeps the
existing reader. A ranked producer owns its read. Never reopen a rejected
rank directory to ask the same generation for its coordinates again.

The native Vortex source already supplies row ranges. An IPC footer
supplies block offsets, but the row coordinates live in the message
headers. Use the same checked directory visitor as exact counting and
ranking. Charge the directory before allocating it, count the extra
metadata reads even on a decline and recheck the held generation.
Keep one physical order across files and empty batches.

The wire block can only rule out a worker grant. For compressed record
batches the [directory](../../shardloom-vortex/src/universal_format_io/demanded/ipc_workspace.rs)
also reads the eight-byte size prefix of each selected nonempty buffer.
The checked root sizes include child buffers. A raw frame is already
part of the wire block. A compressed frame adds its full decoded length.
Include the largest codec workspace in the batch. LZ4 needs six more
bytes to size block storage and history. Use the largest combined
extent for the common worker decision. Count these prefix reads as
directory traffic even when the grant leaves one
reader. Ranking and metadata counts read no compression prefixes.

The [compressed file tests](../../shardloom-vortex/src/local_primitive_relational_source_demand_indexed_tests.rs)
exercise LZ4 at 16 MiB and Zstandard at 12 MiB. At those limits a wide
projection keeps one reader, while a narrow projection can use two.
With 128 MiB both wide batches can be admitted. The decoder and the
native handoff keep their live memory checks.

The common source controller decides the row threshold, worker grant,
task order, backpressure and cancellation. Lend one bounded reader to
each range. A streaming consumer receives the original order. A mergeable
operator consumes the same partitions and coordinates, with the same
proof of complete delivery. Count only the batches visited by each worker.
Do not attribute IPC reads to Parquet pruning, or count the directory as
decoded payload. No execution surface or operator chooses a format.

This is a candidate after the December 15 comparison. Check absolute
coordinates, physical counts, partial reductions and resource cleanup
before measuring any change in speed.

### Using the caller for partial reductions

A grant of two includes the calling thread. The
[shared pool](../../shardloom-vortex/src/resident_session.rs) supplies
one background worker for that grant. During a streaming scan the
caller drains the bounded channel and accepts output in order. During
a partial reduction there is no channel. Previously all four ranges
in the two-lane [control](../../shardloom-vortex/src/local_primitive_relational_ranges_tests.rs)
went through the single pool worker while the caller waited.

The [range controller](../../shardloom-vortex/src/local_primitive_relational_ranges.rs)
can now use the caller for the last partial of each admitted window.
Start the other ranges first. Use the same worker closure, cancellation
scope and task reservation. Keep the completed partial and its accounting
in the ordered queue until every earlier result has been accepted. A
later error cannot mask an earlier worker or merge error. Streaming
consumers still drain the queue on the caller.

The two-lane control puts the second and fourth ranges on the caller.
A separate control requires all admitted lanes to enter the reduction
together. The [join checks](../../shardloom-vortex/src/local_primitive_relational_source_demand_source_aware_tests.rs)
exercise Parquet and Vortex with ordered delivery and partial grouping.
The grant, observed background limit and credit release remain under
test. This change uses an existing lane. It leaves the PulseWeave
ceiling, range assignment and Capillary handoff limits unchanged.

The [ordered consumption check](../benchmarks/parquet-arrow-2026-12-21/range-ownership/README.md)
also fills the remaining grant before the two summaries are accepted.
Removing a completed task from the queue used to release 4,096 bytes
before the consumer finished. Keep its reservation through the callback,
including an error return. Drop any unconsumed result before releasing
that reservation. Arrays retained by the caller keep independent payload
owners after this point.

### Counting IPC file rows from checked message headers

The same #1737 evidence contains three unfiltered IPC `COUNT(*)` requests
at positions 127, 280 and 545. Together they decoded 1,104,100 rows and
read 577,404,208 data bytes. Projection can remove sibling columns, but a
carrier column still reads values that cannot affect this answer.

The [shared count operation](../../shardloom-vortex/src/local_primitive_relational_metadata_count.rs)
already owns the eligibility of an independent, complete, unfiltered
scalar count. The file adapter can supply one more fact to that operation.
IPC footers index batches without giving their row counts. Keep the
general planning hint unknown. Only on an eligible count, check the entire
held collection for file framing and absence of dictionaries before any
batch reads. Use the same IPC file decoder with an empty projection.
Admit and check each encapsulated header, the declared body extent, the
node and buffer directories and the agreement of all top-level field
lengths with the batch length. Children can have different lengths.
Forbid body requests and add the batch counts with checked arithmetic.
Charge header reads as metadata alongside the initial footer reads and
report fingerprint work separately. Recheck the held generation through
completion. This validates cardinality, without certifying payload values.

Streams, dictionary inputs and incomplete source domains keep the existing
decline and strict `zero_decode` behavior. Filters, nullable column counts,
mixed measures and input limits keep their ordinary semantics. No file
format branch belongs in the aggregate or in a user interface. Verify the
exact read ranges, disagreement errors, empty inputs, multi-file grants,
cancellation, and identical results and decisions across all five surfaces.

The [five-interface control](../../python/tests/native_metadata_count_cases.py)
counts ten rows twice under separate aliases. A directory contains an
empty file and two three-batch files, one compressed with Zstandard. With
field projection alone the reader requested one column and reported
764 metadata bytes, 1,511 data bytes and ten decoded rows. The count now
reads the same 764 metadata bytes plus 1,320 bytes of batch headers.
That is 2,084 bytes in total, down from 2,275. It reads no buffers from
the batch bodies and decodes no rows. An independent PyArrow framing
check accounts for every header. Ordinary stream, dictionary and mixed
file/stream counts still decode their rows.

The [native controls](../../shardloom-vortex/src/universal_format_io/demanded/ipc_count_tests.rs)
exercise a one-MiB field under a 512-KiB grant, a separate full-byte
fingerprint, a malformed final header, and replacement after the scalar
has been computed. A late generation failure invalidates the operation.

### Checking order before keeping a permutation

An ordinary sort or a window can refer to the input by its endpoints
after the comparison domain, null policy and every adjacent pair pass
the [order check](../../shardloom-vortex/src/local_primitives/native_relational_order.rs).
[Admission](../../shardloom-vortex/src/local_primitives/native_capacity.rs)
still precedes the check. It reserves the original headroom before a
fallible comparison. Either direction can return the credit without
filling a vector. A reverse view requires a strict decrease at **every**
pair under the full comparator, including stable tie order. It can borrow
a range or an existing sparse selection. Owners that already hold a mutable
ordinal buffer may reverse it in place. The existing-order report still
declines reuse of the unchanged sequence when movement is required.

A change in direction needs the ordinary charged permutation.
An unproved domain keeps the original heap comparisons and error order.

[Window frames](../../shardloom-vortex/src/local_primitives/native_relational_window_frame_input.rs),
[selector groups](../../shardloom-vortex/src/local_primitives/native_relational_selections.rs)
and [ordered collections](../../shardloom-vortex/src/local_primitives/native_relational_collections.rs)
use the same [row order](../../shardloom-vortex/src/local_primitives/native_relational_order_source.rs).
A group can be in order yet have gaps between its source rows. That case
borrows its actual positions. A resident [as-of join](../../shardloom-vortex/src/local_primitives/native_relational_asof_join.rs)
admits positions as the build grows and releases them at seal only after
checking both order and the exact source coordinates.

### Applying a limit after evaluating a projection

Consider a request that computes a value, sorts on a hidden column and
returns 31 rows after skipping five. A bad expression on the last input
row must still fail. The [sort](../../shardloom-vortex/src/local_primitives/native_relational_sort.rs)
first receives the evaluated records and checks every key and null policy.
The [coverage check](../../shardloom-vortex/src/local_primitives/native_relational_sort_validation.rs)
then inspects their physical fields. Already checked keys can cover
integer, boolean, text, binary and timestamp fields with matching types.
A different payload field must be an exact, directly readable integer.
A deferred payload, parent mask, conversion, unobserved field or mixed
comparison domain keeps the original validation batches and error order.

For a small limit within the existing bound, a proven order can lend the
requested range in either direction. Disordered records need just the 36
winning positions. This saves the full permutation and a second pass over
losing values. It still retains the input records until selection finishes.
The [operator checks](../../shardloom-vortex/src/local_primitives/native_relational_sort_prefix_proof_tests.rs)
measure these positions separately from payload storage. The
[prepared-file check](../../shardloom-vortex/src/local_primitive_relational_provider_payload_tests.rs)
covers an overflow outside the requested range. The
[public cases](../../python/tests/test_native_bounded_ordering_binding.py)
compare arithmetic, null replacement, UTF-8 byte counts and calendar
extraction with independent results across five surfaces and three formats.
The December 14 timing pass predates this change.

### Keeping a bounded prefix after computing file values

A file projection can produce an arithmetic result and a hidden text
key before a sort. The [shared transform](../../shardloom-vortex/src/local_primitive_relational_transform.rs)
can now pass these batches to the existing bounded sort when every
result field is an integer, boolean, text or binary value. A nullable
ordering key needs an explicit NULL placement. The [source walk](../../shardloom-vortex/src/local_primitive_relational_source_path.rs)
accepts projections and filters in their original order. It cannot
cross a range or a stateful operator. The operator still evaluates each
expression and checks the record before deciding that a row loses.

For a requested prefix of K rows, including any offset, the [sort](../../shardloom-vortex/src/local_primitives/native_relational_sort_streaming.rs)
can retain up to 4K rows of small pending batches between callbacks.
A compaction keeps K stable winners and releases the input. Every
compaction, including a final comparison with a small trailing batch,
uses the same reserved positions. An already compacted table is ordered.
A first batch of exactly K rows may be unordered and still needs sorting.

- The [native test](../../shardloom-vortex/src/local_primitive_relational_provider_payload_tests.rs)
  orders 16,391 rows with repeated nullable text keys and a second
  integer key. It checks plain and compact plans across repeated calls.
  The former per-batch allocations requested a total of 286 ordering
  positions for 31 rows and 338 for 31 after skipping five. The shared
  reservation requests 31 and 36 respectively. These are cumulative
  position counts, separate from live payload size.
- The [public test](../../python/tests/native_lazy_expression_cases.py)
  checks both values and work for the offset case. Only four physical
  fields are required. SQL, DataFrame, typed, workflow and CLI each
  validate every row and return just the two requested fields. Overflow
  on the last, losing row must fail on every surface.
- The native checks also cover a missing NULL policy, a non-finite
  losing payload, insufficient credit and a cancelled consumer. No
  failure can register a successful completion. Retrying a prepared
  request uses fresh operator state.

The full validation path remains necessary for fallible representations.
The December 14 timings predate this change.

### Reusing exact keys during duplicate selection

An ordinary DataFrame `distinct()` can enter the [relational unary
selector](../../shardloom-vortex/src/local_primitive_unary_select.rs).
First and last row retention and duplicate masks use the same selector.
A SQL group or a union has a different equality contract. All of them
can reuse the same [batch key cache](../../shardloom-vortex/src/local_primitives/native_relational_key_cache.rs)
while retaining their own exact comparison.

The [key reader](../../shardloom-vortex/src/local_primitives/native_relational_borrowed_keys.rs)
can borrow integers, booleans, nulls and short text or binary values
from views or offsets. A dictionary position stays local to its
immutable input batch. Different positions can name the same value.
A cache miss still builds the selector's exact key and checks the index.
Only the resulting entry can serve a repeat. The policy determines
whether that repeat changes a surviving position or mask.

The [inline cache](../../shardloom-vortex/src/local_primitives/native_relational_key_cache_inline.rs)
borrows original-width, all-valid integer slices and direct byte views
with their original validity. It resolves each physical owner once per
batch. A nullable integer, a mapped build position, an offset domain or
a dictionary still goes through the existing selected key reader.
[Identity tests](../../shardloom-vortex/src/local_primitives/native_relational_key_cache_inline_tests.rs)
compare both input orders, signed extremes, sliced views, NULLs and
values too long for the inline representation. Sampling never publishes
a group. The same reservation and exact comparison govern cache hits.

The prepared files store both a grouping number and a text dictionary
position in Vortex bit-packed blocks. For resident, unpatched integer
blocks of one width from one to eight bits, the [Vortex block iterator](../../shardloom-vortex/src/local_primitives/native_bitpacked.rs)
can supply a one-byte identity per row. It preserves validity and sliced
coordinates without expanding dictionary values. Mixed widths, wider
values and patched blocks keep ordinary scalar observation. A failed
sample releases temporary memory before the exact index grows. Neither
a sample nor a hash match supplies a result.

The [projection planner](../../shardloom-vortex/src/local_primitives/scan_plan.rs)
binds the visible result, hidden duplicate keys, sampling weight and
predicate fields together. An admitted file transfers those names to
the operator once. Reusing the prepared declaration twice still builds
one plan. A filter on an already produced relation keeps its hidden
input and constructs no file projections. It previously constructed two.
[Derived field checks](../../shardloom-vortex/src/local_primitives/embedded_derived.rs)
use the index on the held Vortex schema. An explicit filter and an
aggregate previously copied the entire field list once each. Both
still recognize the same stored length. A wildcard still enumerates
the visible schema.

During an admitted [prepared scan](../../shardloom-vortex/src/local_primitive_unary_scan.rs),
workers can resolve columns and prepare candidate identities. The
selector observes exact keys and commits payloads in input order. It
no longer receives an owned string for every row from a second selector.
A limit disables speculative identity preparation. A first occurrence
can complete a prefix before a later invalid key. Last and unique
occurrences may still depend on that key. A residual, an explicit spill,
a concurrent provider or an incompatible schema keeps its own admission
and validation requirements.

The [key writer](../../shardloom-vortex/src/local_primitive_unary_keys.rs)
can compare a complete framed key of up to 128 bytes in the current
batch's buffer. Longer keys still use the entire value and reserve
their storage. On 1,024 signed zeros, the selector observes both bit
patterns, writes 1,024 keys and owns two. For a repeating batch of
resident integer outputs with no residual or limit, the last occurrence
needs one payload per touched key at the end of the batch. A 1,024-row
control made five copies for last and one for unique. Fallible decimal
payloads keep their original first error.

[Selector checks](../../shardloom-vortex/src/local_primitive_relational_unary_key_tests.rs)
and [stored scan checks](../../shardloom-vortex/src/local_primitives/parallel_distinct_rows.rs)
cover all keep policies, a long shared prefix, dictionary changes, one
and four requested workers and credit release. [Encoded controls](../../shardloom-vortex/src/local_primitive_relational_unary_packed_tests.rs)
cover sliced blocks, aliases, low memory, cancellation and late invalid
codes. A [public control](../../python/tests/test_native_shared_provider_binding.py)
puts a unique key just before a final update to an earlier key. All
five interfaces must select the same source rows on Vortex, Parquet
and Arrow IPC. The December 14 timing pass predates these changes.

### Keeping only the state the duplicate policy needs

A request for distinct rows or the first row per key needs an exact
identity and its first delivery. The [index](../../shardloom-vortex/src/local_primitive_unary_memory.rs)
owns each key's bytes under a shared reservation. It grows without copying
the strings or losing the old table's charge. A repeat cannot change a
first result, so the [selector](../../shardloom-vortex/src/local_primitive_unary_select.rs)
allocates no occurrence history for those requests.

The last row per key needs a surviving position. Keeping only singletons
requires invalidating that position once, on the second occurrence.
A future-dependent mask carries a key index per requested row. Its
position is the index in the accepted input, including across batches.
The selector can count a mask or last-row report without keeping those
positions. It still validates each input key. A limited last-row result
uses the same [bounded selection](../../shardloom-vortex/src/local_primitives/native_order.rs)
as an ordered query. Sorting starts only after every key is settled.

- The [stored pair request](../../shardloom-vortex/src/local_primitive_relational_unary_packed_tests.rs)
  kept the same 60 pairs in order from 8,192 rows. It previously allocated
  60 history entries and rewrote them 8,132 times. Both counts are zero
  now. Exact keys, dictionary checks and cross-batch equality remain.
- In the [worker check](../../shardloom-vortex/src/local_primitives/parallel_distinct_rows.rs),
  the last of 16,385 rows contributes a fifth key. First keeps no history.
  Last records five survivors and updates 16,380 positions. Singleton
  selection needs only four invalidations. Serial and worker results agree.
- The [mask pressure check](../../shardloom-vortex/src/local_primitive_relational_batch_unary_pressure_tests.rs)
  delivers 262,145 mask entries at an 8 MiB grant. The former pair of
  indices per row exceeded that grant. A tighter grant still refuses the
  overlap between the old buffer and its replacement, then releases it.
- The [limited selection check](../../shardloom-vortex/src/local_primitive_unary_tests.rs)
  has 8,192 groups, five singletons and a reversed late sequence of
  repeats. A limit of three previously retained 8,192 final ordering
  positions. It now keeps three. This does not eliminate the exact key
  state or the need to examine late winners.

The same controls check the [direct unary operation](../../shardloom-vortex/src/local_primitive_prepared_unary.rs)
through report, streaming, native and JSON delivery. A single binding
of the projection and hidden predicate supplies every call. Each scan
records four rows after filtering five inputs and produces two distinct
rows. A tail request records just the three delivered rows out of 20,007.
A pruned scan records an exclusion with no provider invocation. The
reader detaches before the terminal owner drains I/O and transfers scan
evidence. A nested writer keeps the original operation's ownership.

An execution owns its input generation even when no data needs reading.
A [filtered count](../../shardloom-vortex/src/local_primitive_prepared_count.rs)
and a [cancellable aggregate](../../shardloom-vortex/src/local_primitive_prepared_aggregate.rs)
previously checked out one unused file view around the real scan.
They now check out only the scan view. A footer exclusion takes none.
These controls measure work and memory, without changing the December
14 timing evidence.

### Using bounded integer pairs

The [shared key cache](../../shardloom-vortex/src/local_primitives/native_relational_key_cache.rs)
can index two resident integer columns directly. Each range includes a
position for NULL. Both ranges must fit together in at most 512 entries
and at most a quarter of the batch length. The operator reserves the
directory against its live memory grant. A wide range, sparse values or
a tight grant can rule it out without changing the exact comparison.
Dictionary positions stay local to the batch that established them.
Selected join views still check values in match order.

The [packed Vortex control](../../shardloom-vortex/src/local_primitive_relational_unary_packed_tests.rs)
reads 8,192 rows in four batches. The earlier inline table used 512
entries per batch. The pair directory uses 77 positions per batch
for ten integers and six labels, including the NULL positions.
Both observed 240 insertions, 7,952 hits and 60 owned keys. The
improvement established here is smaller retained state. The earlier
table had no extra misses on this input. Separate [boundary tests](../../shardloom-vortex/src/local_primitives/native_relational_key_cache_inline_tests.rs)
exercise signed extremes, changes after the sample, NULLs, allocation
denial and cancellation. These are work and correctness checks.

### Sharing a complete set and its filtered subset

When an aggregate consumes the entire set, the two sides of a local
`INTERSECT` or `EXCEPT` can represent the same input and a filtered subset
of that input. Binding first checks both scans, their schemas, direct
projections, source identity, predicate and any replay obligations. A
matching URI alone cannot establish this relationship.

Group on every left key before applying the selection. The ordinary
filtered count records how often each group passed the predicate. Keep a
group for intersection if the count is positive and for exclusion if the
count is zero. Null comparisons are unknown and do not increment the
count. A duplicate whose first qualifying row arrives late still keeps
its earliest left position. The private count and predicate columns leave
the plan before the outer aggregate sees the keys.

This proof admits integer keys and one direct signed or unsigned 64-bit
comparison. Exclusion also admits text and binary keys because the
ordinary operation already retains matching and surviving distinct keys.
Intersection keeps variable-width keys on the original plan. The estimate
charges every row as a possible group before replacing either scan.
Actual group state, keys and output keep their individual memory charges.

An engine-owned columnar descriptor with exactly these two uses can
release its replay requirement. Stored Vortex inputs use the bound file
generation. Both retain the original completion and replacement checks.
One-shot producers, spill plans, changed fields, additional retained
definitions, early consumers, different sources and insufficient memory
keep their existing execution contract.

The [whole and subset UNION trial](../benchmarks/parquet-arrow-2026-12-21/held-set-consumption/README.md)
used this relationship to reduce both kinds of union. Only a complete
grouped count can replace both streams of occurrences with counts.
For a nullable argument, each occurrence with a null argument contributes
zero. The [30 scan pairs](../benchmarks/parquet-arrow-2026-12-21/held-set-consumption/scans.csv)
show that IPC still replayed every case in that trial.

The [retained implementation](../benchmarks/parquet-arrow-2026-12-21/indexed-set-input/README.md)
resolves the physical input columns of both sides before the shared
consumer asks for a row estimate. An eligible IPC file supplies exact
batch lengths through its existing header reader. Charge the coordinates
to the bound source and count header reads once. Ordered workers can
borrow the same positions and workspace estimate. Execution still checks
the file generation. A missing directory or an unindexed stream gives no
new cardinality proof. A denied grouping estimate keeps both occurrences
and the original replay requirements.

For a distinct union, the left input contains every key. Group on all
those keys and keep the predicate in the checked projection. For a grouped
`COUNT` over `UNION ALL`, add the ordinary count and the count filtered
by the right predicate. Preserve the argument in both measures. Refuse
the rewrite if a consumer can observe branch order or if a direct input
field would be lost. The [60 scan pairs](../benchmarks/parquet-arrow-2026-12-21/indexed-set-input/scans.csv)
include all four operations across five input forms. Each of the twelve
IPC set requests now delivers exactly one whole input.

### Reusing an exact decision within a set input

For `INTERSECT` and `EXCEPT`, the
[shared set owner](../../shardloom-vortex/src/local_primitives/native_relational_set.rs)
finishes the right set before seeing any left row. A second occurrence
of a complete left key cannot contribute to the output. Either the
right set has already ruled it out or the earlier occurrence has
claimed its first position. Keep that position in the same batch
cache used for grouping. Only a grouping operation can request the
map of input rows to output ordinals.

The [identity check](../../shardloom-vortex/src/local_primitives/native_relational_key_cache.rs)
still resolves the key at each position. If a cache entry is missing,
has been replaced, or cannot represent a key, consult membership again.
A dictionary code needs the original validity and codebook and cannot
cross a batch boundary. A hash computed for the right set can locate
candidates in the output set under the same NULL policy. Each index
checks its own candidates for equality. Plain text and binary values
still undergo full validation before any lookup.

In the [set controls](../../shardloom-vortex/src/local_primitives/native_relational_set_inline_cache_tests.rs),
1,025 alternating labels require two right-side probes and one output
insertion for either operation. The other 1,023 rows reuse their first
decision. Two dictionaries reuse the same codes for different labels,
including repeated labels under distinct codes. A bad code after 1,024
rejected rows must still fail before publication. The controls measure
work and check values, order and ownership.

### Keeping the group index in the integer key space

A high-cardinality count needs an accumulator for every distinct key.
It does not need a second copy of each key as a hash. Use one
membership index and one first-seen ordinal sequence throughout
grouping, partial merge and distinct set operations.

For one or two integer columns, use the Vortex physical values and
validity of retained batches to bound the space of exact keys. Reserve
a separate position for each nullable field's NULL, independently of
all signed and unsigned values. The product of the bounds must fit
both the live grant and a limit relative to the number of distinct
groups. A multi-column slot compares the complete key by construction.
Only complete integer keys with NULL equality can use this storage.

The [directory](../../shardloom-vortex/src/local_primitives/native_relational_set_integer.rs)
uses the same typed slices and validity masks as the other numeric
consumers. Bind each incoming batch once after checking the domain,
including retained keys during a rebuild. A filtered set can lend the
same slices to both membership and insertion. Each index still maps an
exact value to its own bounds. A hit on the right cannot supply the
ordinal on the left. No input view survives the call.

The [directory controls](../../shardloom-vortex/src/local_primitives/native_relational_set_integer_tests.rs)
check sliced validity and reversed inputs for all eight integer widths.
An input with 8,194 positions, NULLs, holes and repeats uses one
binding across two directories that start at different minima. Check
first-seen output separately for a required match and a required miss.

The first completed batch of an unfiltered parallel `COUNT` can provide
a stronger reason to review storage. For one integer key, require at
least 1,024 groups and no more than one repeat per eight input rows.
The [scan](../../shardloom-vortex/src/local_primitive_relational_scan_parallel.rs)
supplies the selected source population divided across admitted ranges.
Use at most one hash and one bucket per estimated row for this review.
The estimate cannot certify a value or predict the number of groups.

The [directory](../../shardloom-vortex/src/local_primitives/native_relational_set_integer.rs)
waits for the next batch. It checks the union of its bounds and the
first batch's retained keys before allocating. The original hash table
remains live until every ordinal passes. A 4,096-key ordered block
delivered in two 2,048-row batches exposed the cost of building on
the first half alone. The second half exceeded those bounds and the
new directory was immediately discarded. The revised review includes
both halves and keeps the original slot limit, headroom, reservation
and cancellation checks.

A partial with no further input releases its pending allowance before
merging. Filtered, joined and serial input, other aggregates and later
growth retain the ordinary capacity rule. The
[stored control](../../shardloom-vortex/src/local_primitive_relational_aggregate_tests.rs)
checks all 4,096 groups including one with no present values. The
[merge control](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_count_weights_tests.rs)
checks every ordinal and count after overlapping ranges combine.

Change representation only between batches. Build the replacement
with both generations charged, check all retained keys against their
first-seen positions, and drop the old storage only on success. Expand
a growing edge geometrically if the new bounds still fit. A sparse
outlier or incompatible storage requires rebuilding ordinary membership
from the unique retained rows before processing that batch.
Never replay aggregates or inputs. Keep the existing selection,
publication and merge loops. A hash required by a sparse merge can be
derived from its original typed key in place.

The Vortex-first decision is `implement_shardloom_kernel` for the
mapping of validated integer coordinates to stable aggregate ordinals.
Vortex owns the arrays and their masks. The mapping is private to one
operator and cannot establish source-wide absence or eliminate an
unseen group. No request syntax, file format or query name selects it.

[The membership controls](../../shardloom-vortex/src/local_primitives/native_relational_set_integer_tests.rs)
check the complete ordinal sequence over 8,194 new or repeated keys
after the first population. The hash representation needed 8,194
lookups on that batch. The integer directory needed none. The tests
also check signed and unsigned limits, nullable pairs, refused growth,
an extreme later key, partial remapping and sparse domains. These
counts describe work and do not measure elapsed time.

### Grouping on plain fields and dictionary pairs

The file compiler used to replace a plain grouped sum on Vortex with
a separate group map. The December 15 observations
identify that map for both a one-key and a two-key sum. Ten new [public controls](../../python/tests/test_native_grouped_state_binding.py)
reproduced it on all five interfaces. Each answer was correct. Arrow IPC
and Parquet batches already used the
[bound aggregate](../../shardloom-vortex/src/local_primitives/native_relational_aggregate.rs).

For a resident reduction over plain fields, including renamed fields,
the [compiler](../../shardloom-vortex/src/local_primitive_relational_provider_plan.rs)
now consults the [same measure rule](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_typed_state.rs)
as the bound operator. The scan still prunes and projects physical
fields. Group identity, measure state, HAVING, ordering and output
stay in the bound pipeline. A missing grant, invalid row or cancelled
execution does not retry on the other implementation. Count-only file
kernels for COUNT(*), scalar footer answers, transformed file expressions,
distinct-specific kernels and explicit spill keep their own admission
conditions. Grouped counts of a column continue to use shared state.

The [key directory](../../shardloom-vortex/src/local_primitives/native_relational_key_cache.rs)
can combine small integer ranges and resident dictionary positions.
One or both keys can use a dictionary. Each field reserves a NULL slot.
The combined limit remains 512 slots and at most a quarter of the rows.
Only the exact index can establish a group. Two codes for the same label
may point at one group. The directory expires with the batch, even
when the next dictionary has the same size. Mixed borrowed sources use
logical values across dictionaries.

A Boolean key can also borrow the original Vortex bit view and its
validity mask. Three logical slots keep NULL, false and true distinct.
A column of type Null needs only one. The same [key directory](../../shardloom-vortex/src/local_primitives/native_relational_key_cache.rs)
handles single fields and bounded pairs. The minimum allocation is
eight positions. There is no sample of the input and no separate
Boolean grouping operator. The exact index still establishes each
first group. Changing the source batch retires every association.

No code is sampled to admit the directory. The lookup reads fields
in key order after selection. For a membership test where NULLs never
match, a missing first key leaves an invalid second code unobserved.
With NULL equality or a present first key that code must still fail.
[Set controls](../../shardloom-vortex/src/local_primitives/native_relational_set_cache_tests.rs)
exercise both key orders, changing dictionaries, binary keys, aliases
and NULLs. [Windows](../../shardloom-vortex/src/local_primitives/native_relational_window_order_tests.rs)
project the partition columns in either order, even with another
ordering key between them. Stable peer order and group membership
continue across dictionary boundaries.

For [8,192 stored rows](../../shardloom-vortex/src/local_primitive_relational_dictionary_exposure_tests.rs)
each batch of 2,048 combines ten integer values with six dictionary
positions. The directory reserves 77 slots, including one NULL slot
per field. Both ordinary grouping and grouping on LOWER use 60 first
visits per batch and 7,952 hits across the four batches. The first
produces 60 logical groups. The second produces 50 because two labels
become equal. Independent sums cover every group, including NULL.
The [projection control](../../shardloom-vortex/src/local_primitive_native_file_scan_evidence_tests.rs)
keeps both required physical fields and reads each row once. The
sum alias appears only in the result. The [numeric checks](../../shardloom-vortex/src/local_primitive_relational_provider_group_tests.rs)
distinguish integer extrema from rounded sums and averages around
`2^53`. They check admission pressure, cancellation, source order,
repeated consumption, restoration of the memory grant and the original
result types. These observations measure work and correctness.

### Keeping separate dictionaries inside one scan batch

A physical read can span two stored dictionaries even when the request
asks for one column. The [Vortex reader](../../vendor/vortex-layout/src/layouts/chunked/reader.rs)
then returns a chunked array. Lifting a shared Vortex dictionary is safe
when the value arrays have one identity. Adjacent reads can name entirely
different values with code zero. Neither the type nor the width proves
that two dictionaries have the same meaning.

The [shared key owner](../../shardloom-vortex/src/local_primitives/native_relational_keys.rs)
recognizes direct resident dictionaries before requesting flat views.
It [checks each local code interval](../../shardloom-vortex/src/local_primitives/native_relational_selected_dictionary.rs)
against that dictionary before assigning any new position. This matters
when a bad code would otherwise point into a later dictionary. Only
plain host integer codes and host variable-width views with plain
validity qualify. Text must already have a UTF-8 proof. Empty leaves add
no positions. Mixed shapes, deferred providers, large collections of
chunks and domains over half the row count keep ordinary native preparation.

[Independent dictionaries](../../shardloom-vortex/src/local_primitives/native_relational_chunked_dictionary.rs)
keep disjoint positions. A single shared allocation needs no extra
value views. Otherwise the [admitted Vortex builder](../../shardloom-vortex/src/native_provider_chunked.rs)
joins the views and validity while retaining long payload buffers.
The new domain cannot inherit the source population's statistics.
The narrowest unsigned width that holds every position carries the
remapped codes. Their owner retains the original source credit.
Expression evaluation, grouping, ordering, hashing and on-demand
hashing all use those same checked values.

In the [stored length and ordering check](../../shardloom-vortex/src/local_primitive_relational_provider_temporal_order_tests.rs),
the same 8,192 logical rows arrive in four batches. With two 1,024-row
leaves per batch the old path made 6,553 row calls. The new path makes
32 dictionary calls and zero row calls. With one 2,048-row leaf per
batch it still makes 16 dictionary calls. Both forms validate the full
ordering input and retain 36 positions for the limit and offset.
[Raw and lowercased groups](../../shardloom-vortex/src/local_primitive_relational_dictionary_exposure_tests.rs)
keep four scan batches while reversing the second dictionary inside
each batch. Each two-dictionary directory has 143 slots and the four
batches reuse 7,752 lookups. Every sum agrees with an independent
accumulation on the original values.
[Independent key controls](../../shardloom-vortex/src/local_primitives/native_relational_chunked_dictionary_tests.rs)
compare text, arbitrary bytes, null codes and null values against the
flat result. They check the 256-position width boundary, cancellation,
pressure and the lifetime of producer credit. These checks record
work and answers after the December 15 timing pass.

### Reusing a build dictionary across match frames

After the number of matches reaches the size of a build column, the
next frame can bind a compact position buffer to each resident Vortex
dictionary. Repetition justifies checking for reuse. It proves nothing
about which rows matched. Every frame still checks its own positions,
including missing rows from outer joins.

The build owner admits unsigned, unpatched packed codes only when every
possible code has a label. It verifies each label buffer and its validity
before publishing the complete set of segments once. It never opens a
cold shared value for this purpose. A missing proof or insufficient
space leaves the original selected values in charge. Existing frames
keep their own selections when another worker publishes the buffers.

In the [two-segment check](../../shardloom-vortex/src/local_primitives/native_relational_match_dictionary_tests.rs),
four frames of 1,024 matches use selected values. Starting with the
fifth, they reuse the packed positions and resident labels. Each
segment keeps its own ordering. The [grouped join check](../../shardloom-vortex/src/local_primitive_relational_join_aggregate_range_tests.rs)
compares inner, left and full joins on one and four workers. It keeps
missing rows distinct from empty text. On one worker each join binds
the build dictionary once and borrows at least half of its matched
rows. These checks measure work and answers.

### Binding validated join keys to one match frame

Once the column checks finish, the [match frame](../../shardloom-vortex/src/local_primitives/native_relational_match_keys.rs)
borrows the two key views that the existing lookup cache can use.
Hashing, equality, the next probe and first-seen group output keep
those views until the frame ends. Each borrowed view still uses its
own row positions. A selected value already uses match order. A wider
key keeps every remaining field in order, without reserving a second
position vector. These rules apply to all admitted input formats.

The [IPC grouped join](../../shardloom-vortex/src/local_primitive_relational_source_demand_source_aware_tests.rs)
uses four fact batches and two build batches. It distinguishes empty
text, long labels and Unicode, and combines missing rows with stored
NULLs. Resolving the original columns on demand required 12,316 lookups
over eight match batches. The check permits at most four per batch on
one lane. It also checks all 16,384 match rows against the same answer
on four lanes. The [key tests](../../shardloom-vortex/src/local_primitives/native_relational_match_dictionary_tests.rs)
cover a third column that breaks a tie, a changed dictionary and a
previously selected frame that remains live through publication.

### Repeated integer contributions to DISTINCT measures

One aggregate already binds each group to a stable ordinal, including
the NULL group. Its input and remapped partials both submit the pair
of that ordinal and the original value to the same exact set. A narrow
integer domain can reuse [row coverage](../../shardloom-vortex/src/local_primitives/native_row_coverage.rs)
to remember which of those pairs the set has accepted. Only a confirmed
repeat can skip the ordinary probe. First occurrences still go through
the exact set and publish the original value in source order to the
existing COUNT, SUM or AVG state.

The [set owner](../../shardloom-vortex/src/local_primitives/native_relational_set_distinct.rs)
bounds coverage by the live grant and incoming rows. A NULL measure
contributes nothing. Larger group ordinals, late outliers and an
unavailable grant keep the ordinary exact probe. Coverage holds no
source buffers and cannot travel to a different set. Remapped partials
keep the normal merge contract. This grants no new parallel merge,
floating-point reassociation or spill behavior.

### Counting repeated values in resident quantiles

The December 15 median requests at positions 534, 585 and 703 each
group one million rows by two keys and replace null observations with
zero. The [generator](../../benchmarks/traditional_analytics/query_surface/datasets.py)
limits these inputs to 100 key pairs and 2,001 integer values per pair.
That bounds the number of distinct group and value combinations at
200,100. All three observations used resident state.

The [aggregate](../../shardloom-vortex/src/local_primitives/native_relational_quantiles.rs)
shares an input and filter across compatible quantile levels. Its
[rank index](../../shardloom-vortex/src/local_primitives/native_order_statistic.rs)
stores [integer frequencies](../../shardloom-vortex/src/local_primitives/native_order_statistic_integer.rs)
in groups of sixteen consecutive values. The quotient orders each node.
The remainder selects one of sixteen inline counters. For example, −1
occupies the last counter before the node beginning at zero. Sparse
gaps between groups require no storage. The median inputs above span
at most 126 such blocks per key pair, or 12,600 nodes overall.
Decimal128 observations share a node only for identical values of the
same type.

Every observation passes the original validation. An existing node
updates its frequency and the subtree counts without a rotation.
The root must admit one more observation before any counter changes.
If one counter reaches 65,535, its exact value is the node weight
minus the other fifteen counters. Before a second counter reaches
that limit the node reserves one block of 64-bit counters, restores
the first count and applies the update. A denied reservation leaves
all prior values and weights intact. Selection uses the rank within
the node to recover the exact value. The existing quantile levels and
interpolation still choose both endpoints.

Only aggregate values can use that representation. Floating observations
retain their individual bits and ordinals even when comparison treats
them as equal. Moving frames and ordered collections still need each
ordinal for removal and gathering. Ordered spill keeps its count and
endpoint algorithm. The [earlier append-only experiment](native-performance-batch-2026-10-31.md)
remains retired. The same balanced index still owns rank selection.

An [independent sorted reference](../../shardloom-vortex/src/local_primitives/native_order_statistic_tests.rs)
checks every rank of 65,537 interleaved observations retained in 183
nodes. A second test checks 41,027 observations across five groups at
both integer limits and beyond exact float precision. The 2,560
distinct values occupy 160 nodes. Separate pressure tests check
cancellation, refusal and retry for new nodes and for two very frequent
values in a single node.
A [Vortex query](../../shardloom-vortex/src/local_primitive_relational_quantile_tests.rs)
checks six reductions across 13 groups, 136,448 non-null observations and
3,328 nulls under an 8 MiB grant. These are resource and correctness
checks. The recorded benchmark predates this change.

### Packing repeated integer ranks after a dense sample

Resident median and quantile levels already share a frequency index.
A further candidate targets updates to that same tree. After 512 valid
integer observations, walk the root once. If at least three quarters
of a contiguous range of 64 through 160 blocks are occupied and memory
allows, put its sixteen-counter blocks in [one ordered range](../../shardloom-vortex/src/local_primitives/native_order_statistic_dense.rs).
The index leases the entire range before replacing any node. The old
children return to the arena's free list. Resource denial leaves the
existing tree in place. These thresholds are admission heuristics.

Each incoming integer inside the range updates one bucket and its weight.
The same tree can admit remote keys on either side, without growing the
range across gaps. Selection locates both endpoints in one pass over
block weights when possible. Identical ranks share a selected value.
The aggregate still applies its original interpolation and precision
policy. Float ordering, decimals, ordered spill and retractable frame
ordinals remain with their current owners.

[Rank tests](../../shardloom-vortex/src/local_primitives/native_order_statistic_dense_tests.rs)
compare every adjacent pair with an independent sort across interleaved
groups, both integer limits, empty interior blocks and distant tails.
[Grouped tests](../../shardloom-vortex/src/local_primitive_relational_quantile_tests.rs)
count admitted blocks, direct updates and selection visits separately.
The cost of promotion, memory growth and the sparse controls must be
included in a complete comparison.

### Emitting complete group ranges

The [grouped result builder](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_output.rs)
receives a dense interval of completed group ordinals. First occurrence
determines each ordinal. The [retained table](../../shardloom-vortex/src/local_primitives/native_relational_gather.rs)
locates the two endpoints directly, even when a batch crosses segments
of different lengths. An arbitrary position list still has to establish
that it is consecutive before it can use this operation.

A non-null UInt64 `COUNT` or `COUNT(DISTINCT)` binds its state slot once
per output column. Aliases read their canonical slot. The same result
allocator accepts [paged counts](../../shardloom-vortex/src/local_primitives/aggregate_dense_pages.rs),
interleaved counts and ordinary aggregate state. It checks cancellation
between blocks of at most 1,024 rows. A delivered column has its own
credit and remains readable after the caller releases the group state.

The [complete-value checks](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_compact_tests.rs)
observed 65,536 redundant position checks and 65,536 scalar count
conversions for 65,536 groups. With two counts over 8,193 groups, the
respective counts were 8,193 and 16,386. Both checks now require zero
for each operation and the full number of typed result values. Separate
controls cover nullable input, filters, changing dictionaries, repeated
groups, a short final page and [merged distinct aliases](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_distinct_merge_tests.rs).
These observations cover output work only.

### Reusing exact partition membership

A [window](../../shardloom-vortex/src/local_primitives/native_relational_window_group_order.rs)
checks the complete partition and order keys first. A single partition
specification can defer text and binary hashing until an exact lookup
needs the hash. Keys shared with a moving distinct aggregate or several
partition specifications retain their prepared hashes. Validation still
covers the whole key domain.

When groups are interleaved, only partition columns enter the same
[identity cache](../../shardloom-vortex/src/local_primitives/native_relational_key_cache.rs)
used by grouping and duplicate selection. The exact index proves the
first occurrence of each identity. Directory entries expire at the
batch boundary, including changes of dictionary codes. Counts establish
the output interval of each group. A stable scatter records each original
row once, so the window can order each group without a linked list of
duplicates. All temporary reservations precede changes to the original
ordinals. A declined reservation leaves those ordinals available for the
ordinary native sort.

[Partition and peer boundaries](../../shardloom-vortex/src/local_primitives/native_relational_window_peers.rs)
come from the sorted sequence. With validated resident keys the reader
can check the extent of a long equal run by widening the interval, then
searching only its last part. Stored runs and fallible comparisons keep
their original sequential visits. The [operator controls](../../shardloom-vortex/src/local_primitives/native_relational_window_order_tests.rs)
cover reversed and tied keys, nulls, dictionary aliases, pressure,
nonadjacent partition columns and the last valid position.
[Public requests](../../python/tests/native_optimization_breadth_cases.py)
combine a reverse order with nullable partitions and long ties on Vortex,
Parquet and Arrow IPC through all five surfaces. These checks concern
work and correctness. The December 14 timing pass predates this change.

### Carrying order through stable partitioning

When an interleaved window has one integer order key, the
[shared order owner](../../shardloom-vortex/src/local_primitives/native_relational_order_source.rs)
can check consecutive values in their original buffers. All values must
be present. Both ascending and descending checks include the boundaries
between blocks and batches. Equal keys are safe because the scatter
retains original row order. A stable subsequence of an ordered source is
already ordered. The window records the same existing-order decision for
each such partition without looking up each scattered pair again.

If the full integer sequence runs strictly in the opposite direction,
visit the membership coordinates backwards during the same scatter.
A strict check at every block and batch boundary proves that no tie
can change relative order. Each affected partition still records a
decline for reuse of the original order. This evidence belongs to
the current input and order key. A repeated value rules out the
reverse traversal even at the last batch boundary.

A missing value, inversion or unsupported domain leaves the ordinary
partition comparisons in place. Validation and the NULL policy still
precede the scatter. The [window tests](../../shardloom-vortex/src/local_primitives/native_relational_window_order_tests.rs)
compare every position against an independent stable sort. In the
13-partition case, only the original input and group heads need the
general order check. A single inversion brings back all 13 local checks.
The [public control](../../python/tests/native_optimization_breadth_cases.py)
combines a four-row moving sum and a 31-row ordered result through five
interfaces on three formats. These checks measure work and correctness.

### Sorting a bounded integer key with stable ties

After the full order owner checks comparison domains, null handling and
input direction, a disordered single integer key can use a
[stable counting sort](../../shardloom-vortex/src/local_primitives/native_relational_order_histogram.rs).
Use the same proof for ordinary full sorts, unpartitioned windows
and stable partition scatter. A limit or an arbitrary selection does
not grant permission to include new rows. The owner still decides
which rows need materialization.

Admission requires at least 512 rows, complete coverage by the original
numeric owners, one physical type, a row count that fits a 32-bit cursor
and a nonempty interval no wider than that count. The optional histogram
uses one charged cursor per value plus a separate NULL cursor. Check
optional headroom before reserving. A refusal leaves the input
permutation intact. The counters become bucket starts
in key order. Rows enter each bucket in original order in both directions.
If a window also needs partitions, the existing membership coordinates
become destinations only after every bucket has been filled. The grant
expires before evaluating frames or publishing output.

### Keeping window output in source order

A resident window computes in partition order and returns rows in input
order. The [window operator](../../shardloom-vortex/src/local_primitives/native_relational_window.rs)
uses explicit indices for nullable navigation and other selections that can
change row order. A carried input field uses the bounds of its contiguous
range. The [shared gather](../../shardloom-vortex/src/local_primitives/native_relational_gather.rs)
can keep an entire integer buffer under the same ownership check as a join
probe. Partial ranges still copy and validate the selected values. A window
returning only row numbers needs neither a source field nor a gather index.

The [window tests](../../shardloom-vortex/src/local_primitives/native_relational_window_partition_tests.rs)
check delivery under a fixed memory grant and distinguish ordinary projection
from nullable navigation. The [two-stage public cases](../../python/tests/native_optimization_breadth_cases.py)
check input detachment independently of output selections. Batch readers
still release their input owners before advancing. These are correctness
and work checks. They establish no engine-time result.

### Moving values through a resident window

In the December 15 observations, three forms of the same request
partitioned a nullable value by group, summed the current row and
three preceding rows, and kept the first 31 rows in result order.
[Window ordering](../../shardloom-vortex/src/local_primitives/native_relational_window_group_order.rs)
and the final prefix solve different problems. A small output limit
does not allow an early stop in an unordered window input.

[Frame traversal](../../shardloom-vortex/src/local_primitives/native_relational_window_shared.rs)
now handles single functions, compatible neighbors and a companion
that needs separate evaluation to preserve the first error. A resident
partition and a stored partition both use the same
[state update](../../shardloom-vortex/src/local_primitives/native_relational_window_frame_state.rs).
The primary produces the summary needed by compatible statistical
functions. Exact sums still remove departures before adding arrivals.

A short resident ROWS frame ending at the current row can reuse an
[observation](../../shardloom-vortex/src/local_primitives/native_relational_window_frame_input.rs)
for SUM or AVG, including compatible counts. Only an exact match of the
partition position and key can supply a value. The original NULL, float
bits or decimal coefficient crosses the same validation and arithmetic
boundary. The optional reservation covers one live frame, at most
4 KiB. Insufficient credit, a frame without departures, other frame
units and exclusions leave the original row access in place. The
reservation ends before any companion is evaluated separately.

[Result assembly](../../shardloom-vortex/src/local_primitives/native_relational_window_output.rs)
uses a validity bitmap for nullable floating and decimal values as it
restores input order. A replacement clears any previous validity bit.
The 8,197-row floating control reserves 66,601 bytes for values and
validity, compared with 131,152 for an array of optional doubles on
the test host. This counts temporary output storage alone. Batches
own their delivered values. The window still retains its input.

In the [interleaved partition test](../../shardloom-vortex/src/local_primitive_relational_window_frame_tests.rs),
8,197 arrivals and 8,145 departures over 13 partitions previously
borrowed 16,342 rows. The same computation now borrows 8,197. Both
plan forms validate all ordering rows and agree with the independently
computed 31 winners. [Public cases](../../python/tests/native_optimization_breadth_cases.py)
check ordering, results, schema and input ownership for 1,031 rows
across five interfaces on Vortex, Arrow IPC and Parquet. These are
work and correctness observations only.

### Finalizing exact window totals

SUM and AVG use the same [reversible total](../../shardloom-vortex/src/local_primitives/native_float_total.rs)
as a window moves. Integer and finite floating values contribute to
one signed [coefficient](../../shardloom-vortex/src/local_primitives/native_float_coefficient.rs)
in units of the least positive subnormal. Its 34 words still cover the
full range. An observation supplies at most two words. The accumulator
tracks the first and last nonzero words and propagates a carry or borrow
as far as needed, including gaps and a change of sign. A failed update
leaves the original state intact.

[Frame finalization](../../shardloom-vortex/src/local_primitives/native_relational_window_frame_state.rs)
borrows the only populated interval when it can. Exclusions that leave
several populated intervals combine them in their original order. This
applies to both floating and decimal totals. The decimal output scale
and rounding policy still belong to the decimal reducer.

For floating output, [rounding](../../shardloom-vortex/src/local_primitives/native_float_rounding.rs)
uses 53 significant bits, the next bit, and evidence of any lower
remainder. A sum needs no division. For a mean, powers of two move the
binary point. The remaining odd divisor is at most 64 bits, so the
numerator needed to recover 54 quotient bits fits in 118 bits. A single
integer division suffices. Discarded bits and a nonzero remainder still
distinguish an exact tie from a value just above it.

In each plan form of the [rolling sum control](../../shardloom-vortex/src/local_primitive_relational_window_frame_tests.rs),
8,197 frame results used to require 24,591 interval merges and 257,244
wide division steps. Both counts are now zero. The 14,128 nonzero
integer updates each change one coefficient word in this fixture.
Both plans still return the same 31 winners. The
[midpoint tests](../../shardloom-vortex/src/local_primitives/native_float_rounding_tests.rs)
check the values immediately below, at and above a tie across every
finite exponent, including the transition to overflow. These checks
measure work and verify results. The change came after the December 15
shared execution comparison.

The next revision also keeps each observation in place when the
coefficient has a spare carry word. A finite value needs at most 2,098
bits, so even the largest new term leaves that word free for a carry.
A full coefficient, a last removal that must prove the total empty,
and a merge still use a private copy until all checks succeed. Rounding
uses the known first and last occupied words. The lowest occupied word
decides whether discarded bits are nonzero.

[Interval updates](../../shardloom-vortex/src/local_primitives/native_relational_window_frame_state.rs)
skip empty intervals and intervals wholly covered by their counterpart.
Departures still precede arrivals, even when a calendar boundary moves
backwards. In each form of the same rolling sum test, the number of
staged observations fell from 14,196 to zero. Interval differences fell
from 49,182 to 16,342 for 8,197 arrivals and 8,145 departures. Tests
also cover saturated storage, a final removal with the wrong value,
cancellation down to the smallest subnormal, and rounding to negative
zero. These work counts came after the December 16 integer range run.

### Exact whole numbers in moving totals

The four-row sum in the five-million-row Arrow IPC input has 4,249,748
present observations. The final four rows in each of ten partitions
hold 36 present values. Every other present value leaves the frame
once. That implies 8,499,460 updates, including 4,224 zero updates.
The inputs are signed integers between −1,000 and 1,000. Every partial
frame stays between −4,000 and 4,000, even after removing departures
before additions. These are bounds from the input columns and the
frame definition. No timing or cardinality estimate decides the result.

The [same moving total](../../shardloom-vortex/src/local_primitives/native_float_total.rs)
can keep its numerator in whole units while its magnitude stays at or
below 2⁵³. Every integer in that interval is exactly representable in
binary64. A mean can divide once when its count is also exact. A larger
divisor still requires rounding the original rational value.

A mixed finite observation or a larger magnitude moves the
[numerator](../../shardloom-vortex/src/local_primitives/native_float_numerator.rs)
to the existing 34-word coefficient before applying the update. The
first conversion is exact because an integer unit occupies bit 1,074.
The reserved frame always includes that space. Removal, merge and
nonfinite participation retain their existing checks. Compare result
bits with a forced wide coefficient at both boundaries and keep the
independent rational fixtures for the general case.

### Carrying the same rows through retained operators

[Retained input](../../shardloom-vortex/src/local_primitives/native_relational_gather_segments.rs)
can occupy consecutive batches even when the selected rows are out of
order. Once each batch in a span has contributed a row, the
[shared take](../../shardloom-vortex/src/local_primitive_relational_take.rs)
can address the span relative to its first row. A jump over an untouched
batch requires an explicit set of contributing batches. The smaller of
the source batch count and the requested row count bounds that set.
[Gather tests](../../shardloom-vortex/src/local_primitives/native_relational_gather_tests.rs)
cover both shapes, including a skipped batch larger than 65,536 rows.

Windows, scalar subqueries and both sides of a [join](../../shardloom-vortex/src/local_primitives/native_relational_join.rs)
can keep a missing or present source position in one machine word. A
present position is one-based in this mutable storage. Converting it back
to the zero-based source coordinate precedes bounds checks. Persisted
ordinals retain their declared widths and validity. Windows still reserve
space for a possible sort before proving the input order. The navigation
test checks retained state separately after a reverse view releases that
reservation.

A caller that already has a contiguous range lends a bounded Vortex view
to the [payload copy](../../shardloom-vortex/src/local_primitives/native_payload.rs).
The copy detaches the selected values before delivery or eviction. No list
of row numbers is needed to name the same rows again. A nonnullable record
with every parent present also needs no row-sized parent mask.
A filtered aggregate still carries its chosen rows and original ordinals.
Joins, subqueries and windows [project retained fields](../../shardloom-vortex/src/local_primitives/native_relational_records.rs)
under the original parent validity. Windows preserve unobserved values until
the selected result is due for validation.

[Stored window lookups](../../shardloom-vortex/src/local_primitives/native_relational_window_gather.rs)
read the same held blocks for both kinds of selection. A contiguous request
can cross several blocks in source order. Explicit navigation requests can
repeat rows, supply missing positions or reverse the order. Those requests
group reads by block and restore the requested order before validating the
values. Positions already in storage order need no restoration indices.
An [as-of join](../../shardloom-vortex/src/local_primitives/native_relational_asof_spill.rs)
prepares the order at its first requested right field and reuses it for
the remaining fields of that batch. A cached block still has to pass
the storage checks.

The [spill checks](../../shardloom-vortex/src/local_primitives/native_relational_spill_sizing_tests.rs)
force eviction and read the returned values after the store is gone. The
[record checks](../../shardloom-vortex/src/local_primitives/native_relational_records_tests.rs)
cover masked parents, hidden nonfinite values, repeated positions, empty
projections and refunds after denial.

### Missing values and contiguous nested children

An empty join side, a gap in a time grid or a missing scalar result can
require a typed column of NULLs. The [payload copier](../../shardloom-vortex/src/local_primitives/native_payload.rs)
carries a missing extent through the same traversal as a populated column.
It still constructs every required child with its declared type. A
nonnullable child under a null parent gets an unobservable default.

[Generated coordinates](../../shardloom-vortex/src/local_primitives/native_payload_coordinates.rs)
preserve one consecutive interval, including a nonzero start in a list
view. A gap, overlap, reversal or mixture of missing and present positions
requires explicit coordinates. Fixed-size lists keep the expansion grant
and their full child count. Only variable lists need offset buffers.
Retained one-row results are visited in order. An entirely missing set
needs no array of source handles, and a complete set needs no identity
index before the final copy.

The [tests](../../shardloom-vortex/src/local_primitives/native_payload_missing_tests.rs)
exercise narrow grants, real holes, late failures and cancelled visits.
They also check hidden nonfinite elements, stable output ownership and
the separate fixed-size expansion limit.

### Keeping selected coordinates through the output copy

A request may use the same rows for several columns. The [native take](../../shardloom-vortex/src/local_primitive_relational_take.rs)
records the source extent, proves a consecutive run or builds a single
checked gather. A slice borrows the source until the ordinary result
owner has copied the selected values. Original order, repeated positions
and missing values still matter. A three-row output can refer to the
last row of a million-row input.

The [truth mask](../../shardloom-vortex/src/native_mask.rs) used by the
source reader also serves the [expression evaluator](../../shardloom-vortex/src/local_primitives/native_relational_expression.rs).
Both can keep a valid Boolean buffer and apply nulls or an earlier
selection during a single credited pass.

The [coordinate builder](../../shardloom-vortex/src/local_primitives/native_relational_indices.rs)
chooses the smallest of three unsigned widths that can address the full
source. Through 65,536 rows it uses 16 bits. Through 4,294,967,296 rows
it uses 32 bits. Larger sources keep 64 bits. The [local selection](../../shardloom-vortex/src/local_primitive_relational_selection.rs)
and stable window partition membership use the same rule before reserving
memory. A sparse selection cannot shrink the required address range.
Typed gathers write directly to the final Vortex primitive and validity
buffers. Logical ordinals, list lengths and offsets keep their declared
widths. Numeric, text dictionary and nested gathers
read the same admitted [host positions](../../shardloom-vortex/src/local_primitives/native_payload_rows.rs)
without expanding them into a second index. Deferred positions still
require validation before reading source values.

[Native controls](../../shardloom-vortex/src/local_primitives/native_relational_position_tests.rs)
check byte counts, values and ownership across both width boundaries and
a streamed result split into three deliveries. The [Parquet control](../../shardloom-vortex/src/universal_format_io/demanded/early_filter_tests.rs)
pairs two batches of selected keys with three different payload boundaries.
A complete sequence of staged keys needs no identity index. A mask with
gaps still needs exact survivor coordinates.

The builder also keeps its bounds check and the validity mask with the
immutable positions. It records identity while generating the values.
Having as many positions as input rows is insufficient. A copy still
checks its source length, output nullability and every required value.
Provider positions supplied without that proof retain ordered validation.
The [payload controls](../../shardloom-vortex/src/local_primitives/native_payload_validation_tests.rs)
exercise both contracts, including a changed extent on which the same
individual positions would still fit.

In the [match control](../../shardloom-vortex/src/local_primitives/native_relational_matches.rs),
five hidden fields use one selection of ten rows. They include a dictionary,
a decimal, a list and a struct. Previously the fields repeated 50 position
checks. They now borrow the same ten positions. The list's elements keep
their own coordinates. A selected invalid float still fails. An invalid
source index still fails before the gather observes a payload.

The same check used to repeat 16,386 times when validating and copying
[8,193 nullable positions](../../shardloom-vortex/src/local_primitives/native_relational_gather_tests.rs).
The sparse Parquet control repeated eight checks for two columns and four
survivors. Both now reuse the checked positions while preserving the
expected values. These counts describe correctness fixtures collected
after the December 15 comparison.

### Validating a discarded selection without gathering it

A join can owe validation for a column no later operator reads. The
[shared payload owner](../../shardloom-vortex/src/local_primitives/native_payload.rs)
checks the source extent, declared type, nullability and every coordinate
before it consults the
[view validator](../../shardloom-vortex/src/local_primitives/native_payload_validation_typed.rs).
For resident Boolean and binary values or text with an immutable UTF-8
proof, no selected value can fail a domain check. The maximum length of
a Vortex view bounds the byte total even for repeated positions.
Cancellation remains observable at the same block boundaries.

For text without a proof, the validator visits valid selected ordinals
in order. A failed check leaves the existing gather responsible for the
diagnostic in selected row coordinates. Missing positions, deferred masks,
unproved byte bounds and other physical types retain ordinary validation.
Retained output still gets its own buffers.

The [join test](../../shardloom-vortex/src/local_primitives/native_relational_join_payload_tests.rs)
checks five ordered matches with duplicate keys. Three discarded fields
on each side used to gather 30 values. The same 30 obligations now use
the original views with zero gathered values. The
[selection test](../../shardloom-vortex/src/local_primitives/native_payload_validation_typed_tests.rs)
covers 2,053 repeated positions, gaps, a changed source length, detached
copies and invalid text. These are work counts from correctness tests.

### Validating dictionary codes before discarded text

The same [selection validator](../../shardloom-vortex/src/local_primitives/native_payload_validation_dictionary.rs)
can read the selected integer codes of a native text or binary dictionary.
It checks each present code against the original value domain. Plain
host codes and unpatched, single-width bit-packed codes use the native
Vortex selection. A definitely null code array leaves the values unopened.
Otherwise Vortex owns canonicalization of a shared dictionary, including
any compressed values. This can still decode the **dictionary**.

For a smaller value domain, the validator checks only the referenced,
non-null text. An optional [charged bitmap](../../shardloom-vortex/src/local_primitives/native_row_coverage.rs)
remembers verified ordinals for this selection alone. A tight grant can
decline that bitmap and validate each reference. An invalid selected
code fails before the provider can index a value. A failed text check
leaves the original gather responsible for the first invalid byte in
output order. Sparse selections, missing rows, pending masks and other
layouts keep their existing checks. A retained key or result still owns
the values it needs.

The [join control](../../shardloom-vortex/src/local_primitives/native_relational_match_coverage_tests.rs)
uses 8,192 fact rows with bit-packed codes and 129 shared FSST labels.
In each direction the same 8,037 selected positions now require zero
gathered text rows and at most 129 text checks. The original gathered
all 8,037 rows. [Differential tests](../../shardloom-vortex/src/local_primitives/native_payload_validation_dictionary_tests.rs)
cover nullable codes and labels, binary values, repeated positions,
pressure, cancellation and invalid text. These checks measure work.
The December 15 comparison predates this change.

The [December 21 validation check](../benchmarks/parquet-arrow-2026-12-21/complete-domain-validation/README.md)
extends the same proof to complete and sliced contiguous selections.
For 8,192 rows or a contiguous 6,144-row slice the fixture visits
129 labels without gathering a code array. When the proof declines,
both retained and discarded selections check their live dictionary
codes before the provider can take a text or binary view. Empty slices,
masked parents and unselected positions cannot introduce a new error.

### Giving one group ordinal to a list span

An integer group with one integer SUM, AVG or COUNT over an exploded
list can use the [same checked parent walk](../../shardloom-vortex/src/local_primitive_unary_explode.rs)
as ordinary expansion. There must be one parent key and one direct list.
Local demand may remove other scalar columns. A held input must still
check each remaining integer column in projection order for every
contributing span. A predicate, source limit,
element field, additional list, grouping expansion or spill keeps its
existing owner. A refusal happens before polling input. Errors after
admission propagate without replay.

[The grouped consumer](../../shardloom-vortex/src/local_primitive_unary_explode_groups.rs)
keeps bounded parent spans and uses the existing gather for both native
columns. An empty list contributes nothing. A null list contributes a
single null value. The [aggregate](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_span.rs)
interns one key per nonempty span and fills the reserved group ordinals
backwards. Each child still reaches the same measure loop in source order.
A long parent can cross several batches. No state or widened key table
is retained between requests.

[The controls](../../shardloom-vortex/src/local_primitive_relational_explode_groups_tests.rs)
compare ordinary expansion against slices, overlapping children, empty
and null lists, repeated keys, nullable keys and extreme integers across
batch boundaries. Memory pressure and cancellation at result delivery
must release the lease before a fresh action. The debug counters report
parent spans, logical children and peak reserved span capacity.
Performance still needs complete cohort evidence.

### Checking selected records and lists in place

A join can owe validation of a field that does not reach its result.
[Selection admission](../../shardloom-vortex/src/local_primitives/native_payload.rs)
checks the declared types, original extent and ordered positions before
considering the physical children. When every position is present,
immediate records and list views can use the known domains of their
children. Those domains include host integers, Booleans, binary views
and validated UTF-8 views. Each selected non-null list must still have a
valid interval. Floating point values, unvalidated text, missing positions,
deeper children and deferred storage keep their ordered checks. Retained
output still owns its selected values.

[Native lists](../../shardloom-vortex/src/local_primitives/native_list.rs)
share one checked extent for streaming and indexed consumers. A null list
hides both coordinates. Offsets and sizes may use different integer widths.
Streaming reads a resident coordinate directly and evaluates an encoded
coordinate at the requested row. An invalid signed position produces an
error before child access, including positions supplied to payload gathering.

[Coordinate tests](../../shardloom-vortex/src/local_primitives/native_list_tests.rs)
exercise all eight widths, nonzero slices, overlapping intervals and the
empty suffix. [Selection tests](../../shardloom-vortex/src/local_primitives/native_payload_nested_selection_tests.rs)
compare validation with retained copies for repeated positions, masked
values and failures. The admitted examples each check 2,053 positions
without gathering discarded children. Another checks 65,537 list parents
with 64 KiB left after reserving the input and selection. These checks
establish work and ownership, with no timing claim.

### Proving discarded values in a complete record

A bounded sort must check its input before a key can fail, even when
only a few rows survive. The same rule applies to hidden values in
other operators. Keep the recursive copy order. Two physical proofs
can discharge part of this work without building the selected values.

- The [decimal owner](../../shardloom-vortex/src/local_primitives/native_payload_storage.rs)
  resolves the exact selected byte parts first. A resident buffer
  strictly narrower than the [canonical Vortex width](../../vendor/vortex-array/src/dtype/decimal/mod.rs)
  cannot hold an out-of-precision coefficient. The narrowest precisions
  for the complete signed 8, 16, 32 and 64-bit domains are 3, 5, 10
  and 19 respectively. The scale and nullability checks still apply.
  Equal and wider buffers must visit the selected values in order.
- The [shared validator](../../shardloom-vortex/src/local_primitives/native_payload_validation_typed.rs)
  checks reachable list intervals against the native element extent
  after the parent mask. For a complete resident element domain with
  a physical proof, overlapping or disjoint views need no expanded
  positions. Deferred offsets, missing parents, float values and
  unproved text keep their ordinary traversal.

The provider decision is `implement_shardloom_kernel` for the proof,
using Vortex's declared widths, arrays, masks and offsets. No retained
output changes. The [record tests](../../shardloom-vortex/src/local_primitives/native_payload_validation_tests.rs)
compare failures with retained copies. Under 64 KiB of headroom one
4,099-row mixed record resolves its decimal parts once and needs no
individual coefficient checks or numeric list gathers. Those counts
describe a correctness fixture. No query speed follows from them.

### Carrying only the validation state the result needs

A direct join counts the selected rows times its outstanding fields.
That logical count stays the same when one check covers several cells.
Count actual scalar visits separately in test observations. Keep those
observations out of the public request and its timing contract.

For a discarded decimal, list or record, no row validity leaves the
validator. Preserve the original parent and child masks that determine
which values to visit. Accumulate only whether a required field saw a
null and report that error at the original completion boundary. Only a
retained nullable result needs a new validity vector.

The pinned Vortex scalar validator tests a present decimal with
[the declared precision](../../vendor/vortex-array/src/scalar/validate_walk.rs).
Use that same typed check at the value boundary. Retain the scalar error
for a bad coefficient or forbidden null and preserve the original scale,
wide representation and selected order. The raw unobserved copy policy
continues to preserve values without validating them.

A hidden build text value can be borrowed directly or require a native
take. Both use coverage belonging to the same immutable column. For
borrowed storage skip an already checked ordinal in place. For a take,
only the covered suffix can disappear without changing later diagnostic
positions. Keep unselected bad values hidden. Never carry a failed
selection's partial proof to another match, source, probe or query.

### Checking native offsets on discarded fields

The large prepared join in the December 15 comparison reads a list with
an offset child and a record containing offset-backed text. Validation
of selected positions used to gather both fields, even where the next
operator needed neither value. Keep these obligations at the existing
selection boundary. Vortex 0.93.0 owns the offset arrays,
validity, elements and bytes. A Vortex take alone cannot establish
ShardLoom’s selected-value validation and failure order. The Vortex-first
decision is `implement_shardloom_kernel` for that check in the existing
native payload owner. Source admission and certificates stay unchanged.

[List coordinates](../../shardloom-vortex/src/local_primitives/native_list.rs)
use the same checked extent for adjacent offsets and explicit sizes.
Resident, non-null integer offsets require a matching parent extent.
[Selected byte checks](../../shardloom-vortex/src/local_primitives/native_payload_validation_typed.rs)
borrow the existing variable-width key domain, behind both parent and
child validity. The original traversal owns diagnostics for uncertain
bounds and invalid values. Retained values have independent storage.

[Selection controls](../../shardloom-vortex/src/local_primitives/native_payload_nested_selection_tests.rs)
previously gathered 8,053 rows for each discarded field. Both gather
counts are now zero. With 65,537 repeated positions the validator checks
two visible text values. A null parent hides one value and the other
label is null. Under pressure the optional proof can decline and retry.
[Offset tests](../../shardloom-vortex/src/local_primitives/native_list_tests.rs)
cover all eight integer widths, nonzero starts, decreasing boundaries,
empty lists and invalid tails. These are work and correctness checks.
The December 15 timing pass predates them.

### Copying selected values into owned records

Both a standalone column and a retained record reach the same
[selected leaf copier](../../shardloom-vortex/src/local_primitives/native_payload_leaf.rs)
once the original field, type, valid parents and row positions agree.
A selected integer, timestamp or finite float can use its native storage
and validity directly. Text and binary size the selected values once and
copy their bytes into the credited output. A retained record supplies
the allocator that holds its schema alive after the source closes.

Missing coordinates still need explicit defaults. Unobserved floating
values and extended floats preserve their raw bits. Hidden fields still
cross the observation checks in field and selected-row order. The
[reference comparison](../../shardloom-vortex/src/local_primitives/native_payload_copy_tests.rs)
checks encoded output, type, retained bytes, diagnostics and the separate
change in adapter scalar counts.

The [writer control](../../shardloom-vortex/src/local_primitive_native_sink_batches_tests.rs)
compacts integer and raw floating storage without constructing adapter
scalars. The [replay control](../../scripts/native_streaming_replay_pressure_cases.py)
checks the opposite case. Each compacted text value incurs one sizing
visit. The count must agree with the copied integer, text, offsets and
validity buffers. The readback checks all 8,193 rows under the original
grant. Forwarding an existing array adds no copy or scalar charge.

### Completing overlapping count groups by exact integer key

A source split does not prove that each group belongs to one worker.
At the last scan merge, two completed single-key directories can instead
supply [the exact count for each integer](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_count_owners.rs).
A populated left slot owns its overlapping right count. Right-only slots
supply the remaining groups. The stored ordinal distinguishes an absent
entry from a group with no valid measures. Each checked addition happens
before that key can lose the requested order. Left positions followed by
new right positions preserve encounter order for ties.

This applies to a bounded sort over one non-nullable integer key and
one COUNT. The original sort retains offset and output order. Both
directories have to exist already. Very sparse axes, incomplete order
proofs and grants without room for the bounded selection use the usual
merge. The scan reports all final groups, including the discarded ones.
Joins can still add unmatched positions after a range merge, so they
cannot claim this terminal condition.

The [ordered merge](../benchmarks/parquet-arrow-2026-12-21/ranked-key-sweep/README.md)
visits each occupied integer key in the requested direction. Split the
two borrowed directories into the leading interval, the shared interval
and the tail. Skip gaps outside both directories. A full heap can reject
equal counts if the next tie breaker is the key, because later keys
cannot outrank earlier ones. When no key was requested, compare the
original encounter ordinals for ties. An order led by the unique key
fills the heap once. Every case still checks the total of every shared
key and restores encounter order before publication.

### Preserve the scope of a completed source decision

The [scale study](../benchmarks/parquet-arrow-2026-12-21/scale-review/README.md)
separates physical width and prior use in the same held context. When
group width was fixed and earlier column reuse excluded, five of six
query shapes got cheaper per row with more rows. The inner join was
the exception. Reusing fields does not necessarily preserve their
encoding or the work previously done on them.

A literal UTF-8 prefix can define an exact interval. Ordered comparisons
must preserve nulls, Unicode scalar order, the final maximum scalar and
SQL escape handling. An applied runtime interval can also prove exact
integer membership for a sealed, gapless build. A min/max pair by
itself cannot establish that every intermediate key is present.
Retain residual work for unproved predicates. Selection does not
discharge multiplicity, output order, source identity or late errors.

The [combined text experiment](../benchmarks/parquet-arrow-2026-12-21/borrowed-text-predicate/README.md),
[partition experiment](../benchmarks/parquet-arrow-2026-12-21/window-partition-histogram/README.md)
[exact source intervals](../benchmarks/parquet-arrow-2026-12-21/exact-source-intervals/README.md)
and [Top-K page comparison](../benchmarks/parquet-arrow-2026-12-21/ordered-page-cutoff/README.md)
are excluded from the retained build. The improvements on individual
requests motivate new experiments. Comparing pages to a stable winner
reduced repeated ordering work. The next test must address payload
intake before that boundary and retain validation of losing rows.

The [cross-format comparison](../benchmarks/parquet-arrow-2026-12-21/scale-review/exposure.md)
separates opportunities on the scale probes from those across all
489 requests. The three label queries account for 54.8% of the 5M
engine total. Joins alone account for 32.3% on the wider workload.
The Vortex join has a larger process footprint than the corresponding
IPC join at the same scan rows and worker counts. Their grouped
control is much closer. [Ten archived joins](../benchmarks/parquet-arrow-2026-12-21/scale-review/join-fields.md)
show 15 projected fields on each Vortex input and five on each
compatibility input. Both Vortex inputs retain nine extra fact fields.
The per-frame count covers validation obligations. A proof can clear
many of those together. Check repeated fact preparation at the scan
and match boundary before changing the index.

For ordered DISTINCT, the existing [dictionary map](../../shardloom-vortex/src/local_primitives/native_relational_set_dictionary.rs)
already checks exact domain equivalence across batches. The
[Parquet reader](../../shardloom-vortex/src/universal_format_io/demanded/parquet_decoder.rs)
can select ordinary metadata when coverage is active. A [first-miss
trial](../benchmarks/parquet-arrow-2026-12-21/dictionary-consumption/README.md)
also found a one-chunk offset domain that the key owner could not
reuse. The full 489 workflow did not improve. The maintainer retained
this revision with the improvements on both larger workloads. The
[comparison](../benchmarks/parquet-arrow-2026-12-21/workloads.md) records
all three, including increases. The [ordered tests](../benchmarks/parquet-arrow-2026-12-21/scale-review/README.md#execution-queue-and-acceptance-tests)
also cover operator-local state, selection representation, worker
assignment and growing partitions.

The [combined filter and ordering build](../benchmarks/parquet-arrow-2026-12-21/scale-intervals-and-ordering/README.md)
retains the dictionary change. It passed the 489, 1M and 5M
comparisons. At 5M it decoded 132,927 selected prefix payloads
after inspecting 4,250,000 keys. Top 100 detached 13,600 rows
instead of 27,080 and still validated all 5M. Keep validation
before publishing any result. A future attempt to avoid reading a
losing payload needs separate evidence that validation can be
discharged without inspecting the value.

The [held join comparison](../benchmarks/parquet-arrow-2026-12-21/held-probe-pages/README.md)
keeps the source batch alive across ordinary match frames. All 50
eligible Vortex joins consumed fewer batches. File reads moved in
both directions. The same projected fields reached the same selection
checks, including the late failure fixtures. Treat input reuse and
read avoidance as separate opportunities.

The [mixed grouping comparison](../benchmarks/parquet-arrow-2026-12-21/mixed-group-intake/README.md)
shows another distinction. For the same bytes and rows read, a first
Parquet miss can hand one dictionary and the projected integers to the
shared group directory. All eight mixed cases improved on the engine
clock. SUM copied more bytes on the two largest inputs. Retaining no
speculative coverage matters to a later consumer, so partially and
fully covered requests still acquire the values that are present.
The build was retained by exception after its three-workload score
rose 0.40%. Single-text DISTINCT and two-integer grouping remain
separate controls.

### Next actions on prepared and direct Vortex

The [file and request comparison](../benchmarks/parquet-arrow-2026-12-21/scale-review/vortex-demand.md)
puts both Vortex inputs first. Follow field demand into joins and
subqueries, apply stable Top-K bounds before loading eligible payload,
then test batching disjoint reads without retaining the intervening
bytes. The [ordered text experiment](../benchmarks/parquet-arrow-2026-12-21/ordered-dictionary-payload/README.md)
reduced Parquet copies and improved Top 100, but missed the full decision.
Keep the existing input owner and the shared operator. A field projection,
a validated selection and a completed read are different observations.

## What the original source-aware trials measured

The [24-request history](../benchmarks/overall-workload-2026-12-22/shared-execution/source-aware-history.csv)
keeps six independent sets of engine clocks. Each set used the same
one-million-row fact and 50,000-row dimension fixtures, four workers
and a 2 GiB limit. Every set has 24 results under one second and 19
under 100 ms. Each row below sums 24 engine clocks once per session.

| Build | Fresh CLI engine, s | Resident engine, s |
| --- | ---: | ---: |
| Parent `04ad4b6d1` | 1.977698827 | 1.893274827 |
| Candidate | 1.555910083 | 1.553448878 |
| Main after #1724 | 1.637177745 | 1.611111537 |

In the candidate and merged results, both selective Parquet examples
decoded one million keys. They decoded payloads for only 50,000 and
10,000 selected rows. The multi-join aggregate recorded one pushed
filter on each input. Parquet updated 50,011 rows in 32 direct batches.
Vortex declined all 489 batches. Filter admission and direct updates
are different observations. Verify both before declaring parity.

The [build and input digests](../benchmarks/overall-workload-2026-12-22/shared-execution/history-inputs.json)
identify three distinct native builds. [Evidence checks](../../python/tests/test_query_surface_historical_evidence.py)
cover request order, archived result counts and the recorded work
counters. These saved summaries record the original checks against
the oracle but lack per-result digests. Rechecking their arithmetic
cannot independently revalidate every value. Keep this history separate
from the larger ClickBench runs and the current 111 requests.

The [original work list](native-source-aware-engine-2026-11-26.md#4-queued-scope-remaining-in-item-20-orders-67)
covered the first five orders. The remaining two concern guidance to
the writer from operator demand and how the runtime schedules skewed
joins and pipelines. These observations alone cannot close either one.

## What an ordinary request can use

The [component inventory](native-shared-capability-owner-map-2026-11-17.md)
records the original designs. To check incorporation, follow a fact to a
decision and then to the operation that performed or avoided work.
The [admission rules](native-request-optimization-coverage-2026-12-12.md#admission-boundaries)
still apply to each source, representation and consumer.

| Mechanism | Where the engine uses it | Limit |
| --- | --- | --- |
| Source identity, demand and Chrysalis coverage | [Bound demand](../../shardloom-vortex/src/local_primitive_relational_source_demand.rs) narrows fields. The [reader](../../shardloom-vortex/src/universal_format_io/demanded/coverage.rs) can reuse retained columns of the same population. | A sparse selection cannot certify a complete region. A new generation needs new evidence. |
| Capillary units and adaptive sizing | [Scan jobs](../../shardloom-vortex/src/local_primitives/aggregate_count_workers.rs) retain credit through delivery. [Sizing](../../shardloom-vortex/src/native_work_sizing.rs) and [pool limits](../../shardloom-exec/src/compute_pool.rs) bound admitted work. | A worker count in a request is a ceiling. Ordered numeric updates, memory pressure or a small source can keep execution serial. |
| Encoded identity and completed state | [Dictionary keys](../../shardloom-vortex/src/local_primitives/native_relational_set_dictionary.rs) use their own domain. The [join](../../shardloom-vortex/src/local_primitives/native_relational_join.rs) lends its completed index and accepted matches to consumers. | Equal codes from different dictionaries or a possible Bloom hit cannot prove equality. A bound condition must still accept each pair. |
| PulseWeave and dynamic admission | [FlowInventory, ScarcityLedger, EndoPulse and ProofBound](../../shardloom-exec/src/pulseweave.rs) inform a proposal. The [morsel scheduler](../../shardloom-vortex/src/scheduler_bridge.rs) assigns work inside an applied pool grant. | A proposal alone changes no assignment. Automatic skew feedback still needs the evidence for Order 7. |
| Scout and layout advice | [Explicit intake](../../shardloom-cli/src/sql_local_source_runtime.rs) can request triage. [Vortex writing](../../shardloom-vortex/src/vortex_ingest.rs) can select a layout when a write is authorized. | Samples cannot certify a full read. A query cannot silently prepare a new file. Order 6 needs repeated reads of the same regions. The negative decision on Resonance stands. |

The [December 14 evidence](https://github.com/depsilon/shardloom/pull/1763)
covers 159 requests in each of three representations plus twelve interface
controls. Excluding the controls, nine requests reported a metadata count.
Across 35 Parquet requests the staged reader decoded 10,937,205 key rows
and 909,266 payload rows. The observed payload count matched the surviving
key count on each request. These are rows at the reader, before any
join expansion or reduction in the query.

A filter grant, a scan rejection and an avoided index lookup answer
different questions. Each representation recorded 32 requests with at
least one admitted lookup filter, six with recorded index filter probes
and three with recorded rejections. An exact integer directory can bypass the
hash probe. A reader can apply a [membership mask](../../shardloom-vortex/src/local_primitives/native_relational_probe_filter.rs)
without increasing the [index counter](../../shardloom-core/src/native_join_work.rs).
The counts alone cannot identify the consumer of every filter. Unreported
observations stay unknown. The run predates the later operator changes
in this review.

## History and limits of the evidence

The history inventory through `c52f978d6` covered 3,344 reachable commits,
1,630 first-parent commits, 1,517 distinct PR references and 1,752 paths
absent from that tree. Moves appear as paths. The counts describe the search
space. The detailed review traced 20 shipped decisions, 33 declined or
deferred ideas, 19 component entries, 35 source-aware observations, 19 input
and nine delivery boundaries, and 14 surface entries. A static citation
establishes reachability only when it resolves to a live caller. Behavioral
claims require executable checks.

The old smoke command stayed retired. Its read-only assertions now exercise
179 archived requests and 24 distinct generated-input statements through
the current APIs. The fixtures keep original statement locations. Input
values, expected dtypes and required rejections matter more than the old
output envelope. Other historical tests include writing, effects, experimental
formats and obsolete command contracts. Counting them as restored on the
strength of a matching name would overstate coverage.

The [November source-aware design](native-source-aware-engine-2026-11-26.md)
records the earlier implementation. Its separate sealed join is superseded.
Capillary work units and the shared ComputePool operate inside the admitted
grant. PulseWeave advice cannot widen an active grant. The memory pool and
source leases govern actual buffers. Chrysalis can certify completed column
coverage within its recorded scope. It cannot infer durable global coverage.
The review found no live Resonance owner for shared live preparation.
The vector payload and math checks do not certify an index service.

### Test ownership and retirement

- The November 13 catalog at `cac86e8b0` listed 338 Rust tests. At the
  review revision, 334 still had the same source path and name. Of those,
  276 had the same body and 58 had changed. Four more were located under
  new names or paths. A running test can still miss an important input.
- Compiler inputs accounted for 1,622 of 1,624 first-party Rust files
  across default, release and optional configurations. The remaining two
  were independent fixture producers. The Python inventory at the review
  revision found 171 selected test modules and 19 helpers. As the work
  progressed, the three source shards selected 174 test modules.
- The [CI matrix](../release/ci-gate-matrix.md) distinguishes test discovery,
  started cases, successful callbacks and skip events. A skipped class can
  leave many methods unstarted. The core job installs its locked I/O readers
  before discovery. The clean wheel runs the guide program through native
  Python and the explicit process transport. A structural check of the
  example alone cannot prove it works after installation.
- Removed four unreferenced test builders and three unused imports. Kept
  protocol methods, mixins and fixture exports whose callers use indirection.
  CLI tests use the [same directory owner](../../shardloom-cli/tests/support/test_dir.rs)
  for input files, outputs, sidecars and negative controls. The release
  CLI suite and the reduced writer checks left their private roots empty.
  [Local storage policy](local-development-storage.md) covers stale test
  executables independently of fixture cleanup.
- The CLI and native primitive reader share one
  [fixture resolver](../../shardloom-vortex/src/local_primitive_fixtures.rs).
  A missing relative input used to resolve against the checkout where
  the binary was built. A local copy with the same suffix could then
  inherit the original fixture's correctness evidence. The
  [process test](../../shardloom-cli/tests/typed_envelope_contract_snapshots.rs)
  now checks a missing input and a real copy from a separate directory.
  Only the copy executes. It carries native I/O evidence and no fixture
  certificate. A declared fixture in the active checkout retains its
  checked expectation.
- Cargo and the [native test runner](../../scripts/ci_native_tests.py)
  run tests from the consuming package directory. Rust fixtures, the
  OpenAPI contract and workspace metadata use that directory. The build
  path remains diagnostic in the [artifact record](../../scripts/ci_build_artifact.py).
  The revision, lockfile digest, platform, target architecture, toolchain,
  compiler settings, executable bytes and complete inventory still have
  to match.
- The [cyclic existence observation](../../scripts/native_cyclic_existence_probe.py),
  [computed file readback](../../scripts/run_native_result_stream_uat.py) and
  [finite input pressure check](../../scripts/run_native_streaming_input_pressure.py)
  are standalone manual tools. They require their own storage, resource and
  workload controls. Test discovery should never launch them implicitly.

## Further decisions

| Evidence needed | Decision and stop condition |
| --- | --- |
| One clean integrated build with identical inputs, resource grants, answers and clock definitions | Use the complete frozen populations under the [benchmark policy](../skills/benchmarking.md). Keep every loss and failure. Only compare public collection with public collection. Never infer Polars engine time. |
| Repeated avoidable reads of the same generation and regions by real consumers | Revisit [Order 6](native-execution-design-review-2026-12-11.md#make-resource-ownership-and-adaptation-real) only with separate preparation cost, layout and repeated-read evidence. Keep the current writer policy until then. |
| Sustained worker imbalance after projection and pruning, with queue, credit and consumer evidence | Revisit Order 7 through the existing controller. Compare uniform, skewed, selective and blocked consumers under one grant. No additional pool or scheduler. |
| A retired idea with a changed physical precondition | Identify the original failure, active owner, new precondition and independent negative control. Keep declined eager preparation, duplicate overlap queues and speculative caches retired without that evidence. |
| A claim beyond local execution | Require the matching host, remote, packaging, governance or recovery proof. Local file and loopback checks cannot establish hosted service, object-store transaction, Foundry, live-state or production-readiness claims. CG-5 and CG-6 still gate competitive claims. |
