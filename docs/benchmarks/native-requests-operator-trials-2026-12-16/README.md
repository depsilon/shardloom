# Shared engine trials · December 16, 2026 UTC

Each trial changed one part of the existing engine and ran once on its own verified
release build. The retained local build is **Set membership decisions** at `b19a0d5f1`.
The 318 matched requests took **11.725196 s** of engine time. The 159 prepared
Vortex requests took **8.933115 s**.

## Complete engine totals

Keep a performance change only if both engine totals fall below the
respective best retained times and all correctness and resource checks
pass. A tie or loss in either group drops the candidate. Each parent below
is the last retained implementation. A required correctness fix can change
the code parent without replacing a faster timing reference.

| Change | Revision | Parent | Matched 318 (s) | Prepared 159 (s) | Decision |
| --- | --- | --- | ---: | ---: | --- |
| [Previous work](../native-requests-integer-ranges-2026-12-16/README.md) | `b2c627670` | — | 15.443964214 | 13.991248633 | Reference |
| [Outer join NULL identity](outer-null-identity/requests.json) | `c0d71325d` | `b2c627670` | 15.512867836 | 14.247889999 | Keep fix |
| [Consecutive join keys](consecutive-join-keys/requests.json) | `0efa7c9d1` | `c0d71325d` | 15.234412958 | 13.874760549 | Keep |
| [Moving window totals](rolling-window-frames/requests.json) | `83f8ce750` | `0efa7c9d1` | 15.018325709 | 13.660671506 | Keep |
| [Typed column reuse](typed-column-owners/requests.json) | `e841e0e1c` | `83f8ce750` | 15.172289916 | 13.573704959 | Drop |
| [Resident dictionary labels](resident-dictionary-validation/requests.json) | `424925ad3` | `83f8ce750` | 15.031014584 | 13.798967123 | Drop |
| [Caller participation in partial reductions](summary-range-caller/requests.json) | `680768354` | `83f8ce750` | 11.756247006 | 11.517453126 | Keep |
| [Window batch lookup](window-batch-cursor/requests.json) | `2311ab704` | `680768354` | 11.771997491 | 11.588119452 | Drop |
| [Stable group positions](stable-group-positions/requests.json) | `a02a02ca0` | `680768354` | 11.691468207 | 11.586444036 | Drop |
| [Build dictionary positions](build-dictionary-positions/requests.json) | `f7e2b7919` | `680768354` | 11.778665339 | 10.313773789 | Drop |
| [Compressed IPC memory admission](compressed-ipc-grant/requests.json) | `56e787d8e` | `680768354` | 11.866551379 | 11.534461163 | Keep fix |
| [Discarded integer values](discarded-integers/requests.json) | `c6b1d82f9` | `56e787d8e` | 11.746673660 | 11.523866670 | Drop |
| [Bound join keys](bound-join-keys/requests.json) | `7d5c256af` | `56e787d8e` | 11.747596210 | 10.443583041 | Keep |
| [Masked text positions](masked-build-text/requests.json) | `1fb9cf5e0` | `7d5c256af` | 11.742862713 | 8.942382497 | Keep |
| [Decimal buffer binding](decimal-coefficient-binding/requests.json) | `07017b275` | `1fb9cf5e0` | 14.040683180 | 9.532200502 | Drop |
| [Integer rank frequencies](integer-rank-frequencies/requests.json) | `74507f0c2` | `1fb9cf5e0` | 12.083851126 | 9.409538618 | Drop |
| [Whole window partitions](bounded-window-ranges/requests.json) | `d869b7761` | `1fb9cf5e0` | 11.950541495 | 9.334071424 | Drop |
| [Text length comparisons](length-comparisons/requests.json) | `61d2642be` | `1fb9cf5e0` | 11.677222785 | 8.965226380 | Drop |
| [Selected FSST validation](encoded-text-validation/requests.json) | `40f4d967d` | `1fb9cf5e0` | 12.877108088 | 9.920402914 | Drop |
| [Integer membership](proved-membership/requests.json) | `efc5dff4b` | `1fb9cf5e0` | 12.301385999 | 9.559556552 | Drop |
| [Set membership decisions](set-membership-decisions/requests.json) | `b19a0d5f1` | `1fb9cf5e0` | 11.725196258 | 8.933114917 | Keep |
| [Single-word moving totals](moving-coefficient-words/requests.json) | `7158de371` | `b19a0d5f1` | 11.745324824 | 8.978936621 | Drop |

## Cumulative engine changes

Compared with the previous work, the retained build used **24.08% less matched**
and **36.15% less prepared** engine time. The table covers both populations
in full. Joins include multiway joins. Other covers the remaining families.
Each subtotal uses the family label in the per-request file.

| Family | Matched | Before (s) | Retained (s) | Prepared | Before (s) | Retained (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 68 | 4.691484 | 2.579671 | 34 | 8.211907 | 3.651032 |
| Windows | 26 | 3.111497 | 2.878157 | 13 | 1.451146 | 1.340940 |
| Grouped aggregates | 60 | 2.925350 | 2.224507 | 30 | 1.346549 | 1.050220 |
| Sets and DISTINCT | 32 | 1.707978 | 1.720636 | 16 | 0.597956 | 0.595734 |
| Strings | 14 | 0.780998 | 0.458875 | 7 | 0.165614 | 0.120267 |
| Ordering | 14 | 0.249452 | 0.249255 | 7 | 0.851755 | 0.847317 |
| Subqueries | 12 | 0.382162 | 0.380589 | 6 | 0.721170 | 0.728368 |
| Other | 92 | 1.595043 | 1.233505 | 46 | 0.645152 | 0.599237 |

Of the 318 matched requests, 236 took less engine time, 82 took more, and none tied.
The largest increase was 0.008513 s on request 581
(arrow-ipc, `set_except_reduction`).
Of the 159 prepared requests, 100 took less engine time, 59 took more, and none tied.
The largest increase was 0.006848 s on request 729
(vortex, `subquery_null_aware_anti`).

Across the same 318 public calls, the gap to saved Polars changed from
12.691942 to 8.963843 s. The three largest remaining differences were
windows (2.324085 s), joins (2.134594 s) and
grouped aggregates (1.699825 s). Together they account for 68.70% of the
public difference. These figures include API work. They cannot identify
which internal operation caused an individual change.

### What the join checks count

For each profile and query on `b19a0d5f1`, compare all three inputs.
Of the 34 groups, three fanout joins declined direct aggregation on
duplicate keys. Six star joins had different intermediate match counts.
The other 25 had equal positive match counts in each group.

| Input | Direct matches | Logical field checks | Engine time (s) |
| --- | ---: | ---: | ---: |
| Parquet | 13,518,973 | 38,411,513 | 1.256038 |
| Arrow IPC | 13,518,973 | 38,411,513 | 1.158629 |
| Prepared Vortex | 13,518,973 | 168,194,299 | 3.297967 |

Every one of the 25 prepared joins recorded more logical checks. The
[match counts](set-membership-decisions/work.csv) and [field counts](set-membership-decisions/operator-work.csv)
include checks already satisfied by earlier proof. The additional
129,782,786 checks do not measure physical reads, decodes or time saved.

Requests 759, 762 and 791 each returned 31 rows from 4,901,137 matches.
Parquet and IPC each projected five of 43 columns and recorded three
checks per match. The local scan record for 791 showed three entity
columns and twelve fact columns, with thirteen checks per match. The ten
additional fields were `entity_label`, `category`, `short_text`, `long_text`,
`unicode_text`, `unique_text`, `optional_text`, `json_text`, `items` and `detail`.
The compact files contain the packet hashes and counts. The field names
come from the original scan records.

The [join planner](../../../shardloom-vortex/src/local_primitive_relational_join_demand.rs)
can omit a hidden field on a held file only when doing so preserves
errors. Measure which selected values still need inspection after
existing proof. A text type alone cannot guarantee valid bytes, and a
nested value still depends on its parent validity and child bounds.
The [debug counters](../../../shardloom-vortex/src/local_primitives/native_relational_observation.rs)
separate UTF-8 checks, rows gathered and rows proved in native tests.
They are absent from release timing. Count them on the same selections
before attributing any residual cost to a particular field.

## What changed

The `joins` family has 56 matched and 28 prepared requests. Including
`multiway_joins` brings those counts to 68 and 34. The cumulative table
includes both families. Comparisons in the notes use each trial's parent
unless they name a different reference.

### Outer join NULL identity

A missing outer row could share a group with zero, false or empty text. The
new identity distinguishes missing values from every non-null value in
the declared domain. A 16,384-row join and the five public surfaces
cover cases the frozen answers missed. Both engine totals rose. Keep
the correction and keep the faster timing references from the preceding
[integer range build](../native-requests-integer-ranges-2026-12-16/README.md).

### Consecutive join keys

The native join index can use the build position directly after checking
every key in an ascending or descending run. The local control sent
8,192 matches through grouping with zero build hashes, down from 2,048.
A gap, duplicate or NULL still needs the general index. The large IPC
and Parquet joins together account for 0.160463 s of the reduction.
The 56 matched joins improved by 0.240794 s. The matched grouping and
ordering totals both rose.

### Moving window totals

The window keeps its exact accumulator and processes only arrivals and
departures. The rolling sum control staged zero observations, down from
14,196. It considered 16,342 interval differences, down from 49,182,
while handling the same 8,197 arrivals and 8,145 departures. The tests
also exercise retreating bounds, cancellation and subnormal values.

### Typed column reuse

When successive accesses stay in one physical column, the reader keeps
its typed binding and validity with that owner. The integer range
control widened 18 endpoints in place of 8,197 individual values. The
controls include changed batches, all eight integer widths and checks
of nonfinite values under both floating-point policies.

The 26 matched window requests used 0.147124 s less and the 56 matched
joins used 0.195929 s more. Prepared windows also fell by 0.080789 s.
Neither movement isolates the effect of one binding. The combined
change was dropped. The next test starts at the rolling window build.

### Resident dictionary labels

A short irregular selection can check codes against already resident
labels even when the full dictionary contains more labels than selected
rows. For an unpatched unsigned packed representation, a complete
label domain can also prove every possible code. A cold owner, a
missing label or unproved validity leaves the selected provider
responsible for the value and any diagnostic. The 1,281-position
packed binary control required zero code gathers. When the labels
could not cover all possible codes it still gathered 1,281.

The prepared joins rose by 0.131766 s in total, including 0.078348 s
on request 791. Both complete totals rose. The next trial uses the
rolling window revision without the resident dictionary changes.

### Caller participation in partial reductions

The range grant includes the caller, but the caller used to wait
for all partial reductions on a pool with one fewer thread. The
controller now starts the earlier ranges on the pool and lets the
caller compute the last partial of the admitted window. The two-lane
control moved two of four ranges onto the caller. Live output still
needs the caller to drain its channel. The grouped join controls
exercise both modes on Parquet and Vortex.

All 94 matched requests with a two-worker grant were faster. Their
engine subtotal fell from 7.78836 to 4.53987 s. The other 224 went
from 7.22996 to 7.21638 s. Among prepared requests, 37 of 39 with
a two-worker grant were faster, including all 17 joins. Across the
other 120, engine time rose from 4.88949 to 4.89784 s. A grant
counts admitted lanes. Direct controller tests establish participation.

Requests 521, 541, 602, 614 and 759 had risen from 1.530249 s in the
[join comparison](../native-requests-join-output-2026-12-15/README.md)
to 1.653903 s in the following range comparison. In the two runs
immediately before and after caller participation they fell from
1.551659 to 0.850552 s. All five improved.

The earlier change in reader work persists. Parquet scheduled two
fewer range tasks for each request, from four to two for 541 and
eight to six for each other request. Each checked 65,536 rows in the
early filter, down from 131,072. The filter kept over 97% of those
rows. The [coverage decision](../../../shardloom-vortex/src/universal_format_io/demanded/coverage.rs)
can end this filtering after two groups and 32,768 rows when retention
exceeds 85%. The reduction in rows excluded exactly accounts for the
additional 1,240, 1,318, 1,240, 1,240 and 1,316 decoded rows. The
input data byte counts did not change. This does not isolate the
effect of the reader threshold on execution time.

### Window batch lookup

This isolates a different change after the broader typed-column
trial. A resident frame remembers the last borrowed batch and its
starting row. It reuses that batch only when the resolved position
still falls in its interval. This cut table searches from 19 to five
in the backwards and repeated position control. Scalar access and
group keys stayed unchanged.

The 26 matched windows saved 0.021188 s together, but the 13
prepared windows rose by 0.006296 s. Requests 743 and 779 improved
while the large prepared window at 794 rose by 0.008263 s. The
unrelated prepared join at 791 rose by 0.083086 s. Both complete
totals increased, so the next trial omits this change.

### Stable group positions

The grouping owner can retain exact keys and their positions after a
frame adds no groups. A later frame still supplies its own values and
validity. The 16,384-row control reduced sampled rows from 2,048 to
768. Changes of key domain, new groups and low memory have explicit
tests.

The 56 matched joins saved 0.076667501 s. The 60 matched grouping
requests added 0.011125374 s and the 30 prepared grouping requests
added 0.027479832 s. The largest prepared join added 0.036740084 s.
The prepared total rose and the candidate was dropped.

### Build dictionary positions

The build owner can bind one code buffer per segment after the number
of matches reaches the number of build rows. Encounter counts never
prove coverage. Each match still supplies checked coordinates and each
segment still supplies its own labels. The controls cover cold shared
values, changed labels, missing rows and pressure.

Request 791 fell from 3.782608 s to 2.715388 s. The 28 prepared
joins together saved 1.213398 s. The matched joins saved 0.005297 s
but the full matched total increased by 0.022418 s. The observation
supports revisiting dictionary ownership. It does not establish the
cause of changes to unrelated requests. The next build excludes it.

### Compressed IPC memory admission

A decoded buffer can exceed its wire size many times over. The
directory reads the selected length prefixes before any parallel
assignment. Compressed text tests cover a low grant, a larger grant
and a narrow projection. The 20 frozen IPC files have 993 record
batches and no buffer compression. These timings measure the cost on
the existing data. The separate fixtures establish the memory repair.

After the repair, matched engine time rose by 0.94%. Prepared engine time
rose by 0.15%. Of the 318 same-file requests, 182 took longer. Among
the 159 prepared requests, 100 took longer. The correction stays
for memory safety. Both earlier totals remain the references for subsequent work.

The 159 Parquet requests added 0.059414 s and the 159 IPC requests
added 0.050891 s. Grouped aggregation accounted for 0.075972 s of
the matched rise. These movements do not isolate the effect of reading
compressed lengths.

### Discarded integer values

The full ordering control kept the same 31 winners from 8,193 rows
for both packed and sequential integer payloads. It previously kept
all 8,193 ordinals. The mixed test covers two slice boundaries and
checks 514 integer positions without gathering those two columns.
It still checks every float, Boolean and text field. A separate join
control confirms earlier source pruning already removes its hidden
integer field. That join supplies no gain from this proof.

Compared with the corrected IPC build, the 14 matched ordering
requests saved 0.000324 s and the seven prepared ones saved 0.001039 s.
Prepared top-k request 792 rose from 0.694299 s to 0.695271 s.
The matched improvement was mostly outside ordering. Both complete
totals fell against the immediate parent, but prepared execution
was 0.006414 s above the retained performance reference.

### Bound join keys

The earlier dictionary trial still resolved key owners on each
hash, comparison and output lookup. This trial binds the first two
key views after validation, regardless of input format. It keeps the
remaining columns in order and retains each frame's original selection.
The 16,384-row IPC control previously resolved keys 12,316 times in
eight match batches. It now permits at most 32 resolutions with the
same null, missing, empty, Unicode and long labels. Repeated packed
build positions still require the resident dictionary proof.

Prepared join 791 fell from 3.738298 s to 2.854295 s. Both builds
recorded 63,714,781 logical checks across 4,901,137 matches. Including multiway
joins, 21 of 34 prepared joins and 50 of 68 matched joins improved.
Together these joins saved 1.054669 s on prepared inputs and 0.049031 s
on matched files against the corrected parent. The complete matched
total was only 0.008651 s below the faster reference. One pass cannot
establish how repeatable that small difference is.

### Masked text positions

A 257-position chunked join selection previously skipped the eight
covered positions at its end. Masking 246 earlier hits leaves three
positions to check without moving any later error. The original buffer,
keys and other fields stay unchanged. The controls include all native
index widths, memory refusal and invalid UTF-8 across a chunk boundary.

The initial preflight stopped before timing because the suffix test
changed its name. The test body was byte-identical. The corrected
inventory checks both versions of the file, maps that one name and
requires two additional cases. The original execution logs remain
unchanged.

Prepared join 791 fell from 2.854295 s to 1.445600 s with the same
4,901,137 matches, 63,714,781 logical cell checks and 31 output rows.
The logical count includes previously validated rows. Together the 34
prepared joins saved 1.490329 s out of a total 1.501201 s reduction.
The matched total fell by only 0.004733 s. Of the 68 matched joins,
37 improved. The prepared result does not imply a similar gain on
the same-file inputs.

### Decimal buffer binding

The decimal reader binds a resolved Vortex coefficient buffer once
per selection. In a reversed selection of 131,077 rows it replaced
131,077 calls to the per-position resolver while still checking every
coefficient. A compressed selection kept its dictionary validity mask
and checked only the requested positions. The rich ordering control
also exercised the binding across one-row and multi-row batches.

All four prepared top-k requests returning a decimal improved, from
0.845185 s together to 0.583690 s. Prepared request 792 fell from
0.687112 s to 0.475256 s. All eight same-file counterparts slowed.
Their subtotal rose from 0.229436 s to 0.533734 s.

The desktop application restarted after the build was sealed and
before any query began. Release, input and check identities were
verified again. The recorded environments matched and the runner
completed all 489 requests in one pass. Of the other 465 requests
in the two measured populations, 456 also slowed. The observation
does not isolate the cause of that broad change. Both totals missed
the performance references.

### Integer rank frequencies

Each ordered node can count four consecutive integer values while
preserving their exact ranks. Five interleaved groups used 640 nodes
instead of 2,560. The independent reference checked all 41,027 ranks.
The same tree still serves exact decimals, floating point values and
moving frames. Only resident integer aggregates combine neighbors.
Ordered spill continues to keep endpoints. The updated boundary test
checks exact ranks across the old 32-bit limit and rejects overflow
at the 64-bit limit.

Every grouped median improved. The six matched requests took
0.328659 s together, down from 0.443324 s. The three prepared
requests fell from 0.207714 s to 0.147652 s. The remaining matched
and prepared requests added 0.455653 s and 0.527218 s respectively.
This result supports counting repeated integer values as a way to
reduce median work. It does not establish the cause of the other
increases or qualify the implementation for retention.

### Whole window partitions

The window operator adjusted each admitted range to end at a
partition boundary. The test with 32,803 rows and a 17-row offset
offered 104 candidates on two lanes and 208 on four. Only 52
positions reached final ordering, and the result was the same
35 rows. Other controls used a 30,000-row partition, a single
partition, tighter pool credit, cancellation and a losing invalid sum.

All nine rolling sums that gained a second operator lane improved.
Their engine totals fell from 1.743992 s to 1.221329 s across six
matched requests and from 0.839664 s to 0.588848 s across three
prepared requests. These counters describe admitted workers. They
cannot show how often two workers ran at the same time.

Of the other 468 timed requests, 434 slowed. They added 0.730342 s
on the same files and 0.642505 s on prepared Vortex. Both complete
totals increased. Keep the result as evidence for partition work.
This pass cannot attribute the widespread changes to the new code.

### Text length comparisons

The text expression compares a character or byte count with an integer
literal while the value is still available. Its result is a Boolean.
The stored test covered 8,192 rows without an intermediate length
array. It checked both units, NULL values and both streaming forms.
Per-call tests cover operand order and malformed dictionary values.

All twelve length filters improved. Together they fell from
0.370394 s to 0.328853 s on the matched inputs and from 0.086074 s
to 0.065898 s on prepared Vortex. The local release certificates for
785 still recorded 14,652 dictionary kernel calls and 5,000,000
copied codes on both revisions. Removing the intermediate length
column left ownership of the Boolean dictionary unchanged.

The complete matched total fell by 0.065640 s. The other 155
prepared requests added 0.043020 s and the complete prepared total
rose by 0.022844 s. Keep the separate measurements for both groups.
The change missed the prepared reference.

### Selected FSST validation

A discarded FSST field can validate its lengths, offsets and
symbol boundaries without gathering text. Dense takes can decode
an entire block. Taking row zero twice must still report an
incorrect length at row one. A sparse take over a larger array
can skip that error. Both are checked against the existing
validator and retained result. The controls also cover split
UTF-8 bytes, packed offsets, cancellation and a refused grant.

The 34 prepared joins rose from 3.653907 s to 4.029105 s. Request
791 took 1.652238 s, up from 1.445600 s. The matched total also rose,
with increases on 129 Parquet and 119 IPC requests. Neither group
met the retention rule.

After the timing series, the [physical encoding inventory](../../../shardloom-vortex/examples/physical_encoding_inventory.rs)
covered the 20 frozen Vortex files in summary mode, including all
64,258 segment references. Every reference was flat. The 216,217 array
nodes included FSST on five field paths with no auxiliary component.
These were `fact.unique_text` at every size and `entities.entity_label`
at the largest size. The two corresponding paths in that population
covered 611 and 62 flat references. A path lists the union of encodings
across its references. Individual blocks can differ.

FSST also appeared on 23 auxiliary `values` paths and six `zones` paths,
counting each file separately. For example, `long_text` showed FSST
only in its zone metadata at all four sizes. Testing for the encoding
anywhere below a column would overstate the opportunity. To reproduce
the inspection, run `physical_encoding_inventory FILE --summary-only`
on each frozen file. Count `vortex.fsst` in each column's `encoding_ids`
and group the results by `auxiliary_path`. No queries were rerun.

The release counters for FSST substring matching cannot identify
this selected-value proof. The focused tests establish that it can
avoid a gather. The aggregate observations cannot establish how
often the frozen requests entered that code.

### Integer membership

The frozen subqueries exposed a limitation in the proposed shortcut
before timing. All nine positive membership cases had an empty build.
Each of the nine negated cases had a gap. The three input populations
were missing 76, 54 and 52 integers between their respective bounds.
Treating every interior key as present would have changed answers.

The revised code uses the exact endpoints even for a gapped build.
Outside values miss. A NULL probe on a nonempty build is unknown.
The existing index checks interior keys unless the distinct non-null
count proves the range complete. Duplicate keys cannot fill a hole.
The controls compare resident and ordered spill answers under NULLs,
negation, sparse guards, cross-batch gaps and wide unsigned keys.

On the million-row population, 860,759 probes were NULL or beyond the
bounds. Of the remaining 139,241 probes, 22,405 were interior misses.
Reading the nine frozen IPC files separately reproduced the generator
counts for all three populations. Release counters do not report how
many probes skipped the index.

All nine negated requests improved. The six same-file cases fell
from 0.377612 s to 0.277009 s. The three prepared cases went from
0.730155 s to 0.711152 s. The nine positive requests took longer.
The other 459 timed requests added 0.659069 s on matched inputs and
0.636130 s on prepared inputs. Both complete engine totals rose,
so this version stays out of the retained source.

### Set membership decisions

A repeated key cannot change the result of probing a fixed right set.
The cache remembers the first exact left position even when the probe
rejects it. A matching NULL policy also lets the grouping owner reuse
the hash for output membership. Both indexes still check full values.

For 1,025 alternating labels the control required 1,026 index lookups
before this change. It now requires three, including insertion. The
dictionary control reused 1,020 positions in each batch, including
rejected keys. It previously reused 510 in the first batch. Repeated
codes in a new dictionary, late invalid codes and an unobservable
second key after NULL have separate controls. The revised control checks
lookup counts and both outcomes.

The complete engine totals fell by 0.017666 s on matched requests and
0.009268 s on prepared Vortex. Those small gains met the retention
rule. The twelve matched intersections and differences rose from
0.660380 s to 0.670550 s. The six prepared counterparts rose from
0.259983 s to 0.265884 s. All six million-row cases took longer.

The rest of the requests accounted for the lower totals. This trial
does not establish a speedup for set operations or a repeatable gain
on the complete populations. The original 256,737,816 bytes of
replay copies across the 24 matched set requests remained.

### Single-word moving totals

A new term and the live coefficient must fit the same word. The
existing accumulator proves the absence of a carry before addition and
chooses the larger magnitude before subtraction. An occupied neighbor
or carry still requires wide arithmetic.

In each form of the rolling sum control, 14,128 nonzero additions and
removals stayed within a single word. The same 31 winners reached the
final order check. Tests compare signed arithmetic at every word offset
and check cancellation, the highest carry, exact ties and subnormal
means.

All twelve timed rolling sums kept a single operator lane. Four of
eight matched requests improved. Their combined time rose from
1.737691 s to 1.747894 s. Three of four prepared requests improved,
reducing that subtotal from 0.835875 s to 0.833081 s. Both matched
five-million-row requests took longer. Their prepared counterpart
improved by 0.000218 s.

The complete groups took 0.020129 s and 0.045822 s longer. These
results rule out retaining the change under the agreed procedure.
The control counts cannot establish how often the release build
handled an entire update in one word.

## Regressions against each tested parent

The counts include every positive engine delta. The largest change in each
column includes its original request number. A single observation cannot
separate a code effect from run variance.

| Change | Matched slower | Largest matched increase | Prepared slower | Largest prepared increase |
| --- | ---: | --- | ---: | --- |
| Outer join NULL identity | 61 | 762 arrow-ipc `join` +0.031077 s | 52 | 791 vortex `join` +0.073770 s |
| Consecutive join keys | 207 | 517 parquet `top_k` +0.013296 s | 76 | 703 vortex `median_reduction` +0.006662 s |
| Moving window totals | 154 | 533 parquet `product_left_group` +0.013401 s | 70 | 789 vortex `high_cardinality_group` +0.006938 s |
| Typed column reuse | 236 | 759 parquet `join` +0.034782 s | 101 | 791 vortex `join` +0.027679 s |
| Resident dictionary labels | 208 | 759 parquet `join` +0.016179 s | 122 | 791 vortex `join` +0.078348 s |
| Caller participation in partial reductions | 118 | 779 parquet `window` +0.004139 s | 70 | 792 vortex `top_k` +0.009316 s |
| Window batch lookup | 203 | 750 arrow-ipc `high_cardinality_group` +0.009264 s | 92 | 791 vortex `join` +0.083086 s |
| Stable group positions | 195 | 750 arrow-ipc `high_cardinality_group` +0.023856 s | 114 | 791 vortex `join` +0.036740 s |
| Build dictionary positions | 199 | 759 parquet `join` +0.009364 s | 94 | 794 vortex `window` +0.007817 s |
| Compressed IPC memory admission | 182 | 750 arrow-ipc `high_cardinality_group` +0.024383 s | 100 | 709 vortex `full_outer_group` +0.021165 s |
| Discarded integer values | 176 | 743 arrow-ipc `window` +0.007351 s | 72 | 791 vortex `join` +0.058788 s |
| Bound join keys | 137 | 581 arrow-ipc `set_except_reduction` +0.012030 s | 66 | 794 vortex `window` +0.006997 s |
| Masked text positions | 149 | 742 parquet `high_cardinality_group` +0.012056 s | 69 | 705 vortex `entity_left_group` +0.003877 s |
| Decimal buffer binding | 312 | 739 arrow-ipc `top_k` +0.147013 s | 152 | 791 vortex `join` +0.132363 s |
| Integer rank frequencies | 254 | 759 parquet `join` +0.034665 s | 133 | 791 vortex `join` +0.168803 s |
| Whole window partitions | 289 | 534 arrow-ipc `median_reduction` +0.065908 s | 145 | 791 vortex `join` +0.112460 s |
| Text length comparisons | 196 | 649 parquet `anti_join_group` +0.005286 s | 93 | 791 vortex `join` +0.009015 s |
| Selected FSST validation | 248 | 750 arrow-ipc `high_cardinality_group` +0.093466 s | 129 | 791 vortex `join` +0.206637 s |
| Integer membership | 285 | 585 parquet `median_reduction` +0.052551 s | 144 | 791 vortex `join` +0.182900 s |
| Set membership decisions | 158 | 581 arrow-ipc `set_except_reduction` +0.005113 s | 84 | 705 vortex `entity_left_group` +0.014954 s |
| Single-word moving totals | 150 | 646 arrow-ipc `anti_join_group` +0.009034 s | 75 | 791 vortex `join` +0.038556 s |

### A slowdown shared by three trials

The decimal, integer rank and partition trials each started from
`1fb9cf5e0`. Exclude the 33 requests named `top_k`, `median_reduction`
and `window` across the two timed groups. Of the remaining 444, the
same 229 of 296 matched requests and 118 of 148 prepared requests
took longer on all three builds. The increases spanned all four sizes.
These requests can still share code with the operators under test.

The local audit checked 489 packet hashes per build including the
parent. Job definitions agreed after removing the runtime descriptor.
Input identities, release profile, compiler, Python packages, thread
settings and runner logic matched. This does not establish identical
machine conditions or isolate why so many requests changed together.
No time was subtracted and none of these passes was repeated.

## Public collection

The same 318 public `collect()` calls took **4.370911 s** on the saved Polars 2.1.0
run. The ratio divides ShardLoom time by that total. The count shows
how many calls finished sooner in ShardLoom. The comparator supplies no
engine clock. Prepared Vortex requests have no same-file Polars partner.

| Change | Matched (s) | Ratio | Faster calls of 318 | Prepared (s) |
| --- | ---: | ---: | ---: | ---: |
| [Outer join NULL identity](outer-null-identity/observations.csv) | 17.125722 | 3.918× | 14 | 15.006038 |
| [Consecutive join keys](consecutive-join-keys/observations.csv) | 16.837144 | 3.852× | 14 | 14.625672 |
| [Moving window totals](rolling-window-frames/observations.csv) | 16.617966 | 3.802× | 15 | 14.409571 |
| [Typed column reuse](typed-column-owners/observations.csv) | 16.790632 | 3.841× | 15 | 14.333722 |
| [Resident dictionary labels](resident-dictionary-validation/observations.csv) | 16.647681 | 3.809× | 15 | 14.554164 |
| [Caller participation in partial reductions](summary-range-caller/observations.csv) | 13.366037 | 3.058× | 18 | 12.272050 |
| [Window batch lookup](window-batch-cursor/observations.csv) | 13.390637 | 3.064× | 18 | 12.347500 |
| [Stable group positions](stable-group-positions/observations.csv) | 13.309117 | 3.045× | 18 | 12.344485 |
| [Build dictionary positions](build-dictionary-positions/observations.csv) | 13.385317 | 3.062× | 18 | 11.067719 |
| [Compressed IPC memory admission](compressed-ipc-grant/observations.csv) | 13.469669 | 3.082× | 18 | 12.285578 |
| [Discarded integer values](discarded-integers/observations.csv) | 13.356831 | 3.056× | 18 | 12.279217 |
| [Bound join keys](bound-join-keys/observations.csv) | 13.362166 | 3.057× | 18 | 11.199036 |
| [Masked text positions](masked-build-text/observations.csv) | 13.352759 | 3.055× | 18 | 9.695523 |
| [Decimal buffer binding](decimal-coefficient-binding/observations.csv) | 15.830993 | 3.622× | 12 | 10.364195 |
| [Integer rank frequencies](integer-rank-frequencies/observations.csv) | 13.777885 | 3.152× | 17 | 10.204710 |
| [Whole window partitions](bounded-window-ranges/observations.csv) | 13.664245 | 3.126× | 16 | 10.137678 |
| [Text length comparisons](length-comparisons/observations.csv) | 13.288501 | 3.040× | 18 | 9.720727 |
| [Selected FSST validation](encoded-text-validation/observations.csv) | 14.560027 | 3.331× | 14 | 10.708570 |
| [Integer membership](proved-membership/observations.csv) | 14.012326 | 3.206× | 17 | 10.367149 |
| [Set membership decisions](set-membership-decisions/observations.csv) | 13.334754 | 3.051× | 18 | 9.688642 |
| [Single-word moving totals](moving-coefficient-words/observations.csv) | 13.356248 | 3.056× | 18 | 9.734531 |

### Time inside the public call

On the retained revision `b19a0d5f1`, subtract the engine clock from the
same ShardLoom call for each request. The small rows are subsets of the
two populations. The median uses the per-request differences.

| Population | Calls | Public (s) | Engine (s) | Remainder (s) | Median remainder (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Matched · all sizes | 318 | 13.334754 | 11.725196 | 1.609558 | 4.744 |
| Matched · small | 98 | 0.530133 | 0.101441 | 0.428692 | 4.598 |
| Prepared · all sizes | 159 | 9.688642 | 8.933115 | 0.755527 | 4.817 |
| Prepared · small | 49 | 0.279159 | 0.071235 | 0.207925 | 4.518 |

The [adapter](../../../benchmarks/traditional_analytics/query_surface/adapters.py)
starts a fresh session for each request. The DataFrame call includes
[binding the graph](../../../python/src/shardloom/_connected.py),
[preparing the operation](../../../shardloom-python/src/plan.rs)
and [building the result report](../../../python/src/shardloom/_native_backend.py).
The direct Python SQL control constructs its plan before the call and
reads the report afterward. Both convert rows after collection. The
[engine clock](../../../shardloom-cli/src/native_runtime_operation.rs)
runs on the prepared operation. The difference cannot attribute time to
individual stages or measure reuse in an existing session.

## Validation and reproduction

Each pass ran 489 native requests in frozen order with two threads, a
2 GiB grant and the same storage and process guards. The 12 extra interface
controls are excluded from both timing groups. All 10,311 result rows and
159 answer groups agreed under the frozen tolerances. The five public
surfaces agreed on the small Parquet controls. No pass spilled, encountered
a denied reservation or delegated work. The original failures at 789 and 792
remain in the history.

All 15 local checks passed for each tested revision. The native counts below
exclude 42 ignored tests. The common checks included 3,427 workspace
tests, 1,692 CLI tests with three ignored, 475 public checks, 620 installed
checks and 153 reference cases.

| Trial | Native checks | Surfaces | Timings | Work |
| --- | ---: | --- | --- | --- |
| [Outer join NULL identity](outer-null-identity/receipt-audit.json) | 5,076 | [Answers](outer-null-identity/surface-audit.json) | [Comparison](outer-null-identity/comparison.json) | [Source](outer-null-identity/work.csv) · [Operators](outer-null-identity/operator-work.csv) |
| [Consecutive join keys](consecutive-join-keys/receipt-audit.json) | 5,081 | [Answers](consecutive-join-keys/surface-audit.json) | [Comparison](consecutive-join-keys/comparison.json) | [Source](consecutive-join-keys/work.csv) · [Operators](consecutive-join-keys/operator-work.csv) |
| [Moving window totals](rolling-window-frames/receipt-audit.json) | 5,084 | [Answers](rolling-window-frames/surface-audit.json) | [Comparison](rolling-window-frames/comparison.json) | [Source](rolling-window-frames/work.csv) · [Operators](rolling-window-frames/operator-work.csv) |
| [Typed column reuse](typed-column-owners/receipt-audit.json) | 5,087 | [Answers](typed-column-owners/surface-audit.json) | [Comparison](typed-column-owners/comparison.json) | [Source](typed-column-owners/work.csv) · [Operators](typed-column-owners/operator-work.csv) |
| [Resident dictionary labels](resident-dictionary-validation/receipt-audit.json) | 5,087 | [Answers](resident-dictionary-validation/surface-audit.json) | [Comparison](resident-dictionary-validation/comparison.json) | [Source](resident-dictionary-validation/work.csv) · [Operators](resident-dictionary-validation/operator-work.csv) |
| [Caller participation in partial reductions](summary-range-caller/receipt-audit.json) | 5,087 | [Answers](summary-range-caller/surface-audit.json) | [Comparison](summary-range-caller/comparison.json) | [Source](summary-range-caller/work.csv) · [Operators](summary-range-caller/operator-work.csv) |
| [Window batch lookup](window-batch-cursor/receipt-audit.json) | 5,088 | [Answers](window-batch-cursor/surface-audit.json) | [Comparison](window-batch-cursor/comparison.json) | [Source](window-batch-cursor/work.csv) · [Operators](window-batch-cursor/operator-work.csv) |
| [Stable group positions](stable-group-positions/receipt-audit.json) | 5,089 | [Answers](stable-group-positions/surface-audit.json) | [Comparison](stable-group-positions/comparison.json) | [Source](stable-group-positions/work.csv) · [Operators](stable-group-positions/operator-work.csv) |
| [Build dictionary positions](build-dictionary-positions/receipt-audit.json) | 5,091 | [Answers](build-dictionary-positions/surface-audit.json) | [Comparison](build-dictionary-positions/comparison.json) | [Source](build-dictionary-positions/work.csv) · [Operators](build-dictionary-positions/operator-work.csv) |
| [Compressed IPC memory admission](compressed-ipc-grant/receipt-audit.json) | 5,089 | [Answers](compressed-ipc-grant/surface-audit.json) | [Comparison](compressed-ipc-grant/comparison.json) | [Source](compressed-ipc-grant/work.csv) · [Operators](compressed-ipc-grant/operator-work.csv) |
| [Discarded integer values](discarded-integers/receipt-audit.json) | 5,093 | [Answers](discarded-integers/surface-audit.json) | [Comparison](discarded-integers/comparison.json) | [Source](discarded-integers/work.csv) · [Operators](discarded-integers/operator-work.csv) |
| [Bound join keys](bound-join-keys/receipt-audit.json) | 5,095 | [Answers](bound-join-keys/surface-audit.json) | [Comparison](bound-join-keys/comparison.json) | [Source](bound-join-keys/work.csv) · [Operators](bound-join-keys/operator-work.csv) |
| [Masked text positions](masked-build-text/receipt-audit.json) | 5,097 | [Answers](masked-build-text/surface-audit.json) | [Comparison](masked-build-text/comparison.json) | [Source](masked-build-text/work.csv) · [Operators](masked-build-text/operator-work.csv) |
| [Decimal buffer binding](decimal-coefficient-binding/receipt-audit.json) | 5,098 | [Answers](decimal-coefficient-binding/surface-audit.json) | [Comparison](decimal-coefficient-binding/comparison.json) | [Source](decimal-coefficient-binding/work.csv) · [Operators](decimal-coefficient-binding/operator-work.csv) |
| [Integer rank frequencies](integer-rank-frequencies/receipt-audit.json) | 5,099 | [Answers](integer-rank-frequencies/surface-audit.json) | [Comparison](integer-rank-frequencies/comparison.json) | [Source](integer-rank-frequencies/work.csv) · [Operators](integer-rank-frequencies/operator-work.csv) |
| [Whole window partitions](bounded-window-ranges/receipt-audit.json) | 5,101 | [Answers](bounded-window-ranges/surface-audit.json) | [Comparison](bounded-window-ranges/comparison.json) | [Source](bounded-window-ranges/work.csv) · [Operators](bounded-window-ranges/operator-work.csv) |
| [Text length comparisons](length-comparisons/receipt-audit.json) | 5,101 | [Answers](length-comparisons/surface-audit.json) | [Comparison](length-comparisons/comparison.json) | [Source](length-comparisons/work.csv) · [Operators](length-comparisons/operator-work.csv) |
| [Selected FSST validation](encoded-text-validation/receipt-audit.json) | 5,101 | [Answers](encoded-text-validation/surface-audit.json) | [Comparison](encoded-text-validation/comparison.json) | [Source](encoded-text-validation/work.csv) · [Operators](encoded-text-validation/operator-work.csv) |
| [Integer membership](proved-membership/receipt-audit.json) | 5,101 | [Answers](proved-membership/surface-audit.json) | [Comparison](proved-membership/comparison.json) | [Source](proved-membership/work.csv) · [Operators](proved-membership/operator-work.csv) |
| [Set membership decisions](set-membership-decisions/receipt-audit.json) | 5,100 | [Answers](set-membership-decisions/surface-audit.json) | [Comparison](set-membership-decisions/comparison.json) | [Source](set-membership-decisions/work.csv) · [Operators](set-membership-decisions/operator-work.csv) |
| [Single-word moving totals](moving-coefficient-words/receipt-audit.json) | 5,102 | [Answers](moving-coefficient-words/surface-audit.json) | [Comparison](moving-coefficient-words/comparison.json) | [Source](moving-coefficient-words/work.csv) · [Operators](moving-coefficient-words/operator-work.csv) |

From the repository root, replay the archived comparisons and decisions
without running a query.

```sh
python3 -IB docs/benchmarks/native-requests-operator-trials-2026-12-16/verify.py
```

The [frozen requests](../native-requests-2026-12-13/requests.json) and
[original procedure](../native-requests-integrated-2026-12-13/README.md#how-to-reproduce-the-comparison)
define the inputs, comparison and clock boundaries. The compact record
can verify identities and recompute totals. It cannot reconstruct the
private files or independently execute the queries.
