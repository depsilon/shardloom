# Source reuse and shared operators · December 16–17, 2026 UTC

The retained build is `4cfb042b7`. Its 318 matched requests took
**9.033485 s** of engine time. Its 159 prepared Vortex requests took
**6.862604 s**. The [previous series](../native-requests-operator-trials-2026-12-16/README.md)
ends at `b19a0d5f1`, the starting point for these comparisons.

## Complete engine totals

Each row compares one release build with its retained parent. Keep a
performance change only when both full totals decrease and correctness,
resource, ownership and no-fallback checks pass. A tie or increase in
either group drops the change. All times below are seconds.

| Trial | Revision | Parent | Matched 318 | Prepared 159 | Decision |
| --- | --- | --- | ---: | ---: | --- |
| [Starting point](../native-requests-operator-trials-2026-12-16/set-membership-decisions/observations.csv) | `b19a0d5f1` | — | 11.725196 | 8.933115 | Retained |
| [Shared right ordinals](shared-right-ordinals/observations.csv) | `83dac3b3e` | `b19a0d5f1` | 11.713600 | 8.945462 | Drop |
| [Projected replay](projected-replay/observations.csv) | `e0e043e5c` | `b19a0d5f1` | 11.824593 | 9.066704 | Drop |
| [Membership projection](held-membership-demand/observations.csv) | `6f6faf650` | `b19a0d5f1` | 12.341534 | 9.097942 | Drop |
| [Integer membership](signed-membership-directory/observations.csv) | `d965a214d` | `b19a0d5f1` | 12.509737 | 9.435469 | Drop |
| [Strict reverse partitions](reverse-partition-scatter/observations.csv) | `b0223073c` | `b19a0d5f1` | 11.643159 | 8.907271 | Keep |
| [Moving frame edges](moving-window-edges/observations.csv) | `d06b933a1` | `b0223073c` | 11.721119 | 8.937864 | Drop |
| [Group directory sizing](source-sized-group-directory/observations.csv) | `21de19cc4` | `b0223073c` | 11.599336 | 8.967104 | Drop |
| [Dictionary predicate masks](length-filter-masks/observations.csv) | `992bd42ab` | `b0223073c` | 12.223571 | 9.595318 | Drop |
| [Local read gaps](local-file-read-gaps/observations.csv) | `faff005f2` | `b0223073c` | 11.673702 | 8.984394 | Drop |
| [Integer frame totals](exact-integer-frame-totals/observations.csv) | `7e8540d01` | `b0223073c` | 11.426312 | 8.900027 | Keep |
| [Ordered membership](sealed-existence-orders/observations.csv) | `4a9210e65` | `7e8540d01` | 11.324761 | 8.728658 | Keep |
| [Bound list positions](bound-list-coordinates/observations.csv) | `0629bdda4` | `4a9210e65` | 11.427493 | 9.008762 | Drop |
| [Bounded neighboring probes](neighboring-key-probes/observations.csv) | `dc23f599c` | `4a9210e65` | 11.052041 | 8.694077 | Keep |
| [Deferred candidate writes](deferred-window-candidates/observations.csv) | `1bb8a4f3d` | `dc23f599c` | 10.907738 | 8.577779 | Keep |
| [Bounded navigation results](navigation-winners/observations.csv) | `34a826aa2` | `1bb8a4f3d` | 10.837476 | 8.667581 | Drop |
| [Shared subset grouping](shared-subset-grouping/observations.csv) | `672a12378` | `1bb8a4f3d` | 10.656565 | 8.465827 | Keep |
| [Packed membership markers](complete-membership-markers/observations.csv) | `843950f15` | `672a12378` | 10.568730 | 8.069161 | Keep |
| [Shared ordered distinct groups](ordered-distinct-groups/observations.csv) | `ca78a8e03` | `843950f15` | 10.271681 | 7.958040 | Keep |
| [Shared IPC subset reads](shared-file-bounds/observations.csv) | `e67de7987` | `ca78a8e03` | 10.141513 | 8.013282 | Drop |
| [Whole window partitions](whole-partition-workers/observations.csv) | `b45052f39` | `ca78a8e03` | 9.807255 | 7.723360 | Keep |
| [First Python declaration](deferred-python-owners/observations.csv) | `ad04a30c9` | `b45052f39` | 9.773379 | 7.741151 | Drop |
| [Compact resident quantiles](compact-resident-ranks/observations.csv) | `7e32ae446` | `b45052f39` | 9.647094 | 7.636058 | Keep |
| [Parquet footer preflight](footer-reservations/observations.csv) | `af15fc759` | `7e32ae446` | 9.607514 | 7.644855 | Drop |
| [Ordered Vortex scan delivery](range-prefixes/observations.csv) | `43a167c27` | `7e32ae446` | 9.643923 | 7.559580 | Keep |
| [Compact partition scatter](compact-partition-scatter/observations.csv) | `30e35f782` | `43a167c27` | 9.656574 | 7.551587 | Drop |
| [Optional client imports](optional-client-operations/observations.csv) | `694f94b8e` | `43a167c27` | 9.600160 | 7.581422 | Drop |
| [Borrowed key inputs](borrowed-inline-inputs/observations.csv) | `74c0ffa08` | `43a167c27` | 9.206752 | 7.404836 | Keep |
| [Ordered compressed text](compressed-text-mask/observations.csv) | `37af0d3b7` | `74c0ffa08` | 9.206035 | 7.459691 | Drop |
| [Selected offset spans](selected-offset-runs/observations.csv) | `98a08a5cb` | `74c0ffa08` | 9.209744 | 7.300783 | Drop |
| [First COUNT batch](first-count-domain/observations.csv) | `d285bbcf0` | `74c0ffa08` | 9.150180 | 7.355613 | Keep |
| [Boolean key directories](boolean-key-directories/observations.csv) | `ee645c2bb` | `d285bbcf0` | 9.065568 | 7.337860 | Keep |
| [Bound integer group keys](bound-integer-group-keys/observations.csv) | `7cb1cff2a` | `ee645c2bb` | 9.040577 | 7.327362 | Keep |
| [Bounded integer extents](checked-integer-extents/observations.csv) | `1e9262d89` | `7cb1cff2a` | 9.098781 | 7.274284 | Drop |
| [Hidden build text coverage](checked-text-chunks/observations.csv) | `e298c1a7c` | `7cb1cff2a` | 9.789757 | 7.151087 | Drop |
| [Resident decimal and list validation](native-domain-proofs/observations.csv) | `4cfb042b7` | `7cb1cff2a` | 9.033485 | 6.862604 | Keep |
| [Borrowed frame observations](borrowed-frame-observations/observations.csv) | `4b09bd8cf` | `4cfb042b7` | 9.028194 | 6.880975 | Drop |
| [Validated ordering keys](validated-ordering-keys/observations.csv) | `1395a19c7` | `4cfb042b7` | 9.964206 | 7.335124 | Drop |

## What the trials tested

### Shared right ordinals

For EXCEPT and INTERSECT, the right index kept its exact ordinals through
left input. INTERSECT marked the first matching ordinal. EXCEPT admitted
a new left miss. The tests retained the first left representation and
checked duplicates, signed zero, memory pressure and late dictionary errors. All nine
intersection requests improved. The 12 prepared set requests saved
0.002044 s, but the other 147 added 0.014392 s. Request 718 alone
added 0.004672 s. The second complete total rose.

### Projected replay

This trial restricted the replay payload to the columns needed by
the bound branches. The [replay receipts](replay-work.csv) cover
42 requests on both revisions. Six common table expressions had no
copy counter. The other 36 reported 257,013,844 copied bytes, down
from 292,345,044 with unchanged recorded rows and batches. The reduction
came from all 12 matched EXCEPT and INTERSECT requests. Together they
saved 0.014630 s. The other matched requests added 0.114027 s.
The prepared total also rose.

### Membership projection

The [ordered field lists](membership-fields.csv) show two reads per
prepared membership request on each revision. In 239, 484 and 729 the
first read still projected only `entity_id`. The second projected 12
fields instead of 38 after proving which unrequested columns could
safely be skipped. Recorded reads for these requests fell from
128,325,440 to 104,670,148 bytes. Their combined engine time fell
from 0.727866 to 0.416102 s. Request 729 fell from 0.657058 to
0.375915 s. The other 153 prepared requests outside the two membership
families added 0.476574 s. Both complete totals rose.

### Integer membership

A single signed integer key could use the existing exact directory
for an uncorrelated membership test. For the frozen input of request
561, 275 distinct build keys occupy a range of 327 positions. A range
check alone would have admitted 22,405 misses inside that interval.
Eight of nine NULL-aware anti requests improved. Their six matched
requests fell from 0.379116 to 0.282659 s and their three prepared
requests from 0.727866 to 0.705114 s.

Both membership trials used the same reference. After removing the two
membership families, the same 255 of 306 matched requests and 128 of
153 prepared requests were slower in both passes. The observations
cannot identify the cause of these increases. Keep every observation
and use the full totals for each decision.

### Strict reverse partitions

For an integer order column, the shared window operator proves strict
reverse order across batch boundaries before placing the original
positions backwards inside each partition. Ties, NULLs or a late
inversion leave the stable order check in charge. The control spans
8,193 rows, twelve nullable groups, duplicate order values and a
batch seam. Public checks include a descending three-row lead.

Ten of twelve matched LAG and LEAD requests improved. Together they
fell from 0.921907 to 0.827168 s. All six prepared requests improved,
from 0.397939 to 0.343761 s. Requests 661 and 673 have one million
ascending input positions with a descending window. They saved
0.022341 and 0.025798 s. Both complete totals decreased, including
the increases on joins 762 and 791.

### Moving frame edges

The candidate shared one interval transition between resident and
ordered windows. A transition could visit only the moving edges
when both bounds advanced. Tests covered 2,025 interval pairs,
4,225 exclusion combinations, errors and cancellation.

All twelve rolling requests took longer. The eight matched calls
increased from 1.723863 to 1.781180 s and the four prepared calls
from 0.832184 to 0.859638 s. The largest increases were Parquet
request 779 and Vortex request 794. Both complete totals rose,
even with the saving on join 791. Keep the previous bounds logic.

### Group directory sizing

The unfiltered parallel scan supplied a row estimate for the first
integer directory only after 1,024 distinct keys. The control checked
all 4,096 groups, including one with only NULL measures, and checked
that filtered and serial inputs stayed outside this decision.

High-cardinality grouping improved in six of eight matched requests
and three of four prepared requests. Their engine subtotals moved from
0.659183 to 0.573309 s and from 0.325200 to 0.277027 s. The complete
prepared total rose by 0.059833 s. The largest increases were top-k
request 792 and full outer grouping 709. A single observation cannot
explain those increases or attribute the change in every format to
the hint. Keep the original observed-key growth rule.

### Dictionary predicate masks

All twelve length filters improved. The eight matched requests fell
from 0.370406 to 0.314893 s and the four prepared ones from 0.086542
to 0.076435 s. The [dictionary receipts](dictionary-masks.csv)
cover those filters and the nine text-ordering controls on each revision.
The filters produced 18,312,300 decisions in 2,289,042 packed bytes.
The four Vortex filters still inspected all 6,104,099 dictionary codes
and copied none of them. The remaining text-ordering projections kept
their original codes. The last row of the small Vortex input had no
dictionary reduction.

Across both complete populations, 282 matched and 151 prepared calls
took longer. Outside the filters, all recorded work fields stayed
identical for 308 matched and 132 prepared calls. Of those, 280 and
128 respectively took longer, as did all twelve interface controls.
The largest increases were request 742 for high-cardinality
grouping and request 791 for a prepared join. The receipts establish the
work avoided by the filters. One pass cannot establish the cause of
increases in other families. Both complete totals rose.

### Local read gaps

The [local file trial](local-file-read-gaps/work.csv) kept the same
80,334 Vortex segment requests and limited gaps between reads to 64 KiB.
The prepared requests read 1,768,177,144 bytes in 36,816 completed reads,
compared with 2,661,848,568 bytes in 30,126 reads. Of the 52 requests
with changed counts, 49 read fewer bytes and 26 finished faster. Together
those 52 took 4.869691 s, up from 4.847966 s. The other 107 added
0.055398 s.

The large join at 791 went from 622 to 3,086 reads and from
577,943,792 to 334,653,840 bytes. It took 1.464136 s, up from
1.435976 s. The ranked request at 792 read 144,821,780 bytes in 3,054
reads, down from 235,677,492 bytes in 2,444 reads. It took 0.694228 s,
up from 0.688383 s. These observations concern local I/O. Neither
complete engine total improved.

### Integer frame totals

The [integer frame trial](exact-integer-frame-totals/observations.csv)
kept whole-number numerators within the exactly representable range.
A wider update or a mixed input transfers the running value into the
existing exact accumulator before the operation. Tests cover both
directions at the boundary, removal, exact cancellation and means.

Seven of eight matched moving sums improved. Their combined engine
time fell from 1.723863 s to 1.540945 s. All four prepared moving sums
improved, from 0.832184 s to 0.774035 s combined. On five million
rows the IPC, Parquet and Vortex calls at 743, 779 and 794 saved
0.081795 s, 0.068534 s and 0.041504 s respectively. The other prepared
requests added 0.050905 s together. Both complete engine totals fell
even though most individual requests took longer. The public ratio
concerns the same 318 matched calls and includes collection overhead.

### Ordered membership

For a single signed integer key, a completed semi or anti join set
can prove that its distinct keys form a consecutive range in insertion
order. Repeated keys and NULLs still obey the original set rules.
The source may exclude rows for a semi join only. A changed physical
domain keeps the exact index responsible for the answer.

Across twelve matched semi and anti joins, [recorded filter probes](sealed-existence-orders/work.csv)
fell from 4,234,661 to 278,184. Their reported filter storage fell
from 602,112 to 69,632 bytes in aggregate. These sums describe
recorded work across separate requests. They do not measure
peak memory or count every exact lookup. Matched engine time for these queries fell
from 0.302354 s to 0.144670 s. Nine improved. Five of six prepared
calls improved, taking 0.222719 s combined, down from 0.273737 s.

The other 306 matched calls added 0.056133 s. The other 153 prepared
calls saved 0.120352 s, including 0.067851 s on join 791 outside
the changed operation. Keep those movements separate from the
verified reduction in filter work.

### Bound list positions

The stored list reader bound host offsets and sizes once and reused
the original validity bitmap. Unaligned slices and missing parents
kept the ordinary coordinate and child checks.

All nine list reductions improved. Matched engine time for the six
reductions fell from 0.174968 s to 0.156929 s, and time for the three
prepared reductions fell from 0.096182 s to 0.081962 s. The other
matched calls added 0.120771 s. The other prepared calls added
0.294324 s, including 0.144298 s on join 791. The same list checks
also run for hidden fields. These measurements do not isolate the
cause of that join increase. Both full totals rose, so the retained
build keeps the prior coordinate reader.

### Bounded neighboring probes

The shared inline key table checks one adjacent slot on collision
and compares both complete key identities before reporting a hit.
The same bound applies during sampling and lookup. The capacity
stays at 512. Tests include a third conflicting key, wraparound,
a segment boundary and the complete 10 by 8 domain.

For IPC request 762 the input contains 4,901,137 matches across
2,442 frames. Mapping those pairs through the original and proposed
slot rules predicts 1,808,441 and 195,360 misses respectively.
These are input calculations, not observed release counters.

All eight matched versions of the [join query](neighboring-key-probes/observations.csv)
improved. Their engine subtotal fell from 0.989171 s to 0.734482 s.
Requests 759 and 762 together saved 0.208318 s. All four prepared
versions improved from 1.581162 s to 1.557719 s combined. Only
0.007232 s of that change came from request 791. Grouping on
multiple keys added 0.009137 s matched and 0.000908 s prepared.
Both complete totals decreased.

### Deferred candidate writes

The bounded writer compares the leading result key with the worst
retained value only after checking the result for conversion errors.
It skips a write for a strict loss. An equal value still goes through
the full comparison against carried keys and source positions. A test
with 523 rows and 19 places skipped 504 writes. Reversing the order
kept all writes.

All twelve [moving sums](deferred-window-candidates/observations.csv)
improved. The eight matched calls fell from 1.553779 s to 1.461086 s
and the four prepared calls from 0.743230 s to 0.708289 s. On five
million inputs the reductions for IPC, Parquet and Vortex were
0.034880 s, 0.041463 s and 0.028029 s. Row numbering saved 0.009054 s
matched and 0.005791 s prepared. Prepared join 791 also saved
0.047727 s outside the writer. Both complete engine totals fell.

### Bounded navigation results

The candidate kept winning positions for an admitted LAG or LEAD
over an integer source. The controls checked alias binding, missing
neighbors, unsigned values, split inputs, ties, order and cancellation.
On Arrow IPC request 673, detached ordering rows fell from 9,982
to 31 and copied ordering payload fell from 161,000 bytes to 500.

All twelve matched navigation requests improved, from 0.821785 to
0.750592 s. All six prepared requests slowed, from 0.345345 to
0.349990 s. The complete prepared total rose by 0.089802 s.
Join request 791 accounted for 0.081218 s of the increase in this
observation. It does not use this window writer. Keep the original
writer for navigation until the prepared owner has direct coverage.

### Shared subset grouping

When both sides of INTERSECT or EXCEPT refer to the same held
source and the right side is a proved subset, one ordinary filtered
group count can preserve left-key order and NULL membership. A key
may first pass the right filter after its first left occurrence.
The implementation binds both original inputs before making the
decision. Ineligible shapes still use the general set operator.

All six Parquet and all six Vortex requests improved. In each format
the scan delivered 2,208,200 rows, down from 2,978,850. The six
Vortex requests made 685 completed reads instead of 1,370 and read
14,191,860 bytes instead of 22,876,088. The Parquet scans decoded
the same 2,208,200 rows and removed a replay. Arrow IPC retained
its replay. Four of the six IPC times increased.

Matched set time fell from 0.676850 to 0.444567 s and prepared set
time from 0.267215 to 0.109480 s. Both complete engine totals fell.
Unrelated join 791 rose by 0.039154 s.

### Packed membership markers

The shared binder traces references through aliases and retains fields
whose validation still belongs to the source. The membership owner can
use a proved integer directory and write result and validity bits
directly. Cases cover missing keys, NULLs, signed values, aliases,
publication order and changed input generations.

All nine null-aware exclusions improved, from 0.375529 to 0.261800 s
for six matched calls and 0.735549 to 0.345977 s for three prepared
calls. Positive membership was effectively unchanged. On Vortex
request 729, completed bytes fell from 115,877,068 to 94,546,848 and
segment requests from 5,487 to 2,288. Completed reads rose from 161
to 284 and copied segment bytes from 1,953,492 to 2,905,800. The
rest of the matched population added 0.025895 s. Both complete
engine totals improved.

The storage guard interrupted package staging before timing. The
failed attempt was preserved, superseded generated artifacts retired
and the same binaries verified again. All 620 installed tests passed
with unchanged limits before the single isolated run.

### Shared ordered distinct groups

An ordered DISTINCT over the complete projected tuple now uses the
existing exact grouping operator when the binder proves the same
comparison semantics. The original order and pagination still apply.
Unsupported keys, incomplete projections, residual work and constrained
grants keep their existing behavior.

All twelve DISTINCT requests improved. The eight matched calls fell
from 0.583299 to 0.301312 s and the four prepared calls from 0.200134
to 0.085514 s. IPC 735 and Parquet 747 together saved 0.232642 s.
The largest Vortex DISTINCT, 793, saved 0.094097 s. The IPC window
743 added 0.011100 s and Vortex join 791 added 0.011882 s. The public
interface controls also slowed as a group. Both full engine totals fell.

### Shared IPC subset reads

All six IPC subset requests improved, from 0.326301 to 0.179516 s.
Replay output fell from 2,208,200 rows to zero. Both plans decoded
2,208,200 rows. The retained directory proof read extra metadata,
including 272,960 versus 5,312 bytes on each of requests 502 and 581.
The matched total fell by 0.130168 s. The prepared total rose by
0.055242 s, including 0.030612 s across joins. Prepared subsets read
the same 14,191,860 Vortex bytes in both builds. This does not establish
a causal link between the IPC change and the prepared movement.
Drop under the two-cohort rule and keep the ordered DISTINCT reference.

### Whole window partitions

The ordered window owner may divide bounded rolling sums and averages
at complete partition boundaries. It keeps original row tie breaks,
never splits a partition and retains the ordinary sequential owner for
short inputs. A small tail stays with the preceding admitted range.

Exactly nine rolling requests changed from one operator worker to two.
All nine improved. The three small requests still used one worker and
each added less than 0.000100 s. The eight matched rolling requests
fell from 1.469654 to 0.995982 s. The four prepared requests fell
from 0.709272 to 0.476526 s. The largest gains were 0.198064 s on
IPC 743, 0.193072 s on Parquet 779 and 0.189136 s on Vortex 794.
Both complete totals fell. Prepared top-k 792 increased by 0.008037 s.

### First Python declaration

Deferring optional workflow declarations changed ten Python modules.
Both release binaries have exactly the same SHA-256 hashes as the
preceding build. The [source inventory](deferred-python-owners/python-identity.json)
and [public lifecycle](deferred-python-owners/lifecycle.csv) bind the
additional clocks to the original observations. Each request used a
fresh process. The setup clock starts after the explicit package and
native binding imports and includes lazy work triggered by the API.

All 459 DataFrame declarations outside the controls took less time.
Their median fell from 67.299 to 54.188 ms. The 18 Python SQL requests
moved from a median of 1.978 to 1.985 ms. Matched public workflow time
fell from 32.094154 to 28.001700 s. Prepared workflow time fell from
18.792708 to 16.812527 s. The complete engine totals moved in opposite
directions. Prepared join 791 alone rose 0.031199 s, more than the
0.017791 s net increase. This single pass does not isolate its cause.
The engine decision stays Drop. The startup clock is separate.

### Compact resident quantiles

The resident rank state packs sixteen neighboring integer frequencies
into each block and widens when a second heavy value requires it. The
same state handles exact ranks, interpolation and retraction.

All nine median requests improved. Six matched medians fell from
0.445871 to 0.249894 s and three prepared medians fell from 0.209623
to 0.107268 s. IPC 534, Parquet 585 and Vortex 703 each saved over
0.092 s. Both complete groups improved. Parquet grouping 742 added
0.013965 s and Vortex left grouping 705 added 0.013984 s.

The build guard stopped one release preparation when a separate
ingest test build began. The guard receipt and compiler logs were
preserved. No request had started. Preparation passed in isolation
with the same command and guard before the single recorded pass.

### Parquet footer preflight

The Parquet metadata preflight recorded exact cursor positions for a
bounded prefix of row groups. Parsing reused a position only if the
cursor agreed. The checks covered cancellations, charge equality,
capacity and the checked traversal beyond the prefix.

Parquet engine time fell from 4.962007 to 4.937590 s. Its public
collect total fell from 5.887750 to 5.791752 s. The matched total
improved. The prepared total rose by 0.008797 s, which excludes
this change under the two-group rule. Vortex join 791 alone rose by
0.041600 s. One pass cannot attribute that change to Parquet parsing.

### Ordered Vortex scan delivery

Eleven requests used two source workers where the parent used one.
A single ordered consumer still owns the prefix, tie order and winners.
The four prepared top-k actions went from 0.847823 to 0.774055 seconds.
At five million rows the top-k engine time fell from 0.690125 to
0.630096 seconds, with only the source worker count changing in its
recorded work. The largest Vortex join added 0.040712 seconds and
high-cardinality grouping added 0.019640. The matched improvement was
0.003171 seconds in one pass and could reflect normal variation.

### Compact partition scatter

Thirty of 39 window requests improved. Their engine sums changed from
2.015734 to 1.993547 seconds for the matched inputs and from 0.914784
to 0.908471 seconds on prepared Vortex. At the cohort level the
matched total rose 0.012650 seconds while the prepared total fell
0.007993. High-cardinality grouping rose 0.019897 seconds on IPC and
0.008562 on Parquet. The evidence does not establish the cause of
those increases. The complete matched loss excludes this change.

### Optional client imports

The [paired lifecycle](optional-client-operations/lifecycle.csv) and
[source manifest](optional-client-operations/python-identity.json) preserve the
observations. Both native artifacts were byte-identical to the parent.
All 489 requests passed. The prepared engine total rose by 0.021842 s.
Prepared top-k request 792 alone rose by 0.024029 s. Keep the original
drop and the retained parent.

Exclude this client's setup, public call and workflow times from performance
conclusions. An audit found [30 matching bytecode files](optional-client-operations/bytecode.json)
written in two earlier test windows before the observation. They include
`query.py`, `client.py` and `_connected.py`. The interpreter can read
these under `-B`. The frozen source, interpreter magic, timestamps, sizes
and code objects all matched. No such package files survived in the
parent checkout at review time. This difference prevents attribution
to the source edits. The audit cannot establish every child import.
Keep the saved clocks and the engine decision without repeating the run.

### Borrowed key inputs

All 12 join requests improved. Matched joins moved from 0.739426000
to 0.670271748 seconds. Prepared joins moved from 1.586972584 to
1.498803417. The largest prepared join saved 0.079634 seconds.
Both complete cohorts improved. Increases included 0.001953 seconds
for a matched broad filter and 0.006309 for a prepared multikey group.
Most of the complete-cohort change was outside those 12 requests.
One observation cannot establish a join benefit for unrelated work.

### Ordered compressed text

Filtering ordered OnPair and FSST selections moved matched engine time
down 0.000717 seconds. Prepared time rose 0.054855 seconds. In 791
the 4,901,137 matches and 63,714,781 logical checks stayed the same.
Its time rose 0.022404 seconds while the completed Vortex reads went
from 628 to 617 and bytes rose from 577,256,936 to 578,098,780.
The prepared top-k in 792 saved 0.001307 seconds. The matched IPC
window in 743 took 0.007696 longer. Retire the filter. These totals
do not identify the field or encoding that required conversion.

### Selected offset spans

Adjacent text and list offsets saved 0.104052 seconds across prepared
requests. The largest join saved 0.038965 seconds and the largest
prepared top-k saved 0.000865. Six of eight prepared joins and top-k
calls improved. A prepared LEFT join took 0.011574 seconds longer.
The matched IPC intersection in 502 took 0.003366 seconds longer.
The complete matched total rose 0.002992 seconds. Retire this version
despite the lower prepared total and lower matched public collection.

### First COUNT batch

High-cardinality grouping fell from 0.653498041 to 0.566136458
seconds on the same files and from 0.317281208 to 0.277088583
seconds on prepared files. Nine of the twelve requests improved.
Low-cardinality grouping rose by 0.001375875 and 0.000543749
seconds respectively. Global distinct counts on the same files
rose from 0.086506334 to 0.107254834 seconds. The largest local
losses were 0.010633582 on 621 and 0.012701000 on prepared join
705. Both complete engine totals fell, although fewer than half
the individual requests improved in either cohort.

### Boolean key directories

The low- and high-cardinality grouping requests together rose from
0.687500709 to 0.694120705 seconds on the same files and from
0.342902500 to 0.344956373 seconds on prepared files. Only five
of those 24 requests improved. Same-file distinct counts fell from
0.107254834 to 0.086614458 seconds. The complete cohorts improved
with more individual losses than gains. This observation does not
isolate the effect of the Boolean directory.

### Bound integer group keys

The 24 low- and high-cardinality grouping requests together fell from
0.694120705 to 0.682102749 seconds on the same files and from
0.344956373 to 0.340724335 seconds on prepared files. Seventeen were
faster. Set reductions also fell on both layouts. The largest observed
increases were windows, by 0.005226 seconds on matched request 743 and
0.009136 on prepared request 794. Both complete totals fell slightly.

### Bounded integer extents

The earlier sparse check and block extrema improved 191 of 318
matched and 103 of 159 prepared requests. Matched execution still
rose 0.058204 seconds. Grouping rose from 0.682103 to 0.726576 on
matching files and from 0.340724 to 0.361515 on prepared files.
Three large high-cardinality requests accounted for most of the
grouping losses. IPC 750 rose 0.024281 seconds, Parquet 742 rose
0.023477 and Vortex 789 rose 0.022724. The prepared total fell
0.053079 seconds. Drop this check and retain shared key inputs.
The concurrency guard stopped a preparation build before any requests.
The isolated build and the single scored pass then completed.

### Hidden build text coverage

Proving dictionary text before repeated hidden gathers cut the
prepared 5M join from 1.317696833 to 0.778639458 s, with equal
answers. Prepared joins including the left groups fell from
1.849644833 to 1.320191624 s. The other prepared requests cost
more in aggregate. The matched total rose by 0.749179541 s, with
263 slower requests. The largest matched loss was the IPC join at
762 (+0.061859958 s). The measured build combined the optional
OnPair edge and per-chunk coverage. The runner checked the exact
direct dependency change after a preflight stop, before any queries.
This pass does not isolate the cost of either change. Keep the parent
and test a narrower proof with no new dependency.

### Resident decimal and list validation

All four prepared top-k requests improved. Their engine total
fell from 0.773926293 to 0.391553040 seconds. The 5,000,000-row
request at 792 fell from 0.629727875 to 0.317032666 seconds.
The trial combined discarded decimal and list validation. The
measurements do not separate the two contributions.

The matched total fell by 0.007092882 seconds, with 163 slower
and 155 faster calls. The matched top-k total fell by 0.000144335
seconds. The largest matched loss was 0.007228124 on the IPC EXCEPT
reduction at 581. The prepared list expansion at 727 took 0.002019
seconds longer. Both complete totals fell with equal answers.

### Borrowed frame observations

Ten of twelve windows improved. The eight on the same files fell
from 0.987728291 to 0.966835250 seconds and the four prepared windows
from 0.465196582 to 0.456149792 seconds. This change did not reduce
the total time on the 159 prepared requests. The prepared left group
at 705 added 0.011321 seconds and join 791 added 0.007579 seconds.
The single observations cannot attribute those differences to the
window code. Both public collect totals also rose. Keep the parent.

### Validated ordering keys

Moving validated integer owners into the existing ordering binder lost
on both complete engine cohorts. The eight matched top-k requests rose
from 0.230575833 to 0.286565415 seconds. The four prepared top-k requests
rose from 0.391553040 to 0.400580458 seconds. The largest matched increase
was an IPC distinct request outside the target. Keep the preceding
decimal and list proofs.

## Regressions by request

An increase compares a request with the same request on its parent.
The largest increase in each group includes the frozen request number.
These counts include increases outside the intended optimization.

| Trial | Matched increases | Largest matched increase | Prepared increases | Largest prepared increase |
| --- | ---: | --- | ---: | --- |
| Shared right ordinals | 147 | 759 parquet `join` +0.008476 s | 90 | 791 vortex `join` +0.017267 s |
| Projected replay | 155 | 750 arrow-ipc `high_cardinality_group` +0.027397 s | 96 | 791 vortex `join` +0.039920 s |
| Membership projection | 273 | 742 parquet `high_cardinality_group` +0.055033 s | 135 | 791 vortex `join` +0.102247 s |
| Integer membership | 296 | 493 arrow-ipc `set_union_distinct_reduction` +0.072376 s | 146 | 791 vortex `join` +0.107595 s |
| Strict reverse partitions | 155 | 762 arrow-ipc `join` +0.010921 s | 84 | 791 vortex `join` +0.024795 s |
| Moving frame edges | 204 | 779 parquet `window` +0.034654 s | 102 | 794 vortex `window` +0.023929 s |
| Group directory sizing | 173 | 779 parquet `window` +0.010958 s | 81 | 792 vortex `top_k` +0.031903 s |
| Dictionary predicate masks | 282 | 742 parquet `high_cardinality_group` +0.056285 s | 151 | 791 vortex `join` +0.186166 s |
| Local read gaps | 197 | 779 parquet `window` +0.007851 s | 100 | 791 vortex `join` +0.028159 s |
| Integer frame totals | 202 | 541 parquet `product_inner_group` +0.004723 s | 97 | 709 vortex `full_outer_group` +0.017939 s |
| Ordered membership | 130 | 779 parquet `window` +0.019941 s | 67 | 704 vortex `join` +0.006033 s |
| Bound list positions | 109 | 762 arrow-ipc `join` +0.025658 s | 50 | 791 vortex `join` +0.144298 s |
| Bounded neighboring probes | 192 | 742 parquet `high_cardinality_group` +0.012865 s | 94 | 792 vortex `top_k` +0.009555 s |
| Deferred candidate writes | 106 | 747 parquet `distinct` +0.008771 s | 47 | 705 vortex `entity_left_group` +0.002832 s |
| Bounded navigation results | 147 | 534 arrow-ipc `median_reduction` +0.002723 s | 85 | 791 vortex `join` +0.081218 s |
| Shared subset grouping | 140 | 779 parquet `window` +0.005183 s | 76 | 791 vortex `join` +0.039154 s |
| Packed membership markers | 171 | 585 parquet `median_reduction` +0.007014 s | 76 | 709 vortex `full_outer_group` +0.016150 s |
| Shared ordered distinct groups | 113 | 743 arrow-ipc `window` +0.011100 s | 57 | 791 vortex `join` +0.011882 s |
| Shared IPC subset reads | 205 | 735 arrow-ipc `distinct` +0.005377 s | 111 | 791 vortex `join` +0.025499 s |
| Whole window partitions | 195 | 534 arrow-ipc `median_reduction` +0.004591 s | 101 | 792 vortex `top_k` +0.008037 s |
| First Python declaration | 142 | 526 parquet `window_lead` +0.003406 s | 90 | 791 vortex `join` +0.031199 s |
| Compact resident quantiles | 166 | 742 parquet `high_cardinality_group` +0.013965 s | 81 | 705 vortex `entity_left_group` +0.013984 s |
| Parquet footer preflight | 139 | 771 arrow-ipc `broad_filter` +0.002378 s | 68 | 791 vortex `join` +0.041600 s |
| Ordered Vortex scan delivery | 146 | 759 parquet `join` +0.005602 s | 81 | 791 vortex `join` +0.040712 s |
| Compact partition scatter | 177 | 750 arrow-ipc `high_cardinality_group` +0.019897 s | 83 | 792 vortex `top_k` +0.007230 s |
| Optional client imports | 159 | 779 parquet `window` +0.002058 s | 96 | 792 vortex `top_k` +0.024029 s |
| Borrowed key inputs | 97 | 754 parquet `broad_filter` +0.001953 s | 53 | 790 vortex `multikey_group` +0.006309 s |
| Ordered compressed text | 178 | 743 arrow-ipc `window` +0.007696 s | 101 | 791 vortex `join` +0.022404 s |
| Selected offset spans | 172 | 502 arrow-ipc `set_intersect_reduction` +0.003366 s | 87 | 705 vortex `entity_left_group` +0.011574 s |
| First COUNT batch | 191 | 621 parquet `global_count_distinct` +0.010634 s | 94 | 705 vortex `entity_left_group` +0.012701 s |
| Boolean key directories | 191 | 742 parquet `high_cardinality_group` +0.003071 s | 108 | 791 vortex `join` +0.011147 s |
| Bound integer group keys | 113 | 743 arrow-ipc `window` +0.005226 s | 62 | 794 vortex `window` +0.009136 s |
| Bounded integer extents | 127 | 750 arrow-ipc `high_cardinality_group` +0.024281 s | 56 | 789 vortex `high_cardinality_group` +0.022724 s |
| Hidden build text coverage | 263 | 762 arrow-ipc `join` +0.061860 s | 127 | 789 vortex `high_cardinality_group` +0.066356 s |
| Resident decimal and list validation | 163 | 581 arrow-ipc `set_except_reduction` +0.007228 s | 54 | 727 vortex `list_explode_reduction` +0.002019 s |
| Borrowed frame observations | 218 | 762 arrow-ipc `join` +0.003440 s | 124 | 705 vortex `entity_left_group` +0.011321 s |
| Validated ordering keys | 214 | 735 arrow-ipc `distinct` +0.091156 s | 118 | 791 vortex `join` +0.068379 s |

## Public collection

The archived Polars call took 4.370911 s for the same 318 matched requests.
The Polars adapter has no comparable engine clock. This table compares
public `collect()` calls only. ShardLoom builds the DataFrame plan and
prepares the report inside the call. The separate SQL controls bind before
collection. Explicit row conversion follows both calls. The prepared Vortex
requests have no Polars partner.

| Trial | Matched (s) | Ratio to Polars | Faster calls of 318 | Prepared (s) |
| --- | ---: | ---: | ---: | ---: |
| Retained reference | 13.334754 | 3.051× | 18 | 9.688642 |
| Shared right ordinals | 13.324416 | 3.048× | 18 | 9.700364 |
| Projected replay | 13.431261 | 3.073× | 18 | 9.819525 |
| Membership projection | 14.041145 | 3.212× | 17 | 9.897430 |
| Integer membership | 14.241082 | 3.258× | 14 | 10.249401 |
| Strict reverse partitions | 13.253414 | 3.032× | 18 | 9.662257 |
| Moving frame edges | 13.338405 | 3.052× | 18 | 9.693688 |
| Group directory sizing | 13.214470 | 3.023× | 18 | 9.725029 |
| Dictionary predicate masks | 13.948152 | 3.191× | 18 | 10.404988 |
| Local read gaps | 13.296658 | 3.042× | 18 | 9.744944 |
| Integer frame totals | 13.049902 | 2.986× | 18 | 9.661607 |
| Ordered membership | 12.934707 | 2.959× | 18 | 9.484520 |
| Bound list positions | 13.049529 | 2.986× | 17 | 9.775344 |
| Bounded neighboring probes | 12.670139 | 2.899× | 18 | 9.454735 |
| Deferred candidate writes | 12.506166 | 2.861× | 18 | 9.326752 |
| Bounded navigation results | 12.444570 | 2.847× | 19 | 9.422988 |
| Shared subset grouping | 12.264979 | 2.806× | 19 | 9.220366 |
| Packed membership markers | 12.179290 | 2.786× | 19 | 8.825002 |
| Shared ordered distinct groups | 11.877877 | 2.717× | 19 | 8.712590 |
| Shared IPC subset reads | 11.751619 | 2.689× | 19 | 8.769762 |
| Whole window partitions | 11.421216 | 2.613× | 19 | 8.480214 |
| First Python declaration | 11.393180 | 2.607× | 19 | 8.502623 |
| Compact resident quantiles | 11.260104 | 2.576× | 19 | 8.392007 |
| Parquet footer preflight | 11.147063 | 2.550× | 19 | 8.400723 |
| Ordered Vortex scan delivery | 11.257631 | 2.576× | 19 | 8.315600 |
| Compact partition scatter | 11.264669 | 2.577× | 20 | 8.307406 |
| Optional client imports | Excluded due to test bytecode | — | — | — |
| Borrowed key inputs | 10.816653 | 2.475× | 20 | 8.161082 |
| Ordered compressed text | 10.819262 | 2.475× | 20 | 8.215333 |
| Selected offset spans | 10.812338 | 2.474× | 20 | 8.052163 |
| First COUNT batch | 10.761445 | 2.462× | 20 | 8.110724 |
| Boolean key directories | 10.702496 | 2.449× | 19 | 8.106436 |
| Bound integer group keys | 10.653632 | 2.437× | 20 | 8.084896 |
| Bounded integer extents | 10.701708 | 2.448× | 21 | 8.026023 |
| Hidden build text coverage | 11.519068 | 2.635× | 19 | 7.961169 |
| Resident decimal and list validation | 10.643095 | 2.435× | 20 | 7.618231 |
| Borrowed frame observations | 10.671642 | 2.442× | 19 | 7.652166 |
| Validated ordering keys | 11.632724 | 2.661× | 15 | 8.123985 |

## Validation and reproduction

Each isolated pass used two threads, a 2 GiB grant and the same guarded
489 requests in frozen order. Twelve additional interface controls stay
outside the timed groups. The 159 answer groups and all 10,311 rows
passed the frozen checks. Five public interfaces agreed on the small
Parquet controls. The receipts record no spill, denied reservation or
external execution. The original failures at 789 and 792 remain in the
earlier record. The table counts passed tests. Each revision also has
42 ignored native tests and three ignored CLI tests.

| Checks | Workspace | Native | CLI | Public | Installed | Reference | Evidence |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| [Shared right ordinals](shared-right-ordinals/receipt-audit.json) | 3,427 | 5,105 | 1,692 | 475 | 620 | 153 | [Source](shared-right-ordinals/work.csv) · [Operators](shared-right-ordinals/operator-work.csv) · [Answers](shared-right-ordinals/surface-audit.json) · [Comparison](shared-right-ordinals/comparison.json) |
| [Projected replay](projected-replay/receipt-audit.json) | 3,427 | 5,105 | 1,692 | 475 | 620 | 153 | [Source](projected-replay/work.csv) · [Operators](projected-replay/operator-work.csv) · [Answers](projected-replay/surface-audit.json) · [Comparison](projected-replay/comparison.json) |
| [Membership projection](held-membership-demand/receipt-audit.json) | 3,427 | 5,106 | 1,692 | 475 | 620 | 153 | [Source](held-membership-demand/work.csv) · [Operators](held-membership-demand/operator-work.csv) · [Answers](held-membership-demand/surface-audit.json) · [Comparison](held-membership-demand/comparison.json) |
| [Integer membership](signed-membership-directory/receipt-audit.json) | 3,427 | 5,107 | 1,692 | 475 | 620 | 153 | [Source](signed-membership-directory/work.csv) · [Operators](signed-membership-directory/operator-work.csv) · [Answers](signed-membership-directory/surface-audit.json) · [Comparison](signed-membership-directory/comparison.json) |
| [Strict reverse partitions](reverse-partition-scatter/receipt-audit.json) | 3,427 | 5,101 | 1,692 | 475 | 620 | 153 | [Source](reverse-partition-scatter/work.csv) · [Operators](reverse-partition-scatter/operator-work.csv) · [Answers](reverse-partition-scatter/surface-audit.json) · [Comparison](reverse-partition-scatter/comparison.json) |
| [Moving frame edges](moving-window-edges/receipt-audit.json) | 3,427 | 5,104 | 1,692 | 475 | 620 | 153 | [Source](moving-window-edges/work.csv) · [Operators](moving-window-edges/operator-work.csv) · [Answers](moving-window-edges/surface-audit.json) · [Comparison](moving-window-edges/comparison.json) |
| [Group directory sizing](source-sized-group-directory/receipt-audit.json) | 3,427 | 5,104 | 1,692 | 475 | 620 | 153 | [Source](source-sized-group-directory/work.csv) · [Operators](source-sized-group-directory/operator-work.csv) · [Answers](source-sized-group-directory/surface-audit.json) · [Comparison](source-sized-group-directory/comparison.json) |
| [Dictionary predicate masks](length-filter-masks/receipt-audit.json) | 3,427 | 5,108 | 1,692 | 475 | 620 | 153 | [Source](length-filter-masks/work.csv) · [Operators](length-filter-masks/operator-work.csv) · [Answers](length-filter-masks/surface-audit.json) · [Comparison](length-filter-masks/comparison.json) |
| [Local read gaps](local-file-read-gaps/receipt-audit.json) | 3,427 | 5,103 | 1,692 | 475 | 620 | 153 | [Source](local-file-read-gaps/work.csv) · [Operators](local-file-read-gaps/operator-work.csv) · [Answers](local-file-read-gaps/surface-audit.json) · [Comparison](local-file-read-gaps/comparison.json) |
| [Integer frame totals](exact-integer-frame-totals/receipt-audit.json) | 3,427 | 5,105 | 1,692 | 475 | 620 | 153 | [Source](exact-integer-frame-totals/work.csv) · [Operators](exact-integer-frame-totals/operator-work.csv) · [Answers](exact-integer-frame-totals/surface-audit.json) · [Comparison](exact-integer-frame-totals/comparison.json) |
| [Ordered membership](sealed-existence-orders/receipt-audit.json) | 3,427 | 5,109 | 1,692 | 475 | 620 | 153 | [Source](sealed-existence-orders/work.csv) · [Operators](sealed-existence-orders/operator-work.csv) · [Answers](sealed-existence-orders/surface-audit.json) · [Comparison](sealed-existence-orders/comparison.json) |
| [Bound list positions](bound-list-coordinates/receipt-audit.json) | 3,427 | 5,111 | 1,692 | 475 | 620 | 153 | [Source](bound-list-coordinates/work.csv) · [Operators](bound-list-coordinates/operator-work.csv) · [Answers](bound-list-coordinates/surface-audit.json) · [Comparison](bound-list-coordinates/comparison.json) |
| [Bounded neighboring probes](neighboring-key-probes/receipt-audit.json) | 3,427 | 5,112 | 1,692 | 475 | 620 | 153 | [Source](neighboring-key-probes/work.csv) · [Operators](neighboring-key-probes/operator-work.csv) · [Answers](neighboring-key-probes/surface-audit.json) · [Comparison](neighboring-key-probes/comparison.json) |
| [Deferred candidate writes](deferred-window-candidates/receipt-audit.json) | 3,427 | 5,114 | 1,692 | 475 | 620 | 153 | [Source](deferred-window-candidates/work.csv) · [Operators](deferred-window-candidates/operator-work.csv) · [Answers](deferred-window-candidates/surface-audit.json) · [Comparison](deferred-window-candidates/comparison.json) |
| [Bounded navigation results](navigation-winners/receipt-audit.json) | 3,427 | 5,119 | 1,692 | 475 | 620 | 153 | [Source](navigation-winners/work.csv) · [Operators](navigation-winners/operator-work.csv) · [Answers](navigation-winners/surface-audit.json) · [Comparison](navigation-winners/comparison.json) |
| [Shared subset grouping](shared-subset-grouping/receipt-audit.json) | 3,427 | 5,122 | 1,692 | 475 | 620 | 153 | [Source](shared-subset-grouping/work.csv) · [Operators](shared-subset-grouping/operator-work.csv) · [Answers](shared-subset-grouping/surface-audit.json) · [Comparison](shared-subset-grouping/comparison.json) |
| [Packed membership markers](complete-membership-markers/receipt-audit.json) | 3,427 | 5,138 | 1,692 | 475 | 620 | 153 | [Source](complete-membership-markers/work.csv) · [Operators](complete-membership-markers/operator-work.csv) · [Answers](complete-membership-markers/surface-audit.json) · [Comparison](complete-membership-markers/comparison.json) |
| [Shared ordered distinct groups](ordered-distinct-groups/receipt-audit.json) | 3,427 | 5,142 | 1,692 | 475 | 620 | 153 | [Source](ordered-distinct-groups/work.csv) · [Operators](ordered-distinct-groups/operator-work.csv) · [Answers](ordered-distinct-groups/surface-audit.json) · [Comparison](ordered-distinct-groups/comparison.json) |
| [Shared IPC subset reads](shared-file-bounds/receipt-audit.json) | 3,427 | 5,145 | 1,692 | 475 | 620 | 153 | [Source](shared-file-bounds/work.csv) · [Operators](shared-file-bounds/operator-work.csv) · [Answers](shared-file-bounds/surface-audit.json) · [Comparison](shared-file-bounds/comparison.json) |
| [Whole window partitions](whole-partition-workers/receipt-audit.json) | 3,427 | 5,145 | 1,692 | 475 | 620 | 153 | [Source](whole-partition-workers/work.csv) · [Operators](whole-partition-workers/operator-work.csv) · [Answers](whole-partition-workers/surface-audit.json) · [Comparison](whole-partition-workers/comparison.json) |
| [First Python declaration](deferred-python-owners/receipt-audit.json) | 3,427 | 5,145 | 1,692 | 557 | 620 | 153 | [Source](deferred-python-owners/work.csv) · [Operators](deferred-python-owners/operator-work.csv) · [Answers](deferred-python-owners/surface-audit.json) · [Comparison](deferred-python-owners/comparison.json) |
| [Compact resident quantiles](compact-resident-ranks/receipt-audit.json) | 3,427 | 5,148 | 1,692 | 475 | 620 | 153 | [Source](compact-resident-ranks/work.csv) · [Operators](compact-resident-ranks/operator-work.csv) · [Answers](compact-resident-ranks/surface-audit.json) · [Comparison](compact-resident-ranks/comparison.json) |
| [Parquet footer preflight](footer-reservations/receipt-audit.json) | 3,427 | 5,149 | 1,692 | 475 | 620 | 153 | [Source](footer-reservations/work.csv) · [Operators](footer-reservations/operator-work.csv) · [Answers](footer-reservations/surface-audit.json) · [Comparison](footer-reservations/comparison.json) |
| [Ordered Vortex scan delivery](range-prefixes/receipt-audit.json) | 3,427 | 5,150 | 1,692 | 475 | 620 | 153 | [Source](range-prefixes/work.csv) · [Operators](range-prefixes/operator-work.csv) · [Answers](range-prefixes/surface-audit.json) · [Comparison](range-prefixes/comparison.json) |
| [Compact partition scatter](compact-partition-scatter/receipt-audit.json) | 3,427 | 5,152 | 1,692 | 475 | 620 | 153 | [Source](compact-partition-scatter/work.csv) · [Operators](compact-partition-scatter/operator-work.csv) · [Answers](compact-partition-scatter/surface-audit.json) · [Comparison](compact-partition-scatter/comparison.json) |
| [Optional client imports](optional-client-operations/receipt-audit.json) | 3,427 | 5,150 | 1,692 | 491 | 620 | 153 | [Source](optional-client-operations/work.csv) · [Operators](optional-client-operations/operator-work.csv) · [Answers](optional-client-operations/surface-audit.json) · [Comparison](optional-client-operations/comparison.json) |
| [Borrowed key inputs](borrowed-inline-inputs/receipt-audit.json) | 3,427 | 5,153 | 1,692 | 475 | 620 | 153 | [Source](borrowed-inline-inputs/work.csv) · [Operators](borrowed-inline-inputs/operator-work.csv) · [Answers](borrowed-inline-inputs/surface-audit.json) · [Comparison](borrowed-inline-inputs/comparison.json) |
| [Ordered compressed text](compressed-text-mask/receipt-audit.json) | 3,427 | 5,157 | 1,692 | 475 | 620 | 153 | [Source](compressed-text-mask/work.csv) · [Operators](compressed-text-mask/operator-work.csv) · [Answers](compressed-text-mask/surface-audit.json) · [Comparison](compressed-text-mask/comparison.json) |
| [Selected offset spans](selected-offset-runs/receipt-audit.json) | 3,427 | 5,155 | 1,692 | 475 | 620 | 153 | [Source](selected-offset-runs/work.csv) · [Operators](selected-offset-runs/operator-work.csv) · [Answers](selected-offset-runs/surface-audit.json) · [Comparison](selected-offset-runs/comparison.json) |
| [First COUNT batch](first-count-domain/receipt-audit.json) | 3,427 | 5,159 | 1,692 | 475 | 620 | 153 | [Source](first-count-domain/work.csv) · [Operators](first-count-domain/operator-work.csv) · [Answers](first-count-domain/surface-audit.json) · [Comparison](first-count-domain/comparison.json) |
| [Boolean key directories](boolean-key-directories/receipt-audit.json) | 3,427 | 5,162 | 1,692 | 475 | 620 | 153 | [Source](boolean-key-directories/work.csv) · [Operators](boolean-key-directories/operator-work.csv) · [Answers](boolean-key-directories/surface-audit.json) · [Comparison](boolean-key-directories/comparison.json) |
| [Bound integer group keys](bound-integer-group-keys/receipt-audit.json) | 3,427 | 5,164 | 1,692 | 475 | 620 | 153 | [Source](bound-integer-group-keys/work.csv) · [Operators](bound-integer-group-keys/operator-work.csv) · [Answers](bound-integer-group-keys/surface-audit.json) · [Comparison](bound-integer-group-keys/comparison.json) |
| [Bounded integer extents](checked-integer-extents/receipt-audit.json) | 3,427 | 5,168 | 1,692 | 475 | 620 | 153 | [Source](checked-integer-extents/work.csv) · [Operators](checked-integer-extents/operator-work.csv) · [Answers](checked-integer-extents/surface-audit.json) · [Comparison](checked-integer-extents/comparison.json) |
| [Hidden build text coverage](checked-text-chunks/receipt-audit.json) | 3,427 | 5,170 | 1,692 | 475 | 620 | 153 | [Source](checked-text-chunks/work.csv) · [Operators](checked-text-chunks/operator-work.csv) · [Answers](checked-text-chunks/surface-audit.json) · [Comparison](checked-text-chunks/comparison.json) |
| [Resident decimal and list validation](native-domain-proofs/receipt-audit.json) | 3,427 | 5,166 | 1,692 | 475 | 620 | 153 | [Source](native-domain-proofs/work.csv) · [Operators](native-domain-proofs/operator-work.csv) · [Answers](native-domain-proofs/surface-audit.json) · [Comparison](native-domain-proofs/comparison.json) |
| [Borrowed frame observations](borrowed-frame-observations/receipt-audit.json) | 3,427 | 5,167 | 1,692 | 475 | 620 | 153 | [Source](borrowed-frame-observations/work.csv) · [Operators](borrowed-frame-observations/operator-work.csv) · [Answers](borrowed-frame-observations/surface-audit.json) · [Comparison](borrowed-frame-observations/comparison.json) |
| [Validated ordering keys](validated-ordering-keys/receipt-audit.json) | 3,427 | 5,171 | 1,692 | 475 | 620 | 153 | [Source](validated-ordering-keys/work.csv) · [Operators](validated-ordering-keys/operator-work.csv) · [Answers](validated-ordering-keys/surface-audit.json) · [Comparison](validated-ordering-keys/comparison.json) |

Run the [offline verifier](verify.py) from the repository root. It checks
the retained chain, per-request identities, saved comparison values,
answer and work receipts and both timing decisions. The compact
extracts link each row to its recorded packet digest. The private source
packets remain local. This check does not execute any queries.

```sh
python3 -IB docs/benchmarks/native-requests-source-reuse-2026-12-16/verify.py
```
