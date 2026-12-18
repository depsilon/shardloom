# Source reuse and shared operators · December 16–18, 2026 UTC

The retained build is `d076cefa1`. Its 318 matched requests took
**7.872397 s** of engine time. Its 159 prepared Vortex requests took
**5.635695 s**. The [previous series](../native-requests-operator-trials-2026-12-16/README.md)
ends at `b19a0d5f1`, the starting point for these comparisons.

## Complete engine totals

Each row compares one release build with its retained parent. The
original native rule required lower engine totals in both cohorts.
The maintainer retained [the first declaration change](#shared-frame-declarations)
for setup. The [client change](#optional-client-and-frame-methods) met
the subsequent setup, engine and workflow rule for both cohorts.

From [typed set declarations](#typed-set-declarations-and-optional-reports)
onward, keep a lower complete workflow total across all 489 compared
with the retained parent. Count setup, public collection and delivery
once each. A tie or increase drops the candidate. Keep the correctness,
resource, ownership, input and no-fallback checks. Preserve both native
references at `4e6986705` with 7.669422 s matched and 5.424282 s
prepared. Engine observations remain visible below in seconds.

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
| [Ordered report fields](ordered-report-fields/observations.csv) | `d53cce368` | `4cfb042b7` | 9.531346 | 7.309328 | Drop |
| [Adjacent DataFrame declarations](adjacent-bindings/observations.csv) | `7830f69f9` | `4cfb042b7` | 9.037922 | 6.873583 | Drop |
| [Counts of required fields](required-field-counts/observations.csv) | `aea1a66f0` | `4cfb042b7` | 9.507365 | 7.320281 | Drop |
| [Borrowed match positions](matched-input-positions/observations.csv) | `42d4819a6` | `4cfb042b7` | 9.619458 | 7.423006 | Drop |
| [Selected OnPair text](selected-onpair-text/observations.csv) | `e172dedd1` | `4cfb042b7` | 9.560117 | 8.622513 | Drop |
| [Shared grouped row counts](shared-file-group-count/observations.csv) | `739ac8a3b` | `4cfb042b7` | 9.046477 | 6.891456 | Drop |
| [Integer window ranks](window-ranks/observations.csv) | `5c387bc54` | `4cfb042b7` | 8.659477 | 6.942291 | Drop |
| [Shared IPC header bytes](retained-ipc-headers/observations.csv) | `6ce69565f` | `4cfb042b7` | 9.911124 | 7.020050 | Drop |
| [Character threshold bounds](character-thresholds/observations.csv) | `9ead60be0` | `4cfb042b7` | 9.814725 | 7.041508 | Drop |
| [Integer partition domains](ranked-window-domains/observations.csv) | `c260bf184` | `4cfb042b7` | 9.585107 | 6.935110 | Drop |
| [Three-valued membership](bound-lookup-truth/observations.csv) | `74f74553c` | `4cfb042b7` | 9.017049 | 6.864213 | Drop |
| [Shared navigation rows](shared-navigation-domains/observations.csv) | `f1624d5b5` | `4cfb042b7` | 8.928691 | 6.893109 | Drop |
| [Distinct integer contributions](exact-contributions/observations.csv) | `635c40634` | `4cfb042b7` | 8.955407 | 6.841531 | Keep |
| [Dedicated grouped states](dedicated-group-state/observations.csv) | `851ba34d9` | `635c40634` | 8.920356 | 6.845591 | Drop |
| [Grouped membership bits](filtered-set-bits/observations.csv) | `4ea777207` | `635c40634` | 8.947800 | 6.967583 | Drop |
| [Dimension key labels](repeated-build-labels/observations.csv) | `710cbe8cd` | `635c40634` | 8.957221 | 6.833102 | Drop |
| [Partition prefix offsets](ranked-partition-boundaries/observations.csv) | `9d3dc53de` | `635c40634` | 8.920149 | 6.895631 | Drop |
| [Stable integer order](stable-integer-order/observations.csv) | `a4f0bc8a8` | `635c40634` | 8.471663 | 6.606225 | Keep |
| [Hidden Vortex token runs](shared-token-directory/observations.csv) | `276bc8ff8` | `a4f0bc8a8` | 8.398280 | 5.844164 | Keep |
| [Grouped match contributions](matched-group-contributions/observations.csv) | `80b18fae2` | `276bc8ff8` | 8.415260 | 5.833081 | Drop |
| [Source-order rolling frames](ordered-rolling-frames/observations.csv) | `d7ae065aa` | `276bc8ff8` | 7.868644 | 5.630662 | Keep |
| [Terminal integer count merge](terminal-count-ownership/observations.csv) | `b9ef75679` | `d7ae065aa` | 7.814703 | 5.525886 | Keep |
| [Dictionary and integer pairs](compound-key-directory/observations.csv) | `4586b405a` | `b9ef75679` | 7.833511 | 5.536970 | Drop |
| [Verified integer join steps](verified-integer-steps/observations.csv) | `80ed17090` | `b9ef75679` | 7.832675 | 5.564978 | Drop |
| [Promoted integer moments](promoted-grouped-moments/observations.csv) | `00cb0f9e7` | `b9ef75679` | 7.803526 | 5.539809 | Drop |
| [Total ordered projections](total-ordered-projection/observations.csv) | `562d93ef3` | `b9ef75679` | 7.784082 | 5.548125 | Drop |
| [Referenced dictionary counts](dictionary-count-frequencies/observations.csv) | `693de6cfb` | `b9ef75679` | 7.898756 | 5.609698 | Drop |
| [Indexed median blocks](dense-quantile-intervals/observations.csv) | `9a1d7e3d4` | `b9ef75679` | 7.731956 | 5.483328 | Keep |
| [Union count weights](filtered-union-count/observations.csv) | `a47a25567` | `9a1d7e3d4` | 7.626941 | 5.545867 | Drop |
| [Grouped list spans](grouped-list-spans/observations.csv) | `4e6986705` | `9a1d7e3d4` | 7.669422 | 5.424282 | Keep |
| [Counts over two retained readers](retained-count-selection/observations.csv) | `a4dae0b4f` | `4e6986705` | 7.638835 | 5.488136 | Drop |
| [Ordered byte lengths](winner-byte-lengths/observations.csv) | `ec18c408f` | `4e6986705` | 8.274072 | 5.980351 | Drop |
| [Bounded calendar projection](bounded-calendar-projection/observations.csv) | `4cce95f2d` | `4e6986705` | 8.225558 | 6.051145 | Drop |
| [Shared frame declarations](shared-frame-declarations/observations.csv) | `c80b6e2dd` | `4e6986705` | 8.045668 | 5.881832 | Keep for setup |
| [Incremental ordered retention](incremental-order-retention/observations.csv) | `6321b06ba` | `c80b6e2dd` | 8.234791 | 5.910874 | Drop |
| [Optional client and frame methods](deferred-client-methods/observations.csv) | `795b6234e` | `c80b6e2dd` | 7.857546 | 5.627257 | Keep for setup |
| [Typed set declarations and optional reports](typed-declaration-owners/observations.csv) | `d076cefa1` | `795b6234e` | 7.872397 | 5.635695 | Keep for workflow |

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

### Ordered report fields

The public request tried to combine ordered report fields in batches
and reuse the current grant and owned strings. Two additional CLI tests
checked the position of repeated fields and the order of wide batches.

The complete engine totals rose by 0.497861 s on matched inputs and
0.446725 s on prepared inputs. Among them, 293 of 318 matched requests
and 152 of 159 prepared requests were slower. Time inside the public
call outside the engine also rose in both groups. These observations
do not isolate the source of those increases. Retain the existing
report owner.

### Adjacent DataFrame declarations

This binding combined adjacent DataFrame SQL scopes in one call to
the Rust binder. It kept the original declarations, aliases, diagnostic
order and input owners. The native extension changed. The CLI binary
matched its parent byte for byte.

Engine time rose by 0.004437 s on matched calls and 0.010979 s on
prepared inputs. In the 56 matched joins the engine total fell from
1.892092 to 1.889466 s while the public total rose from 2.218655 to
2.219802 s. The 28 prepared joins rose on both clocks. The observation
does not justify combining the handoffs. Retain the original binder.

### Counts of required fields

A count over a required integer or Boolean needed only the selected
population. All eight matched string filters went from two input fields
to one. Their data reads fell from 110,676,744 to 49,708,038 bytes.
Request 755 read 1,878,623 bytes instead of 11,816,201. Completed reads
across the four prepared filters fell from 11,326,088 to 2,750,488 bytes.
These two sets of filters saved 0.009406374 s and 0.003658415 s.

The complete matched total rose by 0.473880006 s and the prepared
total by 0.457677707 s. There were 270 matched and 135 prepared
increases. The largest increases were outside the target. This single
observation cannot attribute them to the projection. Drop the change.

### Borrowed match positions

The exact match cache borrowed the accepted positions and one
resident buffer. All 20 matched and ten prepared requests for the
entity inner, product inner and entity left groupings ran slower.
Their engine totals went from 1.302291 to 1.428930 seconds and
2.056397 to 2.231623 seconds respectively. Request 791 added 80.544
ms. Both complete totals rose. There were also losses outside joins,
including 50.819 ms for Parquet high-cardinality grouping, so this
pass does not isolate a cost for borrowing a position. Drop the change.

### Selected OnPair text

The focused OnPair check visited the four selected positions once
per execution with no text gathers. Request 791 nevertheless rose
from 1.299770 to 1.664621 seconds. Star products first added 308.377
ms on prepared Vortex. Of the requests with no direct aggregate
matches, 223 of 256 matched and 116 of 128 prepared were slower.
That spread prevents assigning the whole loss to text validation.
Both complete engine totals rose. Drop the change.

### Shared grouped row counts

The focused tests proved ordinary stored-key counts can retain a
projected scan under shared state and still preserve the bounded
partition worker for descending counts. The frozen suite has no direct
plain grouped COUNT(*) case. High-cardinality COUNT(column) controls
saved 0.377 ms matched and 1.841 ms prepared. The two large matched
rolling windows added 12.654 ms and prepared request 791 added
16.928 ms. Neither cohort improved overall. Drop the change without
attributing the unrelated losses to the grouped-count kernel.

### Integer window ranks

Each of the eight matched and four prepared shuffled windows
improved. Their engine totals fell from 619.132 to 83.043 ms and
from 310.014 to 41.018 ms respectively. The complete matched total
fell 374.008 ms. The complete prepared total rose 79.687 ms even
with the window savings. Join 791 added 100.289 ms outside the
changed window operator. A single pass cannot attribute that
movement to this change. Keep the previous parent.

### Shared IPC header bytes

The six IPC EXCEPT and INTERSECT requests fell from 319.022
to 204.717 ms with five improvements. Both million-row cases
delivered 1,000,000 rows instead of 1,348,776. Data reads fell
by 123 each, with the same total data and metadata bytes.
EXCEPT saved 106.140 ms and INTERSECT added 4.941 ms.
The complete matched and prepared engine totals increased by
877.640 and 157.446 ms. The largest loss was 135.541 ms on
an IPC DISTINCT outside the changed subset. Keep the original
parent and preserve these observations.

### Character threshold bounds

Five of eight matched string filters improved, but together they
increased from 374.088 to 401.804 ms. IPC 633 and 758 added
15.200 and 28.647 ms. Parquet 755 saved 23.670 ms. Three of
four prepared filters improved, falling from 85.989 to 73.446 ms
together. Vortex 785 saved 17.745 ms.

The matched engine total rose by 781.240 ms and the prepared
total by 178.905 ms. The largest losses were IPC DISTINCT 735
and Vortex full outer grouping 709, outside the filter. Both
complete totals lost. Keep the parent.

### Integer partition domains

Exact integer bounds reduced all twelve shuffled windows. The eight
matched requests fell from 0.619131916 to 0.070280416 engine seconds.
The four prepared requests fell from 0.310014292 to 0.034568583. All
twelve million-row windows also improved. Across all windows, 20/26
matched and 11/13 prepared were faster. Their totals fell from
1.979778456 to 1.341647622 and from 0.894292959 to 0.539314208.
Both complete totals rose. The largest losses were 735 (IPC DISTINCT)
and 791 (Vortex join). Neither is a window. One observation cannot
attribute their movements to rank placement.

Before building the release, preflight caught a renamed interleaved
window pressure test. Both versions passed with 8,193 rows and the
tight grant. The revised version checks one exact partition domain.
The inventory pinned both source blobs and that single name change
separately from seven additions. All ignored tests remained pinned.
No timing had started.

### Three-valued membership

The direct membership filter reduced five of six matched NULL-aware
anti queries and all three prepared queries. Their engine totals
fell from 0.239663791 to 0.238838460 and from 0.328103958 to
0.326237584. Positive membership moved from 0.001478084 to
0.001526458 and from 0.000506083 to 0.000496458.

The complete matched total fell by 0.016435911. The prepared total
rose by 0.001609555. Request 791 alone took an extra 0.013373249.
That join does not exercise the change. One pass cannot separate
variation from a causal effect. The complete-cohort rule retains
the parent.

### Shared navigation rows

All twelve matched LEAD and LAG requests improved. Their engine
total fell from 0.783110957 to 0.678113001. Only one of six prepared
requests improved, with the total rising from 0.325174418 to
0.332136335. Shuffled and million-row LAG reported two operator
workers on Parquet and Arrow IPC. Prepared Vortex still reported
one. LEAD also stayed at one on those profiles. Shared ranking and
worker selection changed together, so this pass does not isolate
the benefit of the split.

The complete matched total fell while the complete prepared total
rose. The largest individual increase was 0.023182666 on prepared
join 791. Keep the previous parent.

### Distinct integer contributions

Five of six matched DISTINCT requests improved, with their engine
total moving from 0.195331083 s to 0.195069583 s. Two of three
prepared requests improved, from 0.096347624 s to 0.095701791 s
in total. Both complete cohorts improved. The nine targeted requests
together saved less than a millisecond. This pass cannot attribute
the full improvement to the contribution table. The largest individual
losses were request 779 on Parquet and request 791 on Vortex.

### Dedicated grouped states

Omitting the unused accumulator lowered the engine total of the
median, deviation and variance requests on both inputs. Fourteen
of eighteen matched requests improved, from 0.551726333 s to
0.527373504 s in total. Eight of nine prepared requests improved,
from 0.273694250 s to 0.261643833 s. The largest gains came from
deviation on the million-row profile.

The complete matched total fell by 0.035051044 s. The complete
prepared total rose by 0.004059875 s. Grouping 789 and full outer
join 709 added 0.009687542 s and 0.009208 s respectively. The
measurements do not establish why those requests moved. Keep
the previous parent.

### Grouped membership bits

One bit per group improved seven of twelve matched EXCEPT and
INTERSECT calls. Their combined engine time fell from 0.427525667
to 0.426472709 seconds. Four of six prepared calls improved, but
their combined time rose from 0.108140584 to 0.113621959 seconds.
Prepared EXCEPT 718 added 0.005412125 seconds. The full matched
total fell by 0.007607052 seconds and prepared Vortex rose by
0.126052129 seconds. Join 791 accounts for 0.051648 seconds of the
increase. It does not exercise the membership bits. Keep the parent.

Before any scoring, the three-row streaming ingest test observed
zero elapsed source pull time and failed its positive-time assertion.
The unchanged binary passed the isolated test. A fresh complete
validation of the same source passed all 5,171 active native tests.
The first result and checksums remain separate. The scored pass ran
once after those checks.

### Dimension key labels

Reusing short build labels improved seven of twenty matched calls
to the main join, the product inner grouping and the entity left
grouping. Their combined engine time fell from 1.306515793 to
1.306022335 seconds. Five of ten prepared calls improved, from
2.050584250 to 2.028521874 seconds in total. Join 791 alone saved
0.029762042 seconds while entity left grouping 705 added 0.010585
seconds. The full matched cohort rose by 0.001813933 seconds and
the prepared cohort fell by 0.008429204 seconds. Keep the parent.

### Partition prefix offsets

All nine ROW_NUMBER requests improved with per-partition candidate
bounds. Their summed engine time fell from 0.209736958 to 0.181310332
seconds on the matched files and from 0.101470000 to 0.089140750
seconds on prepared Vortex. The complete matched cohort fell by
0.035258617 seconds while the prepared cohort rose by 0.054099353.
Prepared join 791 and rolling window 794 added 0.023678 and 0.014935
seconds respectively. Neither runs the changed ROW_NUMBER prefix.
The underlying cause of these increases is unknown. Keep the parent.

Preflight mistook a moved test attribute for a new test with an old
name. Both test source blobs were pinned. The inventory verified the
original case and two new cases separately before timing.

### Stable integer order

Stable counting sort placed equal keys in source order using one
cursor per integer and a separate NULL cursor. All twelve shuffled
windows improved. Their combined engine time fell from 0.628459250
to 0.084580666 seconds on the matched files and from 0.311645000
to 0.041776625 seconds on prepared Vortex. Across all windows, 18
of 26 matched and seven of thirteen prepared calls improved. Total
window engine time fell from 1.998358665 to 1.447401498 seconds
and from 0.898277209 to 0.626818085 seconds respectively.

Both complete engine totals fell. Other matched families together
increased by 0.067213 seconds. High-cardinality groupings 742, 750
and 789 each added about 0.018 seconds. A single pass cannot
establish why these calls moved. Check them when changing the final
group merge. Before scoring, an exhausted grant recorded an avoidable
reservation denial. The shared headroom check fixed it. The original
test and all 121 other focused tests passed unchanged.

### Hidden Vortex token runs

The new build owner kept a charged directory of physical token runs.
Only selected, unproved build positions could avoid gathering a hidden
value. Prepared join 791 fell from 1.310146959 to 0.622284750 seconds.
Join 704 saved another 0.035740 seconds. Across the four prepared
requests for this join shape the total fell from 1.478895335 to
0.754711834 seconds. Request 791 has no matched public comparison.

Both complete engine totals improved. Full outer grouping 709 added
0.018609 seconds. The prepared optimizer directly targets Vortex
OnPair runs. A single pass cannot attribute the changes on other
inputs to that mechanism.

Preparation stopped before execution when the protocol guard first
saw the new optional reference to the locked codec. The manifest and
lockfile bytes matched the earlier selected OnPair trial. The same
runner, with the updated revision and tree, verified their identities
before the only timed pass. The original refusal remains recorded.

### Grouped match contributions

Reusing repeated matches cut the 20 targeted matched joins from
1.307252414 to 1.301767625 s. Their ten prepared counterparts rose
from 1.338161833 to 1.339537584 s. Across the complete cohorts the
matched total rose from 8.398279590 to 8.415259829 s and the prepared
total fell from 5.844163628 to 5.833080835 s. The largest matched
increase was 10.663 ms on window 743. Prepared join 706 rose 5.464 ms.
Keep the token directory as the parent.

### Source-order rolling frames

After proving forward source order, each partition kept its own
bounded frame. On the eight matched rolling sums, engine time fell
from 0.853830085 to 0.318869001 s. The four prepared sums fell from
0.397214917 to 0.131298458 s. All three formats improved on the
million-row and five-million-row inputs. All six small and shuffled
sums slowed. None of those individual increases exceeded 0.5 ms.

Both complete engine totals fell. Outside the rolling sums, the
largest increase was 44.264 ms for prepared top-k 792. Join 791
added 10.868 ms. The largest matched increase was 3.570 ms in
high-cardinality grouping 742. Keep these observations separate
from the frame effect.

### Terminal integer count merge

The last scan merge combined both workers' counts for each integer
before ranking. High-cardinality grouping improved from 0.553165250
to 0.512060540 s for the eight matched files and from 0.271292166
to 0.248590542 s for the four prepared inputs. Requests 742, 750
and 789 saved 19.775, 18.859 and 20.826 ms respectively. The one
increase among the twelve was 0.013 ms in shuffled Vortex 451.

The first integration fixture used a single worker and never entered
the parallel merge. Keep it as the negative control. Both four-worker
forms proved 4,096 overlapping groups and 37 retained positions. The
complete matched and prepared totals fell. The largest individual
increases were 1.865 ms in matched 763 and 3.744 ms in prepared 791.
Do not attribute improvements outside grouping to the terminal merge.

### Dictionary and integer pairs

The trial tested a shared dictionary snapshot with a bounded integer
axis. EXCEPT, INTERSECT and UNION DISTINCT together took 0.615864793
instead of 0.605810332 s across the 18 matched calls. The nine prepared
requests took 0.184937042 instead of 0.184692668 s. Three matched
and three prepared calls improved. The complete engine totals rose.

Matched IPC EXCEPT 581 added 7.059 ms. Prepared full outer grouping
709 added 11.138 ms while join 791 saved 9.757 ms. Keep the previous
directory behavior and the terminal count merge.

### Verified integer join steps

The build checked every physical key for a fixed integer step before
sharing the result with source filters and exact probes. The 18 matched
semi, anti and product left join calls took 0.295563584 s compared with
0.291517918 s. None improved. Four of nine prepared calls improved but
their combined time rose from 0.423314874 to 0.425518999 s.

The work receipts give a narrower view of activation. Nine full outer
or product left joins recorded zero retained filter bytes instead of
512, 16,384 or 131,072. Those six matched calls fell from 0.244934875
to 0.234959251 s, and the three prepared calls fell from 0.517742083
to 0.514360750 s. Seven of the nine improved. These overlapping
observations cannot establish a gain for the complete cohorts.

The largest increases were 2.787 ms on matched 497 and 39.802 ms
on prepared grouping 789. Join 791 fell by 12.918 ms. Both complete
totals rose. Keep the existing consecutive-key check and exact index.

### Promoted integer moments

The aggregate allocated centered state only after a second valid
integer. Every shuffled and million-row deviation and variance case
improved. Ten of twelve matched and four of six prepared requests
improved overall. The targeted sums fell from 0.327149626 to
0.300128875 s and from 0.163234665 to 0.151826251 s respectively.

The complete matched total fell by 11.177 ms. The prepared total rose
by 13.923 ms. Full outer grouping 709 added 36.035 ms and join 791
saved 21.774 ms. The single pass does not identify a cause for those
changes. Keep the existing centered state and the retained parent.

### Total ordered projections

The first focused checks showed zero delayed rows because a compiled
file scan already owned its expressions. Checking the original scan
declaration while executing the compiled owner fixed admission. Both
plan forms now validate 8,192 inputs and evaluate 36 winning positions
including the offset. A possible overflow still checks the full batch.

All nine calendar calls improved, saving 78.721 ms on matched files
and 31.493 ms on prepared Vortex. The three prepared arithmetic
calls together added 5.557 ms. The three prepared nullable expressions
added 2.530 ms. Across the three shapes, the 18 matched calls fell
from 0.315831288 to 0.232352211 s and the nine prepared calls fell
from 0.164410540 to 0.141005042 s.

The peak retained prefix buffer shrank in every calendar request
(744 to 620 or 768 to 640 bytes). It grew by 248 or 256 bytes for
each binary integer expression and by four or five bytes for each
nullable one. A narrower future proof could require a single verified
source value whose stored width is smaller than the output. It would
exclude the two-input range scan and any wider retained projection.

The complete matched cohort improved by 30.621 ms but prepared
Vortex rose by 22.239 ms. Prepared 709 and 706 added 16.192 ms and
9.340 ms respectively. A lower combined time cannot override that
decision. Keep the ordinary projection.

### Referenced dictionary counts

The first worker check found that a batch can contain more than
one dictionary. Use the normalized ranges of the checked value
owner. The revised one- and four-worker tests checked all 32,768
codes with no code copies for an admitted count. Counting a nullable
sibling still copied all 32,768, preserving its own validity.

Seven of eight matched string filters improved, from 0.373698707
to 0.366412292 s in total. All four prepared filters improved, from
0.085666334 to 0.053075875 s. Request 785 alone saved 26.086 ms.
These observations do not measure how many codes each frozen
request used. The code counters above come from the focused checks.

The full matched total rose 84.053 ms and the prepared total rose
83.812 ms. Request 750 added 9.122 ms. Prepared joins 709 and 705
added 28.965 and 23.337 ms respectively. Keep the previous parent.

### Indexed median blocks

The shared rank tree can pack a dense interval after 512 valid
observations. Sparse outliers remain in that tree. A two-group
check paired one dense key range with one sparse range. It used 128
blocks, updated them 3,584 times and visited at most 128 to find
both middle ranks. The endpoints were -6 and 0. The median was -3.
Separate checks covered cancelled updates, denied reservations, holes
and all adjacent ranks at both integer limits.

The six matched medians fell from 0.219910375 to 0.127554416 s.
The three prepared medians fell from 0.107197583 to 0.061378834 s.
Requests 534, 585 and 703 accounted for 134.057 ms of the 138.175 ms
saved. The smallest IPC and Vortex cases rose 0.001 and 0.016 ms.

The matched engine total fell 82.747 ms despite 193 slower calls.
Prepared Vortex fell 42.558 ms despite 87 slower calls. Requests 742
and 705 added 2.725 and 5.527 ms respectively. The twelve interface
controls added 0.805 ms. Retain the interval and its memory checks.

### Union count weights

Five of six matched UNION ALL counts improved, taking 0.135632583 s
after 0.234312249 s. All three prepared counts improved, taking
0.015320667 s after 0.044974999 s. The smallest IPC case added
0.026 ms.

Million-row Parquet 642 and Vortex 715 each delivered 1,000,000
rows after 1,348,776. Source and operator workers rose from one
to two in each case. IPC 641 still used one worker and replayed
the complete left input. In 715 completed reads fell from 738 to
370, but copied segment bytes grew from 682,864 to 1,177,600.
The observations cannot separate scheduling from removed work.

The complete matched total fell 105.015 ms. Prepared Vortex rose
62.539 ms, including 46.783 ms in top-k 792 and 17.518 ms in join
709. The smaller combined total does not meet the two decisions.
Retain the previous implementation.

### Grouped list spans

A held Vortex input can keep a pass-through ID after local readers
would have removed it. The first tests returned the correct values
but observed no span updates. The corrected owner checks every
remaining integer field in projection order. It shares the existing
list walk and aggregate update. The long-parent check used five
parent mappings for 6,147 child positions instead of 6,147. Empty,
NULL, overlapping and sliced lists preserved their expected results.

All nine list reductions improved. The six matched requests fell from
0.172339083 to 0.125641750 s. The three prepared requests fell from
0.093634418 to 0.071158791 s. The million-row Parquet, IPC and
Vortex cases saved 22.331, 19.737 and 20.098 ms respectively.

The complete matched total fell 62.534 ms despite 130 slower calls.
Prepared Vortex fell 59.046 ms despite 57 slower calls. The largest
increases were 3.285 ms in matched join 759 and 5.360 ms in prepared
top-k 792. Keep the span change and its checked lifetime.

### Counts over two retained readers

The two readers had to resolve the same immutable definition
and published relation. The full first input fixed group order.
The filtered reader contributed a second count only where a valid
argument met a true predicate. A separate NULL argument could
still produce a group with count zero. Refusal, cancellation and
consumer failure had to release the grant.

All nine target requests improved. The six matched calls fell from
0.159826833 to 0.117849000 s. The three prepared calls fell from
0.065340249 to 0.044023501 s. Each million-row call still reported
one million delivered rows, one million materialized rows and one
reuse. These counters cannot establish how long the lease was held.

The matched total fell 30.587 ms. The full prepared total rose
63.854 ms, including 25.882 ms in join 791, 14.232 ms in join 709
and 14.026 ms in join 705. Keep the prior reader and aggregate
owners. Do not attribute the unrelated join movement to the mask.

### Ordered byte lengths

The ordered prefix delayed a byte length until after ranking. All nine
prefixes retained more bytes. The three million-row cases increased from
744 to 961 bytes. IPC 630 improved by 1.275 ms. Parquet 634 and Vortex
688 added 7.661 and 13.703 ms respectively. The six matched calls rose
from 0.084718001 to 0.092781500 s. The three prepared calls rose from
0.022484000 to 0.037070042 s.

Matched engine time rose by 0.604650420 s and prepared engine time
by 0.556068489 s. The largest increases were outside the projection.
Parquet 742 rose by 35.861 ms and Vortex 791 by 62.584 ms. Of the
318 matched calls, 291 slowed. Of the 159 prepared calls, 151 slowed.
The pass cannot assign all of those changes to the byte length.
Keep the earlier integer payload and the measured parent.

### Bounded calendar projection

All nine calendar calls improved. The six matched calls fell from
0.124720 s to 0.052544 s. The three prepared calls fell from
0.057181 s to 0.026114 s. The binder kept one Date32 payload for
ordering and evaluated the date function only for ranked positions.
Every input still underwent validation. The 8,192-row control evaluated
36 positions including five skipped by OFFSET. An invalid date outside
the final positions still failed. Peak retained bytes on the nine
requests fell from 768 to 640 or from 744 to 620.

Matched engine time rose by 0.556136 s. Prepared time rose by
0.626863 s. Matched call 762 rose by 0.059466 s and prepared call
705 by 0.108469 s. In total 278 matched and 146 prepared calls
were slower. These changes extend beyond the affected operator.
One pass cannot isolate their cause. Keep the parent and the
[recorded workflow clocks](bounded-calendar-projection/public-clocks.csv).

### Shared frame declarations

All 459 fresh DataFrame requests spent less time on setup. Their
combined setup fell from 30.766947 s to 23.414229 s. Optional
operations and report declarations load only at their owner. The 47
construction controls produced equivalent plans after normalizing
generated aliases. Common setup compiled 636,103 bytes of package
source, down from 763,447. All 194 public signatures and docstrings
matched. Neither source tree had package bytecode at launch.

Across all 489 calls setup fell from 31.007 s to 23.610 s and
complete workflow time fell from 47.179 s to 41.067 s. Both native
artifacts were byte-identical. Matched engine time rose by 0.376246 s
and prepared engine time rose by 0.457550 s. Engine time rose on 294
matched and 155 prepared calls. One comparison cannot assign those
movements to the Python changes. The engine rule returned Drop. On December 18, 2026 the maintainer
retained this change for first use. Complete workflows improved on
450 of 489 requests, including 447 of 459 DataFrame requests. Keep
both prior engine references for subsequent native decisions.
The [client identity](shared-frame-declarations/python-identity.json)
ties the module counts and bytecode checks to both sealed runs. The
[six clocks](shared-frame-declarations/public-clocks.csv) include
the complete setup and delivery costs.

### Incremental ordered retention

The four prepared top-K requests fell from 0.463711 to 0.322464 s.
All four improved, including 0.112141 s saved in request 792. The
eight matched requests fell from 0.238228 to 0.235697 s in total,
with three individually faster. The trial checked every input, then
copied only new winners under bounded segment and memory limits.
Ties, losing rows with invalid values and repeated replacement were
checked independently.

Across all families the matched engine total rose by 0.189123 s and
prepared by 0.029042 s against the first-use parent. Neither beat
the retained native references. Keep the original owner and the
[workflow observations](incremental-order-retention/public-clocks.csv).
The local improvement does not establish an overall gain.

### Optional client and frame methods

The client and DataFrame classes now bind optional methods on demand.
The same 47 declarations produced equivalent plans. Together they
compiled 515,418 bytes of package source, down from 636,103. The
[client identity](deferred-client-methods/python-identity.json) records
the unchanged extension and executable and both clean source imports.

Setup across all 489 requests fell from 23.610 s to 18.070 s. Every
DataFrame setup improved. Complete workflows fell from 41.067 s to
35.006 s, with 483 improvements including 458 of 459 DataFrame calls.
The [paired clocks](deferred-client-methods/public-clocks.csv) show
3.916 s less total workflow time for matched inputs and 2.111 s less
for prepared Vortex. The 12 interface controls saved another 0.034 s.

Matched and prepared engine totals fell by 0.188122 s and 0.254575 s
against the retained parent. Both remain above the native references.
The change qualifies for first use under the December 18 decision.
Keep the native references. This comparison does not establish that
deferring Python methods accelerated native execution.

### Typed set declarations and optional reports

All 489 requests passed. Setup fell on 458 of 459 DataFrame requests.
The 47 declaration controls kept the same normalized operations. The
set declarations opened no native sessions during construction, down
from four. Loading context reports on demand also reduced the source
compiled for a simple context and scan from 878,185 to 701,051 bytes.

The [six clocks](typed-declaration-owners/public-clocks.csv) show
2.281447 s less setup and 2.095168 s less complete workflow time.
Matched workflows fell by 1.374922 s and prepared workflows by
0.705511 s. Matched engine time rose by 0.014851 s and prepared
engine time rose by 0.008439 s. The [client identity](typed-declaration-owners/python-identity.json)
shows unchanged native binaries. The original engine decision was Drop.
On December 18 the maintainer selected total workflow time across
all 489 requests. Keep this change under that rule. It improved 466
workflows, including 453 of 459 DataFrame calls. The engine references
stay unchanged. One observation cannot isolate the cause of the
engine differences.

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
| Ordered report fields | 293 | 750 arrow-ipc `high_cardinality_group` +0.057091 s | 152 | 791 vortex `join` +0.085452 s |
| Adjacent DataFrame declarations | 146 | 779 parquet `window` +0.004891 s | 74 | 705 vortex `entity_left_group` +0.013034 s |
| Counts of required fields | 270 | 742 parquet `high_cardinality_group` +0.052855 s | 135 | 791 vortex `join` +0.119814 s |
| Borrowed match positions | 291 | 742 parquet `high_cardinality_group` +0.050819 s | 152 | 791 vortex `join` +0.080544 s |
| Selected OnPair text | 275 | 742 parquet `high_cardinality_group` +0.064519 s | 144 | 791 vortex `join` +0.364851 s |
| Shared grouped row counts | 158 | 779 parquet `window` +0.007385 s | 84 | 791 vortex `join` +0.016928 s |
| Integer window ranks | 175 | 762 arrow-ipc `join` +0.024808 s | 92 | 791 vortex `join` +0.100289 s |
| Shared IPC header bytes | 184 | 735 arrow-ipc `distinct` +0.135541 s | 86 | 704 vortex `join` +0.018912 s |
| Character threshold bounds | 183 | 735 arrow-ipc `distinct` +0.075557 s | 95 | 709 vortex `full_outer_group` +0.032972 s |
| Integer partition domains | 184 | 735 arrow-ipc `distinct` +0.151387 s | 104 | 791 vortex `join` +0.079310 s |
| Three-valued membership | 105 | 340 arrow-ipc `window` +0.003284 s | 46 | 791 vortex `join` +0.013373 s |
| Shared navigation rows | 120 | 762 arrow-ipc `join` +0.003366 s | 64 | 791 vortex `join` +0.023183 s |
| Distinct integer contributions | 149 | 779 parquet `window` +0.007432 s | 94 | 791 vortex `join` +0.005370 s |
| Dedicated grouped states | 137 | 762 arrow-ipc `join` +0.008483 s | 68 | 789 vortex `high_cardinality_group` +0.009688 s |
| Grouped membership bits | 122 | 742 parquet `high_cardinality_group` +0.013289 s | 65 | 791 vortex `join` +0.051648 s |
| Dimension key labels | 184 | 245 arrow-ipc `window_lead` +0.003609 s | 87 | 705 vortex `entity_left_group` +0.010585 s |
| Partition prefix offsets | 153 | 743 arrow-ipc `window` +0.004328 s | 79 | 791 vortex `join` +0.023678 s |
| Stable integer order | 146 | 742 parquet `high_cardinality_group` +0.018640 s | 73 | 789 vortex `high_cardinality_group` +0.018256 s |
| Hidden Vortex token runs | 121 | 758 arrow-ipc `string_filter` +0.002829 s | 63 | 709 vortex `full_outer_group` +0.018609 s |
| Grouped match contributions | 201 | 743 arrow-ipc `window` +0.010663 s | 92 | 794 vortex `window` +0.006499 s |
| Source-order rolling frames | 206 | 742 parquet `high_cardinality_group` +0.003570 s | 100 | 792 vortex `top_k` +0.044264 s |
| Terminal integer count merge | 98 | 763 arrow-ipc `multikey_group` +0.001865 s | 49 | 791 vortex `join` +0.003744 s |
| Dictionary and integer pairs | 178 | 581 arrow-ipc `set_except_reduction` +0.007059 s | 79 | 709 vortex `full_outer_group` +0.011138 s |
| Verified integer join steps | 188 | 497 arrow-ipc `nullable_expression_order` +0.002787 s | 84 | 789 vortex `high_cardinality_group` +0.039802 s |
| Promoted integer moments | 183 | 758 arrow-ipc `string_filter` +0.003044 s | 97 | 709 vortex `full_outer_group` +0.036035 s |
| Total ordered projections | 206 | 750 arrow-ipc `high_cardinality_group` +0.005460 s | 107 | 709 vortex `full_outer_group` +0.016192 s |
| Referenced dictionary counts | 229 | 750 arrow-ipc `high_cardinality_group` +0.009122 s | 96 | 709 vortex `full_outer_group` +0.028965 s |
| Indexed median blocks | 193 | 742 parquet `high_cardinality_group` +0.002725 s | 87 | 705 vortex `entity_left_group` +0.005527 s |
| Union count weights | 122 | 758 arrow-ipc `string_filter` +0.003008 s | 75 | 792 vortex `top_k` +0.046783 s |
| Grouped list spans | 130 | 759 parquet `join` +0.003285 s | 57 | 792 vortex `top_k` +0.005360 s |
| Counts over two retained readers | 179 | 669 arrow-ipc `entity_left_group` +0.001806 s | 99 | 791 vortex `join` +0.025882 s |
| Ordered byte lengths | 291 | 742 parquet `high_cardinality_group` +0.035861 s | 151 | 791 vortex `join` +0.062584 s |
| Bounded calendar projection | 278 | 762 arrow-ipc `join` +0.059466 s | 146 | 705 vortex `entity_left_group` +0.108469 s |
| Shared frame declarations | 294 | 742 parquet `high_cardinality_group` +0.031152 s | 155 | 792 vortex `top_k` +0.055575 s |
| Incremental ordered retention | 198 | 759 parquet `join` +0.015437 s | 89 | 709 vortex `full_outer_group` +0.049593 s |
| Optional client and frame methods | 74 | 561 arrow-ipc `subquery_null_aware_anti` +0.002659 s | 27 | 453 vortex `group_having` +0.004786 s |
| Typed set declarations and optional reports | 189 | 541 parquet `product_inner_group` +0.005215 s | 93 | 705 vortex `entity_left_group` +0.009769 s |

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
| Ordered report fields | 11.264184 | 2.577× | 17 | 8.127437 |
| Adjacent DataFrame declarations | 10.667750 | 2.441× | 20 | 7.640013 |
| Counts of required fields | 11.219551 | 2.567× | 17 | 8.124906 |
| Borrowed match positions | 11.355873 | 2.598× | 17 | 8.226987 |
| Selected OnPair text | 11.283330 | 2.581× | 18 | 9.433801 |
| Shared grouped row counts | 10.659550 | 2.439× | 20 | 7.648577 |
| Integer window ranks | 10.296569 | 2.356× | 18 | 7.709070 |
| Shared IPC header bytes | 11.553437 | 2.643× | 15 | 7.793319 |
| Character threshold bounds | 11.456730 | 2.621× | 15 | 7.810677 |
| Integer partition domains | 11.223550 | 2.568× | 17 | 7.707715 |
| Three-valued membership | 10.613816 | 2.428× | 20 | 7.613987 |
| Shared navigation rows | 10.529519 | 2.409× | 20 | 7.646904 |
| Distinct integer contributions | 10.574974 | 2.419× | 21 | 7.601690 |
| Dedicated grouped states | 10.529737 | 2.409× | 21 | 7.603098 |
| Grouped membership bits | 10.557154 | 2.415× | 21 | 7.723970 |
| Dimension key labels | 10.586751 | 2.422× | 21 | 7.597711 |
| Partition prefix offsets | 10.533330 | 2.410× | 22 | 7.651594 |
| Stable integer order | 10.078653 | 2.306× | 21 | 7.359775 |
| Hidden Vortex token runs | 10.006928 | 2.289× | 21 | 6.597115 |
| Grouped match contributions | 10.037958 | 2.297× | 21 | 6.593548 |
| Source-order rolling frames | 9.493232 | 2.172× | 24 | 6.391257 |
| Terminal integer count merge | 9.418735 | 2.155× | 24 | 6.277100 |
| Dictionary and integer pairs | 9.445047 | 2.161× | 24 | 6.290409 |
| Verified integer join steps | 9.444952 | 2.161× | 24 | 6.319920 |
| Promoted integer moments | 9.414578 | 2.154× | 24 | 6.295200 |
| Total ordered projections | 9.398082 | 2.150× | 24 | 6.303465 |
| Referenced dictionary counts | 9.523845 | 2.179× | 24 | 6.368266 |
| Indexed median blocks | 9.344593 | 2.138× | 24 | 6.237535 |
| Union count weights | 9.236964 | 2.113× | 24 | 6.301318 |
| Grouped list spans | 9.272546 | 2.121× | 24 | 6.175532 |
| Counts over two retained readers | 9.245809 | 2.115× | 25 | 6.242121 |
| Ordered byte lengths | 10.018425 | 2.292× | 21 | 6.793621 |
| Bounded calendar projection | 9.931820 | 2.272× | 22 | 6.859302 |
| Shared frame declarations | 9.943169 | 2.275× | 20 | 6.784133 |
| Incremental ordered retention | 10.146300 | 2.321× | 20 | 6.823830 |
| Optional client and frame methods | 9.701471 | 2.220× | 23 | 6.506981 |
| Typed set declarations and optional reports | 9.829794 | 2.249× | 22 | 6.565584 |

## Validation and reproduction

Each isolated pass used two threads, a 2 GiB grant and the same guarded
489 requests in frozen order. Of these, twelve are interface controls
outside both engine cohorts but included in the overall workflow. The
159 answer groups and all 10,311 rows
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
| [Ordered report fields](ordered-report-fields/receipt-audit.json) | 3,429 | 5,166 | 1,694 | 475 | 620 | 153 | [Source](ordered-report-fields/work.csv) · [Operators](ordered-report-fields/operator-work.csv) · [Answers](ordered-report-fields/surface-audit.json) · [Comparison](ordered-report-fields/comparison.json) |
| [Adjacent DataFrame declarations](adjacent-bindings/receipt-audit.json) | 3,427 | 5,166 | 1,692 | 478 | 623 | 153 | [Source](adjacent-bindings/work.csv) · [Operators](adjacent-bindings/operator-work.csv) · [Answers](adjacent-bindings/surface-audit.json) · [Comparison](adjacent-bindings/comparison.json) |
| [Counts of required fields](required-field-counts/receipt-audit.json) | 3,427 | 5,174 | 1,692 | 475 | 620 | 153 | [Source](required-field-counts/work.csv) · [Operators](required-field-counts/operator-work.csv) · [Answers](required-field-counts/surface-audit.json) · [Comparison](required-field-counts/comparison.json) |
| [Borrowed match positions](matched-input-positions/receipt-audit.json) | 3,427 | 5,168 | 1,692 | 475 | 620 | 153 | [Source](matched-input-positions/work.csv) · [Operators](matched-input-positions/operator-work.csv) · [Answers](matched-input-positions/surface-audit.json) · [Comparison](matched-input-positions/comparison.json) |
| [Selected OnPair text](selected-onpair-text/receipt-audit.json) | 3,427 | 5,172 | 1,692 | 475 | 620 | 153 | [Source](selected-onpair-text/work.csv) · [Operators](selected-onpair-text/operator-work.csv) · [Answers](selected-onpair-text/surface-audit.json) · [Comparison](selected-onpair-text/comparison.json) |
| [Shared grouped row counts](shared-file-group-count/receipt-audit.json) | 3,427 | 5,168 | 1,692 | 475 | 620 | 153 | [Source](shared-file-group-count/work.csv) · [Operators](shared-file-group-count/operator-work.csv) · [Answers](shared-file-group-count/surface-audit.json) · [Comparison](shared-file-group-count/comparison.json) |
| [Integer window ranks](window-ranks/receipt-audit.json) | 3,427 | 5,171 | 1,692 | 475 | 620 | 153 | [Source](window-ranks/work.csv) · [Operators](window-ranks/operator-work.csv) · [Answers](window-ranks/surface-audit.json) · [Comparison](window-ranks/comparison.json) |
| [Shared IPC header bytes](retained-ipc-headers/receipt-audit.json) | 3,427 | 5,169 | 1,692 | 475 | 620 | 153 | [Source](retained-ipc-headers/work.csv) · [Operators](retained-ipc-headers/operator-work.csv) · [Answers](retained-ipc-headers/surface-audit.json) · [Comparison](retained-ipc-headers/comparison.json) |
| [Character threshold bounds](character-thresholds/receipt-audit.json) | 3,427 | 5,172 | 1,692 | 475 | 620 | 153 | [Source](character-thresholds/work.csv) · [Operators](character-thresholds/operator-work.csv) · [Answers](character-thresholds/surface-audit.json) · [Comparison](character-thresholds/comparison.json) |
| [Integer partition domains](ranked-window-domains/receipt-audit.json) | 3,427 | 5,173 | 1,692 | 475 | 620 | 153 | [Source](ranked-window-domains/work.csv) · [Operators](ranked-window-domains/operator-work.csv) · [Answers](ranked-window-domains/surface-audit.json) · [Comparison](ranked-window-domains/comparison.json) |
| [Three-valued membership](bound-lookup-truth/receipt-audit.json) | 3,427 | 5,168 | 1,692 | 475 | 620 | 153 | [Source](bound-lookup-truth/work.csv) · [Operators](bound-lookup-truth/operator-work.csv) · [Answers](bound-lookup-truth/surface-audit.json) · [Comparison](bound-lookup-truth/comparison.json) |
| [Shared navigation rows](shared-navigation-domains/receipt-audit.json) | 3,427 | 5,173 | 1,692 | 475 | 620 | 153 | [Source](shared-navigation-domains/work.csv) · [Operators](shared-navigation-domains/operator-work.csv) · [Answers](shared-navigation-domains/surface-audit.json) · [Comparison](shared-navigation-domains/comparison.json) |
| [Distinct integer contributions](exact-contributions/receipt-audit.json) | 3,427 | 5,169 | 1,692 | 475 | 620 | 153 | [Source](exact-contributions/work.csv) · [Operators](exact-contributions/operator-work.csv) · [Answers](exact-contributions/surface-audit.json) · [Comparison](exact-contributions/comparison.json) |
| [Dedicated grouped states](dedicated-group-state/receipt-audit.json) | 3,427 | 5,170 | 1,692 | 475 | 620 | 153 | [Source](dedicated-group-state/work.csv) · [Operators](dedicated-group-state/operator-work.csv) · [Answers](dedicated-group-state/surface-audit.json) · [Comparison](dedicated-group-state/comparison.json) |
| [Grouped membership bits](filtered-set-bits/receipt-audit.json) | 3,427 | 5,171 | 1,692 | 475 | 620 | 153 | [Source](filtered-set-bits/work.csv) · [Operators](filtered-set-bits/operator-work.csv) · [Answers](filtered-set-bits/surface-audit.json) · [Comparison](filtered-set-bits/comparison.json) |
| [Dimension key labels](repeated-build-labels/receipt-audit.json) | 3,427 | 5,173 | 1,692 | 475 | 620 | 153 | [Source](repeated-build-labels/work.csv) · [Operators](repeated-build-labels/operator-work.csv) · [Answers](repeated-build-labels/surface-audit.json) · [Comparison](repeated-build-labels/comparison.json) |
| [Partition prefix offsets](ranked-partition-boundaries/receipt-audit.json) | 3,427 | 5,171 | 1,692 | 475 | 620 | 153 | [Source](ranked-partition-boundaries/work.csv) · [Operators](ranked-partition-boundaries/operator-work.csv) · [Answers](ranked-partition-boundaries/surface-audit.json) · [Comparison](ranked-partition-boundaries/comparison.json) |
| [Stable integer order](stable-integer-order/receipt-audit.json) | 3,427 | 5,175 | 1,692 | 475 | 620 | 153 | [Source](stable-integer-order/work.csv) · [Operators](stable-integer-order/operator-work.csv) · [Answers](stable-integer-order/surface-audit.json) · [Comparison](stable-integer-order/comparison.json) |
| [Hidden Vortex token runs](shared-token-directory/receipt-audit.json) | 3,427 | 5,180 | 1,692 | 475 | 620 | 153 | [Source](shared-token-directory/work.csv) · [Operators](shared-token-directory/operator-work.csv) · [Answers](shared-token-directory/surface-audit.json) · [Comparison](shared-token-directory/comparison.json) |
| [Grouped match contributions](matched-group-contributions/receipt-audit.json) | 3,427 | 5,182 | 1,692 | 475 | 620 | 153 | [Source](matched-group-contributions/work.csv) · [Operators](matched-group-contributions/operator-work.csv) · [Answers](matched-group-contributions/surface-audit.json) · [Comparison](matched-group-contributions/comparison.json) |
| [Source-order rolling frames](ordered-rolling-frames/receipt-audit.json) | 3,427 | 5,181 | 1,692 | 475 | 620 | 153 | [Source](ordered-rolling-frames/work.csv) · [Operators](ordered-rolling-frames/operator-work.csv) · [Answers](ordered-rolling-frames/surface-audit.json) · [Comparison](ordered-rolling-frames/comparison.json) |
| [Terminal integer count merge](terminal-count-ownership/receipt-audit.json) | 3,427 | 5,184 | 1,692 | 475 | 620 | 153 | [Source](terminal-count-ownership/work.csv) · [Operators](terminal-count-ownership/operator-work.csv) · [Answers](terminal-count-ownership/surface-audit.json) · [Comparison](terminal-count-ownership/comparison.json) |
| [Dictionary and integer pairs](compound-key-directory/receipt-audit.json) | 3,427 | 5,186 | 1,692 | 475 | 620 | 153 | [Source](compound-key-directory/work.csv) · [Operators](compound-key-directory/operator-work.csv) · [Answers](compound-key-directory/surface-audit.json) · [Comparison](compound-key-directory/comparison.json) |
| [Verified integer join steps](verified-integer-steps/receipt-audit.json) | 3,427 | 5,187 | 1,692 | 475 | 620 | 153 | [Source](verified-integer-steps/work.csv) · [Operators](verified-integer-steps/operator-work.csv) · [Answers](verified-integer-steps/surface-audit.json) · [Comparison](verified-integer-steps/comparison.json) |
| [Promoted integer moments](promoted-grouped-moments/receipt-audit.json) | 3,427 | 5,187 | 1,692 | 475 | 620 | 153 | [Source](promoted-grouped-moments/work.csv) · [Operators](promoted-grouped-moments/operator-work.csv) · [Answers](promoted-grouped-moments/surface-audit.json) · [Comparison](promoted-grouped-moments/comparison.json) |
| [Total ordered projections](total-ordered-projection/receipt-audit.json) | 3,427 | 5,186 | 1,692 | 475 | 620 | 153 | [Source](total-ordered-projection/work.csv) · [Operators](total-ordered-projection/operator-work.csv) · [Answers](total-ordered-projection/surface-audit.json) · [Comparison](total-ordered-projection/comparison.json) |
| [Referenced dictionary counts](dictionary-count-frequencies/receipt-audit.json) | 3,427 | 5,186 | 1,692 | 475 | 620 | 153 | [Source](dictionary-count-frequencies/work.csv) · [Operators](dictionary-count-frequencies/operator-work.csv) · [Answers](dictionary-count-frequencies/surface-audit.json) · [Comparison](dictionary-count-frequencies/comparison.json) |
| [Indexed median blocks](dense-quantile-intervals/receipt-audit.json) | 3,427 | 5,187 | 1,692 | 475 | 620 | 153 | [Source](dense-quantile-intervals/work.csv) · [Operators](dense-quantile-intervals/operator-work.csv) · [Answers](dense-quantile-intervals/surface-audit.json) · [Comparison](dense-quantile-intervals/comparison.json) |
| [Union count weights](filtered-union-count/receipt-audit.json) | 3,427 | 5,189 | 1,692 | 475 | 620 | 153 | [Source](filtered-union-count/work.csv) · [Operators](filtered-union-count/operator-work.csv) · [Answers](filtered-union-count/surface-audit.json) · [Comparison](filtered-union-count/comparison.json) |
| [Grouped list spans](grouped-list-spans/receipt-audit.json) | 3,427 | 5,190 | 1,692 | 475 | 620 | 153 | [Source](grouped-list-spans/work.csv) · [Operators](grouped-list-spans/operator-work.csv) · [Answers](grouped-list-spans/surface-audit.json) · [Comparison](grouped-list-spans/comparison.json) |
| [Counts over two retained readers](retained-count-selection/receipt-audit.json) | 3,427 | 5,193 | 1,692 | 475 | 620 | 153 | [Source](retained-count-selection/work.csv) · [Operators](retained-count-selection/operator-work.csv) · [Answers](retained-count-selection/surface-audit.json) · [Comparison](retained-count-selection/comparison.json) |
| [Ordered byte lengths](winner-byte-lengths/receipt-audit.json) | 3,427 | 5,193 | 1,692 | 475 | 620 | 153 | [Source](winner-byte-lengths/work.csv) · [Operators](winner-byte-lengths/operator-work.csv) · [Answers](winner-byte-lengths/surface-audit.json) · [Comparison](winner-byte-lengths/comparison.json) |
| [Bounded calendar projection](bounded-calendar-projection/receipt-audit.json) | 3,427 | 5,192 | 1,692 | 475 | 620 | 153 | [Source](bounded-calendar-projection/work.csv) · [Operators](bounded-calendar-projection/operator-work.csv) · [Answers](bounded-calendar-projection/surface-audit.json) · [Comparison](bounded-calendar-projection/comparison.json) |
| [Shared frame declarations](shared-frame-declarations/receipt-audit.json) | 3,427 | 5,190 | 1,692 | 558 | 620 | 153 | [Source](shared-frame-declarations/work.csv) · [Operators](shared-frame-declarations/operator-work.csv) · [Answers](shared-frame-declarations/surface-audit.json) · [Comparison](shared-frame-declarations/comparison.json) |
| [Incremental ordered retention](incremental-order-retention/receipt-audit.json) | 3,427 | 5,193 | 1,692 | 558 | 620 | 153 | [Source](incremental-order-retention/work.csv) · [Operators](incremental-order-retention/operator-work.csv) · [Answers](incremental-order-retention/surface-audit.json) · [Comparison](incremental-order-retention/comparison.json) |
| [Optional client and frame methods](deferred-client-methods/receipt-audit.json) | 3,427 | 5,190 | 1,692 | 561 | 620 | 153 | [Source](deferred-client-methods/work.csv) · [Operators](deferred-client-methods/operator-work.csv) · [Answers](deferred-client-methods/surface-audit.json) · [Comparison](deferred-client-methods/comparison.json) |
| [Typed set declarations and optional reports](typed-declaration-owners/receipt-audit.json) | 3,427 | 5,190 | 1,692 | 566 | 621 | 153 | [Source](typed-declaration-owners/work.csv) · [Operators](typed-declaration-owners/operator-work.csv) · [Answers](typed-declaration-owners/surface-audit.json) · [Comparison](typed-declaration-owners/comparison.json) |

Run the [offline verifier](verify.py) from the repository root. It checks
the retained chain, per-request identities, saved comparison values,
answer and work receipts and both timing decisions. The compact
extracts link each row to its recorded packet digest. The private source
packets remain local. This check does not execute any queries.

```sh
python3 -IB docs/benchmarks/native-requests-source-reuse-2026-12-16/verify.py
```
