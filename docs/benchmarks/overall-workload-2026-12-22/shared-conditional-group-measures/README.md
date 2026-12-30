# Shared truth words for grouped conditional measures

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 31.971 ms against G223. Engine time across four inputs
fell by 165.226 ms. G223 remains the four-input reference. The run used one
observation per request and does not establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 3.974862 | 4.341663 | 4.373634 |
| Direct Vortex | 6.920638 | 6.708956 | 7.437812 | 7.233487 |
| ORC | 5.356318 | 5.359674 | 5.742514 | 5.753077 |
| Arrow IPC | 3.400636 | 3.411914 | 3.787801 | 3.813923 |

Revision `c9191775ad6cc6bf9931a8600dd4ecbccb677191` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

The shared scan reducer can take one or two signed CASE results on a
single signed group key. It reuses the existing group ordinals, predicate
word evaluator and ordered merges. The predicate must compare one signed
field and one integer constant. A second expression may use the same
comparison or its exact opposite. Both take ELSE for an unknown predicate.
Only branches selecting the shared value can read that value. Decimal,
cast, different-condition and independently reused expressions keep the
ordinary projection. The group index still owns encounter order.

The expression owner prepares the predicate before grouping, preserving
the order in which a bad code, expression or group key can fail.
Only value branches need advance proof that moving their first use
past grouping cannot expose a new error. The existing proof follows
logical fields, ranges and one checked transform. The ZigZag extension
checks equal row count, matching nullability and an unsigned child of
the same width. Packed children must be resident and unpatched with
proved bit width, validity and capacity. Vortex still decodes the
selected branch through the ordinary numeric owner.

A page needs at least 512 rows. For up to 256 groups, the live
reservation for partial totals cannot exceed one avoided i64 buffer.
Wide groups or denied scratch reuse the original grouping with the
ordinary projected values. The new reducer never stores a result
between requests.

### Where the projection went

The control used 99,793 ordinary rows and 69,981 nullable rows with
new names, keys, values and boundaries. It compared a flag count and
two period totals, with one and four workers per input. Separate native
counters recorded each projected integer and each directly folded term.
For every call the two counts add back to the original number of values.
All 32 results matched independent calculations on both builds.

| Input | Prior projected values | Still projected | Direct contributions |
| --- | ---: | ---: | ---: |
| Parquet | 1,018,644 | 2,142 | 1,016,502 |
| Direct Vortex | 1,018,644 | 2,142 | 1,016,502 |
| ORC | 1,018,644 | 4,884 | 1,013,760 |
| Arrow IPC | 1,018,644 | 2,142 | 1,016,502 |
| Total | 4,074,576 | 11,310 | 4,063,266 |

The original projection produced 2,514 buffers. The trial retained
30 and folded 1,656 pages. Removing 99.72% of the projected values
avoided 32,506,128 bytes of i64 output before validity. This is the
sum of logical output widths. Actual memory depends on overlapping
owners, predicate execution, key state and scratch. No extra counters
ran during the scored pass.

A proof limited to primitive values covered 2,039,268 contributions.
Admitting checked slices raised that to 3,636,516, and signed ZigZag
leaves covered 3,645,522. Extending dictionary checks ahead of the
predicate bought nothing and was removed. Keeping the original
predicate binding before group insertion removed that extra requirement.

### Independent controls

The two installed builds each ran 512 requests under a 64 MiB internal
budget. Eight input populations, eight measure lists, two worker limits
and four inputs matched independently accumulated ordered answers.
Cases included late outliers, sparse and shifted ranges, constant and
skewed groups, NULL keys and branches, absent matches, short pages,
unrelated comparisons and an ordinary count. Independent native tests
covered canonical SUM and AVG, offsets, checked overflow, a declined
patch, a lazy dictionary branch, missing scratch and cancellation.

Peak native reservations fell in 176 calls, rose in 22 and matched in
314. The largest decrease was 367,207 bytes on `ordinary-vortex-4-missing`.
The largest increase was 314,488 bytes on `ordinary-ipc-4-weighted`.
Across the controls the maximum went from 11,275,368 to 11,275,368 bytes.
These are observed reservations within the execution budget.

The eight period and conversion calls fell by 174.244 ms in engine time.
The other 20 bucket calls fell by 1.136 ms. The remaining 416
calls rose by 10.153 ms. These are whole requests. Only the
separate controls count materialized or folded contributions.

All eight targeted calls improved. On Parquet the two calls saved
34.350 ms, but the other 109 used 66.172 ms more. The largest
individual increases were Q01 (3.543 ms), Q18 (3.069 ms) and
Q21 (2.796 ms). The observation does not establish a change in
those operators. The runtime code and its candidate tests were removed.
The measured commit retains both for inspection.

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Two conditional periods | 4 | 246.395 | 131.682 |
| Conditional counts | 4 | 176.465 | 116.934 |
| Seven bucket groups | 28 | 933.231 | 757.852 |
| Single integer totals | 12 | 307.680 | 307.010 |
| Comparison and conversion | 8 | 422.859 | 248.616 |
| Extrema and mean | 4 | 114.008 | 113.929 |
| Grouped mean | 4 | 88.684 | 88.297 |
| Two-key controls | 32 | 1,449.929 | 1,463.229 |
| High-cardinality controls | 16 | 417.178 | 416.114 |
| Grouped decimal probes | 16 | 1,961.469 | 1,926.032 |
| Joins | 96 | 3,970.637 | 3,956.579 |
| TPC-H | 88 | 7,420.179 | 7,387.342 |
| Grouping | 100 | 3,576.784 | 3,411.250 |
| Top-K | 36 | 1,995.550 | 2,005.192 |
| Lookups | 36 | 1,081.154 | 1,103.688 |
| Wide scans | 16 | 432.260 | 443.562 |
| Filters | 40 | 632.015 | 632.557 |
| Distinct | 20 | 245.647 | 247.921 |
| Sets | 8 | 184.040 | 184.199 |
| Windows | 4 | 82.367 | 83.115 |
| All queries | 444 | 19,620.632 | 19,455.406 |
