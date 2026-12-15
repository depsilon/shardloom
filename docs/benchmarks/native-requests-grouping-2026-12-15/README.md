<!-- SPDX-License-Identifier: Apache-2.0 -->

# One fewer filter changed the cost of a two-join request

All 489 requests passed on the [combined tree](requests.json) at `3c26f9c29`.
The two populations moved in different directions. Under the
[complete-population rule](../../skills/benchmarking.md), keep [the earlier scan build](../native-requests-scans-2026-12-15/README.md)
as the same-file reference. Advance only the prepared Vortex reference.
The 12 extra interface checks serve as controls and count in neither total.

## Engine execution

Each sum uses one `engine_execution_seconds` measurement per request.
The two input populations cover the same 159 logical cases. Parquet and
Arrow IPC each supply one observation per case in the same-file population.
Preparation of Vortex inputs is outside the engine clock.

| Input | Requests | Prior seconds | Current seconds | Change | Faster / slower | Decision |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Same files | 318 | 28.974586042 | 29.276650121 | +1.04% | 137 / 181 | Keep `70e1d4f32` |
| Prepared Vortex | 159 | 34.534558004 | 25.769996578 | −25.38% | 109 / 50 | Advance to `3c26f9c29` |

Both same-file formats took longer. Parquet rose from 14.002328 s to
14.157435 s. IPC rose from 14.972258 s to 15.119215 s. The same-file
increases totalled 0.506434 s and decreases totalled 0.204370 s.
On Vortex, 0.092090 s of increases offset 8.856651 s of decreases.
The [individual observations](observations.csv) retain every increase.
A single pass captures the combined changes and run variation. It cannot
isolate a particular change or estimate repeatability.

### Where the join work grew

In all 12 same-file two-dimension requests the direct aggregate reported
one probe filter where it previously reported two. The number of matches
processed across both joins grew from 87,971 to 2,174,836. Engine time
for the family grew from 0.134929 s to 0.289754 s, accounting for 51.26%
of the net same-file increase. Five of those 12 requests still ran faster.

| Million-row products-first case | Engine seconds before → after | Match rows before → after | Final aggregate inputs |
| --- | ---: | ---: | ---: |
| Parquet, slot 605 | 0.029527000 → 0.096343500 | 9,866 → 984,805 | 4,933 both times |
| IPC, slot 657 | 0.022442083 → 0.105354917 | 9,866 → 984,805 | 4,933 both times |

Each request still returned 31 rows. In the [work records](work.csv),
Parquet decoded 1,007,849 input rows, up from 15,450. IPC decoded
1,110,000 in both builds. Its extra work appears after intake. These
counts separate a common missed selection from its format-specific cost.
`direct_aggregate_probe_filters_pushed` records filters for this chain.
The broader `runtime_filter_admitted` count stayed the same.

A later filter can discard a row that an earlier join had to validate.
The measured build protected unproved text even when a private reader
already guarantees checked text on admission. A subsequent correctness
fixture reproduced the lost filter by carrying a fact text column through
both joins and grouping on it. The fixture checks both join orders, exact
match counts and a malformed surviving value. Those changes occurred
after this pass. No time has been credited to the correction.

### Where prepared inputs improved

All 34 prepared joins used less engine time. Their total dropped from
19.994194 s to 14.627762 s. They still account for 56.76% of the
prepared engine total. The [join totals](comparison.json) show the same
8,095,289 direct matches and 7,029,861 direct aggregate input rows.
Projected fact fields summed across requests fell from 436 to 402.
Direct validation fell from 113,136,136 to 102,945,166 cells. The
projection, validation and match counts describe different work.

The seven prepared string cases fell from 2.655624 s to 0.188108 s.
The million-row text expression order alone fell from 2.402498 s to
0.047744 s. Prepared grouping fell from 4.237648 s to 3.296523 s.
Prepared windows increased from 3.392261 s to 3.419939 s. Keep the
full set of windows in view when changing frame or order ownership.

## Public collection

The user requested this second clock. It covers the public `collect()`
call including API overhead. Each matched comparison uses the exact saved
Polars 2.1.0 request and input. No Polars requests ran in this pass.
The pinned adapter exposes no comparable engine time.

| Same files | Calls | ShardLoom seconds | Saved Polars seconds | ShardLoom faster |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 159 | 15.088265 | 2.042557 | 1 |
| IPC | 159 | 15.810499 | 2.328354 | 11 |
| Total | 318 | 30.898764 | 4.370911 | 12 |

The ratio of totals rose from 7.00 to 7.07. The median per-request
ratio was 3.65. Prepared Vortex collection took 26.525412 s against
35.300389 s previously. It has no saved Polars counterpart.

The 68 joins, 60 grouped aggregations and 26 windows account for 71.87%
of same-file engine execution and 73.60% of the public collection gap.
The [shared work plan](../../architecture/phased-execution-plan.md#current-execution)
therefore prioritizes match counts, group identity, ordering and frame
updates at their common owners. Public wrappers should keep using the
same bound work. The comparison makes no general competitive claim.

## Verify without running a query

```sh
python3.13 -IB docs/benchmarks/native-requests-grouping-2026-12-15/verify.py
```

The [shared verifier](../verify_native_requests.py) follows five linked
manifests. It checks all 807 original slots, predecessor clocks, saved
partners and source work. It reconciles the [receipt](receipt-audit.json),
[cohort totals](comparison.json) and [answer and interface checks](surface-audit.json)
with this snapshot. The receipt's `previous` identifies the original
frozen run. The comparison's `prior` identifies the immediately preceding
scan build. Empty work fields indicate unavailable evidence. A reported
zero is an observation.

All 10,311 rows passed comparison with the independent SQLite answers.
The 159 cases agreed across formats on schema and rows. Two variance
cases used the original floating-point tolerance and differed from the
reference digest. In each case all three representations produced the
same digest. The small Parquet join, top-k and window agreed on answers
and all 121 common execution fields across five interfaces. Each request
reported native execution with no fallback. The original [failures](../native-requests-2026-12-13/observations.csv)
at 789 and 792 retain their missing times. Both completed on this tree.

## Reproduction boundary

Use the [frozen procedure](../native-requests-integrated-2026-12-13/README.md#how-to-reproduce-the-comparison)
and the [original declarations](../native-requests-2026-12-13/requests.json).
The locally checked Git tree was `3172edc0ea798828c1f7afd994078e77c79b72c6`.
It passed 4,943 native tests (42 ignored), 3,425 workspace tests,
1,689 CLI tests (three ignored), 464 public API tests, 615 installed
package checks and 153 independent reference stages.

The isolated run used the original 489 native slots in order, one worker
per request, two threads, a 2 GiB native grant and the existing deadlines
and external guard. Input and binary identity checks ran outside execution.
Filesystem caches were uncontrolled. Polars was measured on a different
occasion. The compact record preserves checksums of the inputs, builds
and request packets. Offline verification checks the archived evidence.
Replaying the raw requests needs the original local inputs and runtime,
plus separate authorization for another broad pass.
