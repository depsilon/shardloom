<!-- SPDX-License-Identifier: Apache-2.0 -->

# Fewer join matches, higher same-file time at five million rows

All 489 native requests passed on local integration `6c52d0a85`. The
second probe filter returned on all 12 Parquet and IPC star queries.
Those queries processed 87,971 matches, down from 2,174,836. Across the
full set of requests on the same files, larger increases elsewhere
outweighed the gain. Prepared Vortex improved for the second time in a row.

## Engine execution

Each total sums one `engine_execution_seconds` measurement per request.
The [previous comparison](../native-requests-grouping-2026-12-15/README.md)
ran on `3c26f9c29`. The 12 additional interface controls stay outside
both populations. Prepared timing starts with existing Vortex files.

| Input | Calls | Previous seconds | Current seconds | Change | Faster / slower |
| --- | ---: | ---: | ---: | ---: | ---: |
| Same Parquet and Arrow IPC files | 318 | 29.276650121 | 30.839060038 | +5.34% | 136 / 182 |
| Prepared Vortex | 159 | 25.769996578 | 25.366097453 | −1.57% | 73 / 86 |

**Keep the same-file reference** at [`70e1d4f32`](../native-requests-scans-2026-12-15/README.md).
The current total is 1.864473996 s higher than its 28.974586042 s.
**Advance the prepared reference** to `6c52d0a85`. Decreases of
1.045993500 s outweighed increases of 0.642094375 s. These are separate
[complete-population decisions](../../skills/benchmarking.md). The single
pass measures the combined build. It cannot assign gains to individual
commits or establish a performance advantage over other engines.

### Where time increased

Of the 24 same-file requests at five million fact rows, 23 took longer.
Together they added 1.820802251 s, including 1.359829834 s on IPC. The
other 294 saved 0.258392334 s. All 24 scale requests have the same
reported [work fields](work.csv) as their predecessors. For example, IPC
top-k returned 31 rows after requesting seven fields, reading 348,068,250
data bytes and decoding five million rows in both runs. The counters
show which work was repeated. They do not establish the cause of the
elapsed change.

| Slot and request | Previous seconds | Current seconds |
| --- | ---: | ---: |
| 739 · IPC top-k | 1.415643583 | 1.860187834 |
| 735 · IPC distinct | 0.269232291 | 0.578096375 |
| 738 · Parquet selective filter | 0.119464750 | 0.340821542 |
| 792 · prepared top-k | 1.140009625 | 0.774141833 |

At one million rows, median took more time on all three formats.
Expanding a list and reducing it took less on all three. Keep these
directions visible when examining shared operator work. A change in
one format's reader cannot explain a common pattern on its own.

### Where the second filter mattered

In both join orders the engine pushed two filters through the checked
private reader. The 12 same-file star requests took 0.148919498 s,
down from 0.289753542 s. The six Parquet requests decoded 54,690 rows
instead of 1,115,588, with the same 17,507,880 data bytes read. All 12
together delivered 43,980 final aggregate inputs on both builds.

| Million-row products-first request | Engine seconds before → after | Match rows before → after | Final aggregate inputs |
| --- | ---: | ---: | ---: |
| 605 · Parquet | 0.096343500 → 0.030102167 | 984,805 → 9,866 | 4,933 |
| 657 · IPC | 0.105354917 → 0.023293833 | 984,805 → 9,866 | 4,933 |

The six prepared star queries still pushed one filter each. A private
reader's validation of a text field cannot establish the validity of
unread Vortex values. Retain the earlier error obligation until the
native source or the operator that observes the field can discharge it.
The 34 prepared join requests took 14.717899042 s, including 7.046590458 s
for slot 791 alone. Thirteen admitted direct aggregation. Three declined
on duplicate keys and none declined on representation.

## Public collection

These measurements cover `collect()` after lazy declaration on exactly
the same file inputs. The pinned Polars 2.1.0 adapter reports no comparable
engine clock. Its 318 saved calls were reused. Prepared inputs and
additional interface checks have no Polars partner.

| Input | Calls | Previous ShardLoom seconds | Current ShardLoom seconds | Saved Polars seconds | ShardLoom faster |
| --- | ---: | ---: | ---: | ---: | ---: |
| Parquet | 159 | 15.088265 | 15.420612 | 2.042557 | 2 |
| Arrow IPC | 159 | 15.810499 | 17.127467 | 2.328354 | 10 |
| Combined | 318 | 30.898764 | 32.548080 | 4.370911 | 12 |

ShardLoom took 7.45 times as long on that clock. The `joins`,
`grouped_aggregation` and `windows` families accounted for 19.859385 s
of the 28.177168 s net gap, or 70.48%. This excludes the separate
`multiway_joins` family. The two five-million-row window requests
accounted for about 4.21 s of the gap.

## Verify without running a query

```sh
python3.13 -IB docs/benchmarks/native-requests-operators-2026-12-15/verify.py
```

The [shared verifier](../verify_native_requests.py) follows six linked
manifests and the original 807 slots. It recomputes both clocks, the
reference decisions, work changes and the public gap from [observations](observations.csv).
The [receipt](receipt-audit.json) identifies the original frozen run in
`previous`. The [comparison](comparison.json) identifies the last complete
integration in `prior`. An empty work field means no observation.

All 10,311 output rows passed the independent SQLite checks. All 159
[answer groups](surface-audit.json) agreed across the three formats.
The two variance cases with a different reference digest met their
original tolerances. The small Parquet join, top-k and window agreed
on answers and all 121 common execution fields across CLI SQL,
Python SQL, typed relations, DataFrame and embedded workflow. No
request used an external execution fallback. The original guard failure
at 789 and engine error at 792 keep their [missing measurements](../native-requests-2026-12-13/observations.csv).

## Reproduction boundary

Follow the [frozen procedure](../native-requests-integrated-2026-12-13/README.md#how-to-reproduce-the-comparison)
and [original declarations](../native-requests-2026-12-13/requests.json).
The [manifest](requests.json) pins the combined source tree, component
heads, runtime digests, build environment and validation evidence. This
is a local integration. The hosted merge history can differ. Each request
ran once in the original order, with two threads, a 2 GiB grant, the
existing process guard and deadline, and no retries. The storage cleanup
removed completed test installations, superseded builds and the idle debug
cache before the release build. The comparisons retained the original
inputs and runtimes. Filesystem caches were uncontrolled. Raw replay
requires the original local inputs, runtime and separate approval.
