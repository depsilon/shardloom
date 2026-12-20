# Deferred Python imports on the integrated reader build

Keep these changes under the [Python setup decision](../../../../skills/benchmarking.md).
The 489 complete workflows fell from 30.409991 to 28.261692 seconds.
Setup improved on all 459 DataFrame requests, with the median moving
from 28.290 to 25.025 ms. Engine time increased by 0.020552 seconds.
Keep the native performance references and the per-request increases.

## Compare the same code below Python

The [receipts](runs.json) pin a control with the original Python modules
on the combined CSV, Avro and Vortex changes and a candidate with the
new module boundaries. Both use the same executable, extension, 41 installed
distributions and 992 package files. The package inventory excludes
ShardLoom, which loads from the respective source trees. The native hashes
and the comparison trees are in the receipts. Only the Python package,
tests and documentation differ between trees.

An ordinary file declaration defers command dispatch, process binary
discovery, optional expression constructors and batch delivery until
use. Both declarations still pass through the same native binder.
Run [the declaration check](../verify_declarations.py) on each tree
with CPython 3.13.13. Through a scan, filter, projection, ordering, limit
and join, each imported 23 ShardLoom modules. The number of distinct
dataclasses fell from 25 to 21. Source file sizes summed to 440,017
and 402,041 bytes. Including context construction, the counts were
29 and 30 modules, 30 and 26 dataclasses and 629,067 and 596,294 bytes.
These counts describe imports only. All 343 declaration comparisons
retained the same digest and 105 checks covered three queries across five
entry points and seven inputs.

## Decision on the original 489

One execution per assigned request in each build, in the frozen order.
The same two workers, 2 GiB limit, 120-second deadline and validation
apply throughout. The control ran first. Filesystem caches were uncontrolled.
All 489 paired answers matched. All 1,125 candidate requests passed.
The 636 additional observations complete the table and have no weight
in the setup decision.

| Seconds | Control | Candidate | Candidate faster |
| --- | ---: | ---: | ---: |
| Setup and declaration | 13.398654 | 11.828583 | 488 |
| Engine execution | 13.041181 | 13.061733 | 227 |
| Other work inside `collect()` | 3.902296 | 3.305581 | 350 |
| Public `collect()` | 16.943477 | 16.367314 | 311 |
| Result delivery | 0.067859 | 0.065796 | 332 |
| Complete workflow | 30.409991 | 28.261692 | 481 |

The 318 matched workflows fell by 1.087458 seconds and the 159 prepared
workflows by 0.483405. Engine time fell by 0.006259 seconds in the first
group and rose by 0.030264 in the second. The 12 interface controls
contributed a further 0.577436 seconds of workflow savings. The first
CLI join, request 795, accounted for 0.560898 seconds of the collection
difference by itself. The executable was identical. A single pass cannot
attribute that change to the Python implementation. With all interface
controls set aside, the 477 workflows still improved from 29.641270 to
28.070408 seconds. The full 489 determine the decision.

## Same 159 requests per input

Seconds summed before rounding. Public collection includes engine execution.
The complete workflow includes setup, public collection and delivery.
The frozen Polars observations were reused. The Python adapter exposes
no comparable Polars engine clock. A single pass does not establish a lead.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 3.905 | 3.907 | 3.914 | 3.937 | 3.925 | 3.919 | 3.902 |
| Engine execution | Unavailable | 3.974 | 3.777 | 30.510 | 7.333 | 29.067 | 5.341 | 5.294 |
| Other work inside `collect()` | Unavailable | 1.219 | 0.979 | 60.921 | 0.992 | 0.987 | 1.055 | 1.050 |
| **Public `collect()`** | **2.043** | **5.194** | **4.756** | **91.430** | **8.325** | **30.053** | **6.396** | **6.344** |
| Result delivery | 7.032 | 0.020 | 0.020 | 0.022 | 0.019 | 0.021 | 0.024 | 0.023 |
| **Complete workflow** | **9.126** | **9.119** | **8.682** | **95.366** | **12.281** | **33.999** | **10.339** | **10.269** |

Each generated file had independent typed readback against its original
IPC input. All 60 CSV, ORC and Avro files matched the earlier input
digests. All 20 direct Vortex files matched the
[retained offset writer](../../offset-width/README.md), including the
four files that changed since the earlier four-format series. Separate
fixtures covered 212 format checks. Direct and prepared Vortex use
different file generations. The [original failures](../../README.md)
and prior records remain intact.

## Reproduce the arithmetic

From the repository root run the following with Python 3.13.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --owners
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --owners --regressions
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_declarations.py --root .
```

The first command checks the source and packet digests, original request
order, saved partners, clocks and decision offline. The second also lists
each increased clock, including those on the twelve interface controls.
The third inspects the current checkout without starting a native session.
The compact files bind the saved reports. A full answer replay also needs
the local input and output packets.
