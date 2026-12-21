# Checking declarations before execution

The subsequent [deferred import comparison](optional-owners/README.md)
uses the integrated CSV, Avro and Vortex build. The measurements below
remain tied to the earlier input files and native revisions. See also
[report imports and Rust row delivery](row-delivery.md) for the two
later comparisons, including the dropped first attempt.
The [request binding trial](request-binding/README.md) keeps the
slower CLI observation in its total. The [setup analysis](setup-profile/README.md)
follows the retained build through first use, repeated declarations
and consumption across eight Python entry points. The
[shared declaration comparison](thin-declarations/README.md) records
the next retained source and its collection costs. The
[typed window comparison](window-declarations/README.md) follows
those costs into the first action and checks all prior CLI launches.
The [named join trial](join-declarations/README.md) used fewer SQL
calls but increased the complete workflow. The next retained change,
[selected dictionary codes](selected-codes/README.md), uses the window
build as its parent. It compares prepared and direct Vortex joins
separately with the same declarations and Python source. The
[shared worker comparison](worker-grants/README.md) checks worker
ceilings and memory ownership against this build, using the intervening
[ORC reader measurements](../orc-stripes/README.md) for ORC only.
The [deferred operation comparison](lazy-operations/README.md)
uses that worker build for every input. It holds the native binaries
fixed and follows first use through result delivery.
The [outer join comparison](nullable-matches/README.md) tests present
build positions on those same inputs. It separates the two largest
outer joins from an inner join control and the first CLI launch.
The [fragment checks](fragment-facts/README.md) reduced tokenization
before binding. Both decision groups took longer to complete. Keep
the outer join build for the next comparison.
The [integer count merge](aligned-counts/README.md) saved 0.064774 s
of engine time over twelve high-cardinality counts. The complete 489
workflows took 0.043791 s longer. The
[shared Python member declarations](shared-members/README.md) used the
same outer join parent, improved 453 of 459 DataFrame setups and saved
0.328398 s across the 489 workflows. Retain this Python build with the
unchanged native binaries and keep both engine observations.
The [unique build position comparison](unique-positions/README.md)
then changed both binaries. Keep the 0.070856 s improvement in the
original 489 workflows and the 0.006230 s improvement across all 1,125
alongside the increased costs on both Vortex joins at scale.
[Deferring report and command dependencies](report-owners/README.md)
then saved 0.327803 s across the 489 workflows. The same native binaries
recorded 0.056861 s more engine time. Setup improved on 458 of 459
DataFrame requests. The [shorter key sample](key-admission/README.md)
improved the 102 joins in aggregate and lowered both engine totals.
The 489 workflows rose by 0.026581 s, so the report and command change
remains the retained control. The larger 1,125 total fell by 1.130773 s.
CSV collection outside the engine contributed 0.991099 s of that fall.
[Deferring optional frame actions](frame-actions/README.md) improved
456 of 459 DataFrame setups. The first CLI control added 0.617957 s.
The complete 489 rose by 0.416925 s, keeping the same retained build.
[Checking larger resident dictionaries](label-domains/README.md)
saved 0.012185 s inside the engine on the original 489. The workflows
rose by 0.084979 s, so the existing dictionary proof remains in use.
[Batch integer keys](integer-batches/README.md) lowered engine time
on nine of twelve high-cardinality counts. The remaining requests
outweighed that saving and the 489 workflows rose by 0.155337 s.
Keep the existing directory and grouping visitor.
[Borrowing key values](relational-key-values/README.md) at comparison
and hashing saved 0.297889 s in the engine and 0.184596 s across
the 489 workflows. Retain this build. The 1,125 workflows together
rose 0.315075 s against the updated reader controls.

This check compares the local Python changes with `f891ca925`. It starts
no native session, opens no dataset and takes no timings. The [first-use
driver](verify_declarations.py) loads the same schema reader as the
[public adapter](../../../../benchmarks/traditional_analytics/query_surface/adapters.py)
and constructs a Parquet scan, a Vortex scan, a filter, a projection, an
ordering, a limit and a join. It then constructs a context on the same
client. The second row includes the first. The import counts are specific
to these operations and CPython 3.13.13.

| Stage | Modules before | Modules after | Unique dataclasses before | Unique dataclasses after | Source bytes before | Source bytes after |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Through the join declaration | 24 | 23 | 40 | 25 | 485,070 | 440,017 |
| Including context construction | 31 | 29 | 45 | 30 | 704,619 | 629,067 |

Source bytes sum the sizes of the imported ShardLoom Python files.
They do not measure physical reads, interpreter work or elapsed time.
A dataclass exposed under multiple names counts once.

## What changes on a longer plan

Append 64 filters to a scan and retain each allocation until the end
of the check. With a memory-only request, a complete allocation or a
complete allocation with ceilings, the result was the same in each case.

| Work during the 64 appends | Before | After |
| --- | ---: | ---: |
| Calls to `query.merge_resource_limits` | 384 | 64 |
| Arguments to those calls, including absent limits | 2,592 | 192 |
| Distinct allocation objects on the 64 resulting frames | 64 | 1 |

The counter covers calls from the declaration module. It excludes
validation inside the resolver and Rust admission. The immutable tuple
of operations is still extended on each append. Only the walk over
previously admitted ceilings is removed. An override, a partial request
that becomes complete or a tighter ceiling can require a new allocation.

## Compare what reaches the binder

The driver checks all 49 small-profile declarations on seven inputs,
using placeholder paths. It covers 329 DataFrame plans and 14 SQL
statements with their input declarations. Each DataFrame snapshot includes
its operations, typed children, summary, declared sources and resource
values. The script excludes the client and per-process plan lock and
renumbers opaque relation IDs by first occurrence. It retains repeated
references, literal values, field order and nested argument types.

The combined SHA-256 on each side is
`29cf595342d375bba840434ec6a4deef6eebceb2edc596151607a783c67e694a`.
This is a declaration check. It cannot certify physical reads, native
execution, result equivalence or a workflow improvement.

Run each checkout in a fresh interpreter. The driver belongs to this
revision and accepts a path to another checkout.

```sh
driver=docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_declarations.py
python3 -IB "$driver" --root "$parent_checkout"
python3 -IB "$driver" --root "$PWD"
```

The [composition tests](../../../../python/tests/test_workflow_resource_composition.py)
also cover sources supplied in a one-shot grouping set, overridden window
keys, source-free scalars, duplicate references, mutable sequences and
invalid limits. The [native test](../../../../python/tests/test_connected_programming.py)
rejects a window with an active restricted input. Replacing that key lets
the frame run with the receiving context's allocation. The
[installed IPC checks](../../../../python/tests/test_native_arrow_ipc_binding.py)
require each input to create only its returned frame.

## Decision on the integrated reader build

Keep the Python changes at `3665a53c9`. On December 20, 2026 UTC, the
[paired comparison](runs.json) with `f891ca925` improved the complete
workflow on 447 of 489 requests. It saved 0.532421 seconds in total
(1.68%). The decision follows the [workflow rule](../../../skills/benchmarking.md#python-setup-on-the-frozen-request-series).
Both engine cohorts got slower in this observation. Keep their earlier
native references.

| Sum in seconds | Parent | Candidate | Faster requests |
| --- | ---: | ---: | ---: |
| Setup and declaration | 15.627230 | 13.447155 | 466 |
| Engine execution | 13.129550 | 13.680043 | 288 |
| Other work inside `collect()` | 2.851897 | 3.946645 | 99 |
| Public `collect()` | 15.981447 | 17.626688 | 96 |
| Result delivery | 0.066515 | 0.068927 | 251 |
| **Complete workflow** | **31.675192** | **31.142771** | **447** |

Each subtotal includes all slower calls. Engine and other collection
work are parts of public collection. Add setup, public collection and
delivery once each to get the workflow. Sums precede rounding.

| Paired requests | Count | Parent engine | Candidate engine | Parent workflow | Candidate workflow |
| --- | ---: | ---: | ---: | ---: | ---: |
| Parquet and Arrow IPC | 318 | 7.696151 | 8.132410 | 19.952621 | 19.284424 |
| Prepared Vortex | 159 | 5.416644 | 5.527104 | 11.509722 | 11.058320 |
| Interface controls | 12 | 0.016756 | 0.020530 | 0.212849 | 0.800027 |

DataFrame setup improved on 458 of 459 non-control calls. Its median
fell from 33.600 to 28.426 ms. Complete workflow for these calls fell by
1.121985 s. Other work within collection increased by 0.497298 s.
That time counts against the change even if an import moves later.

The twelve largest Arrow IPC requests added 0.405852 s of engine time,
with ten increases. Slot 735 alone rose from 0.083395 to 0.167433 s.
CLI join 795 added 0.599850 s to collection, including 0.004085 s inside
the engine. Its 391 reported fields matched apart from engine and
serialization durations. Nothing in these observations isolates a
cause. The [parent](parent/observations.csv) and [candidate](candidate/observations.csv)
retain both increases, every other request and their saved partners.
Use the candidate's prior columns for this comparison. The parent file
also records older historical clocks. They have no role in the decision.

## Same 159 requests per input

Seconds on the candidate across seven inputs. The twelve interface
controls appear only in the decision above. The four [additional inputs](candidate/formats.csv)
ran only on the candidate. Only Parquet and IPC have matching archived
Polars calls on the same files. The verifier checks both sets of 159
partners and displays Polars Parquet. The Polars adapter supplies no
comparable engine clock.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 4.428 | 4.453 | 4.470 | 4.433 | 4.426 | 4.439 | 4.434 |
| Engine execution | Unavailable | 4.002 | 4.130 | 30.581 | 7.592 | 30.084 | 5.971 | 5.527 |
| Other work inside `collect()` | Unavailable | 1.236 | 0.994 | 93.829 | 1.059 | 1.049 | 1.124 | 1.072 |
| **Public `collect()`** | **2.043** | **5.239** | **5.124** | **124.411** | **8.651** | **31.134** | **7.095** | **6.599** |
| Result delivery | 7.032 | 0.021 | 0.020 | 0.024 | 0.019 | 0.020 | 0.025 | 0.025 |
| **Complete workflow** | **9.126** | **9.687** | **9.598** | **128.904** | **13.104** | **35.580** | **11.559** | **11.058** |

## How to verify the comparison

* The original [schedule and declarations](../../native-requests-2026-12-13/requests.json)
  fix the four profiles, input identities, expected results, kinds and
  ordering. Use the [same first-query procedure](../shared-inputs/README.md)
  with the original 489 native entries on the parent, then the same 489
  plus 636 format entries on the candidate. Preserve original slot IDs.
  No retries, warmups, cache management, new Polars requests or timers.
  The file cache was uncontrolled. This is one sequential observation.
* Use an Apple M5 with 10 cores and 16 GiB, macOS 27.2.1 arm64,
  Python 3.13.13, PyArrow 25.0.1 and rustc 1.99.0. Reuse the parent's
  release CLI and native library on both source checkouts. Build offline
  with the locked `shardloom-cli/release-user-surfaces` and
  `shardloom-python/python-native` features. Verify both binaries, the
  installed packages and source trees with bytecode disabled. Workers
  use fresh public sessions, two threads, 2 GiB and a 120-second limit.
* Before execution, check all 395 frozen descriptors and both original
  failures. The [80 new files](candidate/sources.csv) matched their
  retained sources byte for byte, with independent typed readback of
  8,005,012 rows per format. The four extensions passed 212 controls.
  Verify the submitted job, complete typed result, native provider,
  no fallback, observed memory, worker and source identities from each
  sealed receipt. Compare both 489-answer digests. Preserve the old
  direct Vortex [failure and repair](../README.md#direct-vortex-window).
  The new 794 observation passed. No result replaces an earlier one.
* The [offline verifier](verify_first_use.py) checks the committed
  digests, declarations, saved partners, limits, request coverage,
  [parent](parent/public-clocks.csv) and [candidate](candidate/public-clocks.csv)
  clocks and retention decision. It reads no datasets and starts no
  workers. Full value revalidation requires the original local packets.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --regressions
python3 -IB -m unittest discover -s python/tests -p test_query_surface_first_use.py -v
```
