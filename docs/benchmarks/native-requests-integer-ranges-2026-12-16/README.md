# Integer grouping and source ranges · December 16, 2026 UTC

**Advance both engine references to `b2c627670`.** All 489 requests passed.
High-cardinality grouping and set intersection together account for
2.211417 s of the 3.488448 s same-file reduction. All six million-row LEFT
joins that had slowed down improved. The largest rolling window took
longer on each format.

## Complete engine totals

Sum one `engine_execution_seconds` observation per request. The
[prior build](../native-requests-join-output-2026-12-15/README.md) was
`bd5131d7e`. The [complete-cohort decision](../../skills/benchmarking.md)
uses the two bold rows independently. The 12 additional interface
controls are separate.

| Input | Requests | Prior seconds | Current seconds | Change | Faster / slower |
| --- | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 159 | 9.124639196 | 7.308106786 | −19.91% | 117 / 42 |
| Parquet | 159 | 9.807772967 | 8.135857428 | −17.05% | 122 / 37 |
| **Same files** | **318** | **18.932412163** | **15.443964214** | **−18.43%** | **239 / 79** |
| **Prepared Vortex** | **159** | **16.263374208** | **13.991248633** | **−13.97%** | **143 / 16** |

[All observations](observations.csv) include the individual increases.
They total 0.261613285 s on the same files and 0.040961665 s on prepared
Vortex. Preparation is outside the Vortex cohort. These are single
observations of a combined build. They cannot establish variance or
isolate the impact of any individual change.

### Added outer join coverage after the run

A later test exposed a gap in the shared small-key cache. An unmatched
build position could be grouped with a real zero, false or empty byte
string. The first unmatched position could also hide the physical type
when deciding whether to admit a cache. The frozen outer joins use
nonempty region and product labels. Their original answers still agree
with the independent reference.

The [cache](../../../shardloom-vortex/src/local_primitives/native_relational_key_cache_inline.rs)
now uses one identity for a stored and an extended NULL, disjoint from
all supported non-null values. Admission uses the bound column. The
[additional public check](../../../python/tests/native_join_selection_cases.py)
compares unmatched, stored NULL and empty strings across five interfaces.
Its LEFT and FULL cases failed on four input combinations before the
correction. They passed after it. The times above apply only to the
original measured commit. Assess the corrected revision separately.

## What changed in the shared engine

Ordinary requests continue to bind through one native plan. The
[implementation review](../../architecture/source-aware-execution-review-2026-12-13.md)
describes the new physical choices and the checks that keep them safe.

- **Integer groups and sets.** Exact integer coordinates can replace
  hashed membership while keeping first-seen group positions. Sparse
  outliers restore general membership from the retained unique keys.
  Across all matched sizes, high-cardinality grouping went from
  2.569579956 s to 0.913871126 s and set intersection from 0.694869459 s
  to 0.139161709 s. The frozen receipts measure the whole request. They
  do not count probes of the integer directory.
- **Source and operator grants.** The [work records](work.csv) show
  one to two source workers on 95 IPC and 17 Vortex requests. Operator
  grants increased on 47 IPC, 17 Parquet and 17 Vortex requests. These
  are overlapping sets. They measure admission, not CPU utilization.
  The same 17 grouped joins per format moved to two operator workers.
  Each format retained 13,490,512 aggregate positions in that subset.
- **Selected values.** Across all requests, direct grouping still
  consumed 40,638,989 positions. The 258,313,690 logical join validation
  obligations also remained unchanged. The largest prepared join alone
  accounted for 63,714,781 of them. Physical value visits may be fewer
  when a native owner can reuse a proof over the very same coordinates.
  [Operator counters](operator-work.csv) cannot show the cost of each visit.
- **Window storage.** A single bounded numeric result can keep a spare
  slot and the winners during frame evaluation. Final ordering still
  checked 31 rows for each five-million-row rolling window and grouped
  count on both builds. That counter measures publication. It cannot
  establish that a window skipped input rows or avoided frame work.

## Regressions and next decisions

| Subset | Prior engine seconds | Current engine seconds |
| --- | ---: | ---: |
| Four million-row LEFT joins on matched files | 0.959951415 | 0.789122375 |
| Two million-row LEFT joins on prepared Vortex | 1.085881251 | 1.021216083 |
| Five Parquet joins with fewer key exclusions | 1.530248542 | 1.653903416 |
| Two five-million-row rolling windows on matched files | 1.443971500 | 1.497771583 |
| Five-million-row rolling window on prepared Vortex | 0.694245083 | 0.721752958 |

Parquet requests 521, 541, 602, 614 and 759 each checked 65,536 key
rows through the selective reader, previously 131,072. They collectively
delivered 6,354 more rows to the native plan. Reported input data bytes
and join match counts stayed equal. Each took longer. Check the range
owner's decision to continue selective reading and the cost of merging
partial states before attributing the difference to extra rows.

On the largest rolling window, trace partition lookup and ordering,
frame updates and value comparison before final publication. A smaller
retained buffer alone does not establish faster execution.

## Public collection on the same files

The 318 public `collect()` calls took 17.062853617 s, down from
20.647791452 s, versus 4.370911329 s for the original saved Polars 2.1.0
calls. The ratio of totals is 3.90×, previously 4.72×. ShardLoom was
faster on 15 calls. No Polars jobs ran again. Its equivalent engine
clock is unavailable. The prepared Vortex and interface cohorts have
no matched public comparator.

Joins, windows and grouped aggregation contribute 4.150 s, 2.558 s
and 2.403 s respectively to the net 12.692 s public difference.
Together they account for 71.79%. Multiway joins have a separate family.
CG-5 and CG-6 still govern any broader claim.

## Validation and reproduction

The [manifest](requests.json) identifies the exact local integration,
tree, runtime digests and validation inventory. The release build came
from that clean checkout. All 15 local checks passed, including 5,073
native tests with 42 ignored, 620 installed checks and 153 reference
cases. The later consecutive-key join work is outside this measurement.

The [receipt audit](receipt-audit.json) and [comparison](comparison.json)
cover 10,311 output rows without a failed request, spill, denied reservation
or external execution. All 159 [answer groups](surface-audit.json)
agreed across formats under the original comparison rules. The five
public surfaces agreed on the small Parquet controls. The initial
failures at 789 and 792 remain in the history.

The original request order, two threads, 2 GiB grant, storage and process
guards, timeouts and uncontrolled filesystem caches were preserved.
All 395 frozen identities matched. No request was repeated. The first
offline comparison expected 18 residual prepared joins. The prior
receipts already classified 31 direct requests and three duplicate
declines out of 34. The corrected reporting step checks this exact
partition and omits the empty summary. Both script digests remain in
the comparison. No timing, cohort, answer or acceptance rule changed.

Recheck the compact evidence from the repository root without running a query.

```sh
python3 -IB docs/benchmarks/native-requests-integer-ranges-2026-12-16/verify.py
```

For another timing pass, use the [frozen declarations](../native-requests-2026-12-13/requests.json)
and [original procedure](../native-requests-integrated-2026-12-13/README.md#how-to-reproduce-the-comparison)
with matching inputs, runtime and separate approval. The compact evidence
cannot regenerate the private input files or independently rerun SQL.
