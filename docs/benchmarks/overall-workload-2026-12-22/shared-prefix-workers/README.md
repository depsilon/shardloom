# Share the CPU grant across ranking and late payload reads

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** The complete 111-query Parquet workflow improved
by 110.923 ms. All 444 answers checked out. The four engine totals
and the four SQL-through-Arrow totals decreased.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 7.189656 | 7.077431 | 7.584264 | 7.473341 |
| Direct Vortex | 12.171219 | 12.069417 | 12.678325 | 12.575491 |
| ORC | 11.404382 | 10.508607 | 11.814639 | 10.893379 |
| Arrow IPC | 7.049991 | 6.730806 | 7.456224 | 7.112606 |

Revision `1813b5c6379bc595c776e5d80cde5b88a80b7b29` compared with
[shared chain reductions](../shared-chain-reductions/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [range scheduler](../../../../shardloom-vortex/src/local_primitive_relational_ranges.rs)
now uses the same capacity calculation as PulseWeave. A worker validates
all its rows and offers a bounded prefix to the same comparator used by
the caller. Merge order follows source order. Key-first reads keep exact
source positions and defer wide payloads until the winners are known.
Direct Vortex lends its CPU budget to key workers, then joins the workers
before the provider reads payloads. The existing capillary row target
bounds large Vortex key splits. None of these decisions relies on a query
name.

| Nine Top-K cases, engine ms | Parent | Trial |
| --- | ---: | ---: |
| Parquet | 558.978 | 427.838 |
| Direct Vortex | 1,411.349 | 1,323.040 |
| ORC | 1,825.564 | 1,314.462 |
| Arrow IPC | 805.734 | 721.743 |

The four wide Parquet sorts account for nearly all of that input's
improvement. The 32-column case took 49.650 ms after 99.995 ms on the
parent. Filtered cases were little changed. The grouped Top-K on IPC
rose from 97.7 to 141.4 ms. The Parquet TPC-H engine total also rose
from 2.924 to 2.949 s. Both are single observations.

On a separate 133,201-row input the same session ran key-only and
wide sorts with and without a filter, at one, four and two workers on
each input. All 48 results matched the independently ordered rows.
The parent reported one ranking worker in every call. The trial
reported the requested grant for both ranking and reading in all 48.
These counts do not measure utilization. All 80 separate relational
controls passed. Tests cover ties, nulls, offsets, backpressure,
underfunded state, retries after cancellation, and the case where
persistent provider threads already own the grant.

## What can move out of preparation

A prepared data file changes the stored bytes. A `PreparedVortexSource`
holds an opened file and its generation through a call. Any direct Vortex
file can supply the latter. Each capability has a different proof.

| Capability | What the shared read can use | What a rewrite can change |
| --- | --- | --- |
| File and segment pruning | [Bound scan evidence](../../../../shardloom-vortex/src/local_primitives/native_file_scan_evidence.rs) and [exact footer exclusion](../../../../shardloom-vortex/src/local_primitive_file_pruning.rs) apply to an opened source. A missing bound leaves the rows in the scan. | [Stream layout options](../../../../shardloom-vortex/src/vortex_ingest_column_layout.rs) can change column boundaries. A scan cannot invent missing statistics or zones. |
| Encoded keys | Reuse compatible dictionary values and codes while the source owns them. [Column coverage](../../../../shardloom-vortex/src/universal_format_io/demanded/coverage.rs) may publish only complete eligible fields. A sparse visit cannot stand in for a complete region. | The [native sink](../../../../shardloom-vortex/src/local_primitive_native_sink.rs) can preserve dictionary ordinals and a short final chunk. [Direct import](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_dictionary_tail_tests.rs) already tests that case. Equal-looking codes from different dictionaries remain distinct until identity is proven. |
| Positions and narrow reads | [Located batches](../../../../shardloom-vortex/src/universal_format_io/demanded.rs) and [group selections](../../../../shardloom-vortex/src/universal_format_io/demanded/selection.rs) preserve original offsets. The [Vortex payload reader](../../../../shardloom-vortex/src/local_primitives/sort_payload.rs) fetches only winning positions from the same admitted sources. Merge in source order before evaluating offsets and ties. | Rewriting can change the bytes required for scattered winners. A saved position cannot survive a new generation without a new mapping. |
| Repeated reads | [The Vortex owner](../../../../shardloom-vortex/src/resident_session.rs) validates the held generation around both phases. [Compatibility readers](../../../../shardloom-vortex/src/universal_format_io/demanded/source.rs) validate held files and collection membership. Use this evidence when lending a range, even within a single request. | A rewrite creates another source identity. Neither a path nor an earlier successful call grants permission to reuse its results. |

This trial exercises worker handoff and late reads. It does not measure
the cost or payoff of creating a separate prepared file. The remaining
[cross-format work](../../../architecture/phased-execution-plan.md)
tracks the gaps in shared admission, dictionary lifetimes and filtered
position reuse.
