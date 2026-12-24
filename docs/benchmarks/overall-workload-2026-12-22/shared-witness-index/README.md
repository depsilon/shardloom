# One ordered index for two existence conditions

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `1fbe4b112`.** All 444 answers verified. The complete 111 Parquet workflows
took 100.685 ms less than the [grouped input build](../grouped-input-demand/README.md).
ORC and Arrow IPC improved. Direct Vortex took 53.859 ms more overall,
despite a lower Q21 time. These are single observations.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10.257985 | 10.161700 | 10.656180 | 10.555496 |
| Direct Vortex | 18.745346 | 18.798975 | 19.259869 | 19.313728 |
| ORC | 15.083773 | 14.508988 | 15.466940 | 14.892183 |
| Arrow IPC | 9.719901 | 9.659888 | 10.107681 | 10.044028 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Which operations can share an index

A left semi join keeps rows with a matching witness. A following left
anti join rejects rows with a matching witness under a second condition.
When the unfiltered and filtered builds have the same local source, signed
key and ordered comparison column, both decisions can use one index.
Each key holds the extreme values for all rows and for the subset selected
by the second predicate. The two comparisons retain their own direction
and operator. Only the positive domain can prune probes.

The planner checks both probe bindings through visible names and proves
that omitted intermediate payloads need no further validation. A missing
proof, another source, a limit, a second filtered domain or equality
keeps the original two joins. The shared index uses the existing signed
witness builder, source filters, reservations, worker admission and output
gather. No query name, file extension or SQL spelling controls admission.

## Work observed independently

On the larger Parquet and Vortex fixtures, scan delivery fell from
15,244,439 to 10,363,379 rows for Q21. Parquet replay fell from two
passes to one and detached build rows fell from 3,686,308 to 601,259.
Peak reserved bytes stayed unchanged on both fixtures. This counts
delivery at the scan boundary. It does not measure physical disk reads.

| Engine time for Q21, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 456.284 | 540.732 | 459.961 | 449.006 |
| Current | 375.083 | 478.286 | 368.804 | 359.376 |

The [updated ranking](timings.md#where-to-investigate-first) puts
repeated inputs and selective joins at 59.0% of the net gap across
109 common answers. Q18 now has the largest individual gap.

## Validation

The parent replayed a second build in the Parquet test and opened a
second provider scan in the Vortex test. Both tests passed with the
change. Independent comparisons cover null keys and values, signed
extremes, duplicate and out-of-order keys, dictionary arrays, both
operand orders and shared probes. Other fixtures check cancellation,
reservation release, distinct sources, mismatched operands and limits.
All 586 focused native tests, 3,438 selected workspace tests, 54 public
checks and 82 harness tests passed. Formatting, strict Clippy and
byte-for-byte report replay passed. Competitor receipts stayed fixed.
CSV, TSV and Avro remain paused.
