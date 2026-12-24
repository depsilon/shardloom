# Preserve column demand through grouped inputs

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `858d00042`.** All 444 answers verified. The 111 Parquet workflows
used 224.167 ms less than the [resident join build](../resident-join-input/README.md).
Direct Vortex and IPC improved. ORC used 118.237 ms more despite the
improvement on Q02. One pass cannot attribute unrelated changes to the rule.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10.476508 | 10.257985 | 10.880347 | 10.656180 |
| Direct Vortex | 18.821290 | 18.745346 | 19.329592 | 19.259869 |
| ORC | 14.955882 | 15.083773 | 15.348703 | 15.466940 |
| Arrow IPC | 10.080733 | 9.719901 | 10.476139 | 10.107681 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Where column demand stopped

The binder could narrow the probe beside an aggregate over one local
scan. An aggregate over a joined input instead prevented an enclosing
projection and filter from discarding unused join payloads. The shared
binder now follows the ownership proof for the full bound grouping input.
An aggregate remains a stopping point for column removal. It still
computes every key and measure. The existing rules protect validation
on held files, unproven values, caller-owned streams and mixed inputs.
The change does not alter SQL, reader implementations or join order.

## Independent work checks

The larger Parquet Q02 fixture returned the same 100 rows. Demand fell
from 28 to 19 physical columns. Part of the input could then use the
existing key filter before payload decode. It selected 3,231 of 166,000
rows for payload reads. The source read 7,530,267 data bytes compared
with 41,237,263 on the parent. Rows copied into replay fell from 672,330
to 8,330. The build still visited 664,000 matching rows. Direct Vortex
also returned 100 rows and kept the same match count.

| Engine time for Q02, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 516.866 | 766.697 | 531.488 | 507.417 |
| Current | 354.070 | 701.883 | 346.557 | 354.681 |

The [updated ranking](timings.md#where-to-investigate-first) places
repeated inputs and selective joins first. They account for 59.5% of
the net gap on 109 comparable answers. Q21 and Q18 now lead the
individual gaps. A query-level difference is only a way to choose the
next investigation.

## Validation

Two failing parent tests exposed an extra physical column and a read
of a damaged page that no operator needed. The candidate skips that page
and still fails on damage to the aggregate value. A held-file test
checks a hidden invalid decimal on a row rejected by a later filter.
Repeated input, duplicate matches, NULL keys and memory release are
covered. The focused suite passed 581 tests. The selected workspace
suite passed 3,438 tests. Formatting, strict Clippy, 54 public checks,
81 harness tests and byte-for-byte report replay passed. CSV, TSV and
Avro remain paused.
