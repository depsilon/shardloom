# Resolve filtered decimal positions before observing native storage

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Keep the correctness fix in `f95301815`.** All 444 answers passed.
The timing verdict was **drop**. The Parquet workflow took 350.602 ms
longer. The four-input total went from 27.745 to 29.126 s. All inputs
took longer. The [correctness rule](../../../skills/benchmarking.md#overall-parquet-workload-from-december-22)
makes the repaired build the next comparison parent.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.265977 | 5.596222 | 5.668800 | 6.019403 |
| Direct Vortex | 8.334435 | 8.778905 | 8.857795 | 9.347274 |
| ORC | 7.467555 | 7.756786 | 7.862577 | 8.171837 |
| Arrow IPC | 4.960082 | 5.158562 | 5.355324 | 5.587180 |

Revision `f95301815fa54473f81c5dda50b5ea9bc893826e` compared with
[shared order ranges](../shared-order-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A [regression test](../../../../shardloom-vortex/src/local_primitives/native_payload_decimal_tests.rs)
failed on `1a0991791`. Reading selected positions 1, 3, 1, 1 in a
sliced filtered column of precision two should yield 22, 32, 22, 22.
The provider instead checked the complete physical range, including
unobserved signed 128-bit extremes. This was independent of the
[dropped join proposal](../shared-projected-keys/README.md).

The storage visitor now keeps the filter as a coordinate change.
A required resident copy and its dictionary view map visible positions
to the same original values. A cached position list can be borrowed.
Otherwise adjacent ranks consume a bit iterator and a jump uses native
bit selection. No index vector is added to the source. Keys and private
copies preserve the physical coefficient until observation. The public
copy and validation still report the first selected precision error.

Tests cover shifted masks, repeats, reversals, full and empty masks,
nested filters, nulls, missing positions, cancellation and credit
release. All 1,654 selected native checks passed with six ignored.
The installed build passed 67 public entry point checks and 128
independent decimal group results. The scored workflow increased
in all ten families, including operations without decimal inputs.
This comparison cannot isolate the cause of the broad increase.

The [separate CPU check](../worker-scaling-decimal-selection/README.md)
verified 1,332 answers. Average use was 83.0% at four workers and
67.0% on automatic ten. The utilization objective remains open.
