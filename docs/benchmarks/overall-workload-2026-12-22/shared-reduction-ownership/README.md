# Share an open group table without copying it

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `1b45840df` by explicit maintainer decision.** The Parquet
rule gave drop. Keep the original observation of 6.155729126 s
against 6.093148457 s. Across all four inputs, the sum fell from
31.425214414 s to 31.391197626 s. The retained build becomes the
comparison parent.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.697568 | 5.751017 | 6.093148 | 6.155729 |
| Direct Vortex | 10.354524 | 10.391274 | 10.864180 | 10.902611 |
| ORC | 8.244416 | 8.111586 | 8.631040 | 8.495441 |
| Arrow IPC | 5.444259 | 5.446593 | 5.836847 | 5.837416 |

Revision `1b45840df1168c294587aa16beaac6b1ee2c8a85` compared with
[shared batch progress](../shared-batch-progress/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Remove the fixed reader pair. A reader can now lend an owned portion
after the first batch, even when the operator has a growing table.
That table moves with the next portion. Only independent, bounded
summaries can overlap. A reader seals its state once and publishes
failures in source order. A recording keeps the original batches.

The transfer tests follow one allocation across multiple handoffs.
A skewed 1,121,164-row fixture includes nulls and keys introduced
in the last portion. Two admitted workers over three IPC batches
now produce two states. Read requests, bytes and answers agree with
serial execution. Tests also cover cancellation, disconnected
helpers, panic and a later decoder error.

Grouping over the four inputs fell from 5.12158 s to 5.03766 s.
ORC grouping improved by 125.78 ms, while Parquet and direct Vortex
grouping took 8.22 ms and 42.21 ms longer. The separate
[CPU study](../worker-scaling-ownership/README.md#cpu-use-by-family-and-input)
verifies all 1,332 calls. The overall 90% goal remains open.
