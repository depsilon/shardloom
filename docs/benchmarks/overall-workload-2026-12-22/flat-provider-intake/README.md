# Validate flat batches at the native provider boundary

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Keep the coordinated provider update.** The performance verdict remains
drop. The 111 Parquet workflows took 10.960 ms longer than the ordered
index build. All 444 answers passed. The new provider graph is the
reference for subsequent checks so they use the same dependencies.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.424747 | 5.433498 | 5.827566 | 5.838526 |
| Direct Vortex | 10.128922 | 9.393026 | 10.642187 | 9.910953 |
| ORC | 7.752907 | 7.695258 | 8.137754 | 8.088700 |
| Arrow IPC | 5.038015 | 5.033058 | 5.423314 | 5.433478 |

Revision `717cd4b6583c9e2c605c0dda79408fe600cfed8b` compared with
[shared index admission](../shared-index-admission/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The two dependency proposals require a consistent set of Arrow, Parquet,
Vortex and Flight libraries. See the [version and provenance review](../../../dependencies/vortex-upstream-review.md).
Carry the ordered index fix on both sides. Retain encoded delivery,
required-field checks and the original credit policy. A leaf requires
no stack for descendants. Traverse nested and repeated values only
where they are reachable. Test unchanged array identity, visible nulls,
cancellation, exact reservations and release.

Across four inputs the workflow decreased by 759.164 ms. Direct Vortex
accounted for a decrease of 731.234 ms. The four-input join total
decreased by 724.61 ms and Top-K by 184.32 ms. Grouping increased by
83.24 ms. These single observations compare the complete coordinated
change with the ordered index build. They cannot isolate the effect of
a particular dependency or of flat traversal.

The [separate CPU check](../worker-scaling-native-providers/README.md)
verified 1,332 calls. Automatic used 68.4% of its allowance and four
workers used 85.2%. The CPU target remains open.
