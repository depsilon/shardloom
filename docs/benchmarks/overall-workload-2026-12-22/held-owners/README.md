# Aggregate demand and held join inputs

[Complete timings](timings.md) · [Per-case observations](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `305e4208234e90ddfc8ffc687bee5156604d3353`.** All 111
answers passed on each input. SQL declaration through Arrow return on
Parquet fell by 399,051,165 ns (2.06%) against the
[retained parent](../encoded-demand/README.md). That parent had only
110 verified Vortex answers. The [first complete pair](../sliced-frames/README.md)
is the valid reference for the Vortex comparison.

| Seconds, 111 calls | Retained parent | First complete pair | This build |
| --- | ---: | ---: | ---: |
| Parquet engine | 18.997588 | 19.259848 | 18.609081 |
| Parquet SQL through Arrow | 19.392202 | 19.655882 | 18.993151 |
| Direct Vortex engine | Incomplete | 44.230165 | 28.096523 |
| Direct Vortex SQL through Arrow | Incomplete | 44.739887 | 28.597067 |

## What changed

- Grouped SQL lowering carries the generated measure inputs, group keys
  and required source references. It no longer adds identity projections
  for unrelated fields. Explicit expressions still run. Scan certificates
  exercise both sides of a join.
- The shared join planner can move a membership filter before expansion
  when held keys and payloads cannot introduce an earlier error. Unknown
  or fallible inputs keep their existing evaluation order.
- Compound group keys stay with shared typed aggregate state, including
  count-only groups with mixed text and integer keys.

The changes use the same execution operators for both sources. Neither
the files nor the clocks changed. The five-second deadline, budget per
case, four workers and 17 persisted Vortex files were held fixed.
Each input had one pass without warmups. This comparison measures the
combined change. It cannot assign savings to individual edits or estimate
run-to-run variation.

| Case | Earlier Vortex engine, ms | Current Vortex engine, ms | Current Parquet engine, ms |
| --- | ---: | ---: | ---: |
| Four text and integer groupings | 5,845.100 | 1,660.631 | 1,241.201 |
| TPC-H 5 | 4,954.597 | 1,056.144 | 353.754 |
| TPC-H 18 | 4,621.199 | 2,160.258 | 529.408 |
| TPC-H 13 | 2,495.575 | 2,500.746 | 453.752 |
| TPC-H 21 | 4,535.087 | 4,545.565 | 2,672.023 |

The paired engine gap narrowed from 24.970317 to 9.487442 seconds.
TPC-H 13, 21 and 18 contribute 58.5% of the remaining difference.
Inspect selected text after key equality, packed probes and decimal
gathers before changing the source adapters.

The 111-call totals combine the 110 passing rows with the independently
verified truncating cast in the environment file. The 109 common answers
use the unchanged local competitor observations. See the timings for
the separate clocks and query families.
