# Sliced frame-of-reference storage

[Measured clocks](timings.md) · [Cases](cases.csv) ·
[Build and input identities](environment.json) · [Replay](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Coverage recovered. The performance trial did not pass.** Build
`754b23ae048cc137828f8f4a62ab1e4e59de5c40` verified all 111 answers
on both inputs. Keep the [faster Parquet parent](../encoded-demand/README.md)
as the decision reference. The full Parquet workflow increased by
263,679,716 ns (1.36%). This single pass cannot establish variance.

| Same workload | Parent | Candidate |
| --- | ---: | ---: |
| Parquet answers of 111 | 111 | 111 |
| Parquet engine, s | 18.997588 | 19.259848 |
| Parquet SQL through Arrow, s | 19.392202 | 19.655882 |
| Direct Vortex answers of 111 | 110 | 111 |
| Direct Vortex engine, s | Incomplete | 44.230165 |
| Direct Vortex SQL through Arrow, s | Incomplete | 44.739887 |

The numeric gatherer now checks the resident storage under a slice
inside a frame of reference. Reads still go through the original array
owner, preserving logical offsets, reference values and sparse patches.
The 17 Vortex files, Parquet inputs, four workers, per-case budgets
and five-second limit were unchanged. The formerly incomplete TPC-H 21
finished with a verified answer. No earlier observation filled a gap.

## Where to investigate

The paired engine gap was 24.970317 seconds. The following disjoint
cases account for 68.0% of that difference. The comparison locates
expensive plans. It does not isolate a file codec or a single operator.

| Case | Parquet engine, ms | Vortex engine, ms |
| --- | ---: | ---: |
| TPC-H 5 | 358.280 | 4,954.597 |
| TPC-H 18 | 547.512 | 4,621.199 |
| TPC-H 13 | 461.901 | 2,495.575 |
| TPC-H 21 | 2,759.597 | 4,535.087 |
| Four text and integer groupings | 1,341.333 | 5,845.100 |

Both ShardLoom totals include the independently verified truncating
cast. To reconstruct them, combine the 110 populated case rows with
the cast clocks in the environment file. The cross-engine comparison
keeps the 109 matching answers and reuses the saved competitor results.
