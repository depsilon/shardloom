# Reuse checked scalar contributions from sealed join buckets

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain.** All 444 answers matched. On the 111 Parquet calls,
the workflow improved by 5.064 ms. The two fanout joins saved
43.690 ms of engine time on Parquet. The same two joins took
longer on the other inputs. The four-input engine total rose
140.861 ms. This is a narrow decision on a single pass.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.191155 | 4.180687 | 4.586783 | 4.581720 |
| Direct Vortex | 6.956755 | 6.997642 | 7.477114 | 7.516557 |
| ORC | 5.576431 | 5.631907 | 5.969865 | 6.019604 |
| Arrow IPC | 3.578471 | 3.633436 | 3.971724 | 4.022518 |

Revision `585fc8361872d8da62a5d6fb4e2e293da8c45638` compared with
[Integer groups across match frames](../shared-matched-integer-pairs/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A sealed index already knows which keys have duplicates. A direct
integer sum or a product of one integer from each side can now learn
the contribution of a repeated bucket during its first ordinary
traversal. It keeps the exact build sum, counts and maximum magnitude
under that index. A later probe may scale the subtotal only when
every signed product fits. Otherwise the original pairs run in order
and report the first error. No extra scan or pair payload is needed.

The optional directory is local to the reduction. It requires duplicate
keys, at least 512 probes and at least four probes per index entry.
It can spend at most one sixteenth of the available headroom. Pair
conditions and unsupported arithmetic still use ordinary matches.
The existing left join handles missing keys separately.

- Unit tests exercised 16,384 matching and 24,576 left join rows.
  At least 8,192 match positions on one worker used learned state.
  Tests covered NULLs, aliasing, a valid signed minimum, cancelling
  products with an overflowing pair, residual selection, cancellation
  and release of the optional reservation.
- Both builds passed 240 independent joins with one and four workers
  under 64 MiB. Each layout used 70,153 probe rows. Layouts changed
  the order, key ranges, repetitions and misses. Direct, multiplied
  and ineligible expressions agreed on answers, match counts,
  validation counts and aggregate rows. The maximum reported native
  reservation was 7,022,829 bytes on both builds.
- All 194 focused tests and 41 validation stages passed. These
  included 1,947 native tests with six ignored, 66 runtime tests,
  workspace tests and Clippy, 50 public tests across five interfaces
  and 25 additional checks. CPU studies stayed paused.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Two fanout joins | 8 | 542.798 | 506.965 |
| Two grouped star joins | 8 | 763.248 | 779.010 |
| Other grouped dimension joins | 8 | 405.523 | 407.185 |
| Chained date and decimal grouping | 4 | 434.403 | 442.153 |
| Other grouped join chains | 12 | 1,524.354 | 1,543.741 |
| Wide integer Top-K | 12 | 928.527 | 927.006 |
| Joins | 96 | 4,260.310 | 4,331.980 |
| TPC-H | 88 | 7,746.341 | 7,815.254 |
| Grouping | 100 | 3,596.889 | 3,601.813 |
| Top-K | 36 | 2,011.102 | 2,011.874 |
| Lookups | 36 | 1,090.248 | 1,093.488 |
| Wide scans | 16 | 446.565 | 435.069 |
| Filters | 40 | 636.857 | 637.739 |
| Distinct | 20 | 246.033 | 247.892 |
| Sets | 8 | 185.606 | 184.913 |
| Windows | 4 | 82.861 | 83.650 |
| All queries | 444 | 20,302.811 | 20,443.673 |

Subsets overlap. The skewed fanout case on Parquet fell from
76.3 to 32.3 ms. The uniform case rose from 9.7 to 10.0 ms.
Across both queries, direct Vortex took 5.532 ms longer, ORC
0.325 ms longer and Arrow IPC 2.000 ms longer. The pass cannot
establish which input paths reused buckets, or attribute timing
changes in unrelated operators to this code.
