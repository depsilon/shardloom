# Pack ordinal counts beside exact join membership words

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain.** All 444 answers matched. The 111 Parquet workflows took
21.787 ms less. Engine time fell on all four inputs by a combined
118.987 ms. The selective five-join case improved across all inputs.
These are single observations.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.082475 | 4.062068 | 4.483146 | 4.461359 |
| Direct Vortex | 7.007396 | 6.948437 | 7.525951 | 7.469288 |
| ORC | 5.538974 | 5.510959 | 5.925806 | 5.902878 |
| Arrow IPC | 3.512300 | 3.500695 | 3.903620 | 3.891741 |

Revision `8612275670040573921efebaf09230d802e7580c` compared with
[Bounded ordered index](../shared-bounded-ordered-index/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired observations](comparison.md) include every regression,
[per-request clocks](pairs.csv) and [resource checks](paired_resources.json).
The original execution tag contains the shared prefix twice. The
receipt and directory preserve that identifier.

The ordered join index used to store a machine-sized ordinal beside
each 64 membership bits. The new directory groups eight membership
words. After the first block, each block starts with its base ordinal.
Seven 9-bit offsets fit in one word because at most 448 keys precede
the last word in the block. One population count gives the exact
ordinal within a word. An existence probe reads just the membership
bit. One contiguous allocation owns all words.

The build still chooses a bitmap automatically only when it costs
at most half as much as sorted keys. A smaller directory remains
available under memory pressure. Duplicate offsets, ordered matches
and the worker admission rule are unchanged. This preserves the
density guard removed in the rejected wider admission experiment.

- For 257 keys spaced 19 apart, the directory now takes 768 bytes
  compared with 1,232 previously and 2,056 for sorted keys. Tests
  cover dense and empty blocks, shifted boundaries, partial tails,
  both signed extremes, descending order, shared boundary keys,
  duplicates, cancellation, exact credit and a one-byte shortage.
- All 288 independent join cases at 64 MiB agreed across four inputs
  with one and four workers. Each stride had 48 cases including
  skew, shuffled keys and order controls. At stride 19, the sum of
  retained index bytes fell from 2,049,536 to 1,083,008. At stride
  25 it fell from 2,049,536 to 1,263,104. Strides 32 and 61 were
  unchanged. Peak native reservations stayed at 9,593,892 bytes.
- The 192 composite-key controls also agreed. Their largest native
  reservation rose from 25,995,082 to 26,001,620 bytes. A smaller
  directory does not guarantee a lower peak for the whole query.
  All 96 calendar controls agreed.
- Validation included 246 focused tests, formatting, Clippy, 3,453
  workspace tests, 1,968 native tests with six ignored, 66 CLI
  checks, 50 installed-package checks and 25 supplemental checks.

The selective chain's engine time fell from 143.206 to 132.090 ms
on Parquet, 230.659 to 216.729 on direct Vortex, 177.524 to 169.412
on ORC and 109.528 to 97.761 on IPC. Filters, distinct and sets
increased slightly in aggregate. The named subsets below overlap the
family rows. Only the last row counts every call exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Selective key chain | 4 | 660.917 | 615.993 |
| Other joins with ordered keys | 20 | 2,173.282 | 2,161.982 |
| Two grouped star joins | 8 | 635.223 | 632.324 |
| Two fanout joins | 8 | 502.515 | 501.924 |
| Other grouped dimension joins | 8 | 411.034 | 396.574 |
| Mixed range and membership joins | 4 | 452.402 | 450.741 |
| Paired text alternatives | 4 | 365.546 | 364.310 |
| Wide integer Top-K | 12 | 926.621 | 922.714 |
| Joins | 96 | 4,176.448 | 4,152.687 |
| TPC-H | 88 | 7,661.828 | 7,581.443 |
| Grouping | 100 | 3,616.260 | 3,613.567 |
| Top-K | 36 | 2,002.215 | 2,002.021 |
| Lookups | 36 | 1,092.540 | 1,082.498 |
| Wide scans | 16 | 437.751 | 432.349 |
| Filters | 40 | 639.140 | 641.041 |
| Distinct | 20 | 247.658 | 248.127 |
| Sets | 8 | 183.744 | 185.498 |
| Windows | 4 | 83.561 | 82.927 |
| All queries | 444 | 20,141.145 | 20,022.159 |
