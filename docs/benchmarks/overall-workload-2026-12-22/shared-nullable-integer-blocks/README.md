# Share exact integer reductions over nullable blocks and encoded runs

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop this trial.** All 444 answers matched. The 111 Parquet
workflows took 28.432 ms longer. The
[short-page build](../shared-short-page-cutoffs/README.md)
remains the reference.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.507986 | 4.518753 | 4.902397 | 4.930830 |
| Direct Vortex | 7.838324 | 7.906880 | 8.358767 | 8.432557 |
| ORC | 6.394191 | 6.394769 | 6.784705 | 6.789540 |
| Arrow IPC | 3.952632 | 3.944959 | 4.347306 | 4.339539 |

Revision `b075bedab82f6e06245903fb928e066a50bc61ae` compared with
[Short page cutoffs](../shared-short-page-cutoffs/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The trial combined integer values in blocks of up to 1,024 rows.
Dense validity words removed the missing positions from the total.
Sparse words visited only present values. Both calculations used exact
integer arithmetic. Floating-point inputs, unsigned 64-bit values and
arbitrary selections retained their original update order.

The relational accumulator also borrowed native constants, run ends and
dictionary values from the existing encoded reader. It reserved counts
before allocating a dictionary histogram. Compatible adjacent SUM and
AVG measures reused the same contribution while keeping separate states.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| One column | 4 | 23.462 | 21.939 |
| Four columns | 4 | 69.578 | 64.593 |
| Sixteen columns | 4 | 260.611 | 238.061 |
| Thirty-two columns | 4 | 527.970 | 488.475 |
| Wide scans | 16 | 881.621 | 813.068 |
| Filters | 40 | 636.318 | 638.599 |
| Joins | 96 | 4,950.126 | 4,983.537 |
| All queries | 444 | 22,693.133 | 22,765.360 |

The first four rows make up wide scans. They saved 68.553 ms in the
engine, including 19.293 ms on Parquet. The complete Parquet engine
time rose by 10.766 ms. The four-input total rose by 72.227 ms. This
single pass cannot establish the cause of movement outside wide scans.

Independent checks used 131,389 rows and up to 32 nullable columns.
Eight public SQL statements ran with one and four workers on each
input, twice without result reuse. All 128 answers matched on each
build. The initial unscored reference rounded a large integer sum
before division, changing one AVG by one floating-point step. The
corrected reference divides the exact total before rounding. No
scored result used the initial reference.

Native checks covered partial validity words, arbitrary contents in null
slots, signed extremes, cancellation, aliases, late slices and denied
histogram credit. A public native-file plan visited three runs across
4,000 rows without preparing a full value column. A separate memory
test reduced a slice of a 100-million-row array under a 2 MiB grant.
