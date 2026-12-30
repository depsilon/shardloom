# Fold compatible integer measures before group publication

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 2.437 ms against G223. Engine time across all four inputs
fell by 137.695 ms. G223 remains the four-input reference. This is one
observation per request. It does not establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 3.939186 | 4.341663 | 4.344100 |
| Direct Vortex | 6.920638 | 6.859308 | 7.437812 | 7.391035 |
| ORC | 5.356318 | 5.306088 | 5.742514 | 5.698644 |
| Arrow IPC | 3.400636 | 3.378356 | 3.787801 | 3.773446 |

Revision `a86dd2b4b9698f755b57864c457e5af545f258d9` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

A source-backed aggregate may use a block subtotal only for one signed
integer key and compatible COUNT, SUM, AVG and extremum measures on one
resident i64 value. SUM or AVG must be present. The checked interval has one NULL slot and at most
257 slots in total, including gaps. A batch needs 512 rows and at least
16 rows per possible slot. The group index still owns first encounters
and equality. A partial holds exactly the touched representatives in
encounter order. Existing state merges publish the checked counts,
sums and extrema. Filters, independently evaluated values, mixed keys,
encoded leaves that would need execution, outliers and optional credit
denial retain the original ordinal path.

The first-occurrence selection reserves capacity only for possible
representatives. Its index width still follows the original input extent.
The same bound applies to newly observed dimension keys and incomplete
group merges. Tests cross the 65,536-row boundary, retain a shifted run
without a position buffer, reject excess coordinates and refund credits.
An input with widely separated signed endpoints declines the partial
before any group enters the index.

### First encounters and order

On a separate 65,536-row Parquet fixture with 17 keys, the native
scan passed all rows to the bounded accumulator. It supplied no row-level
ordinals and resolved at most 2,176 representatives across the pages.
One- and four-worker answers agreed. NULL keys, all-null inputs, signed
endpoints, count overflow, cancellation, denied scratch and a short tail
also have direct controls.

An initial focused check caught a regression in ordered merging. The
results matched, but three ordered edge groups became zero because the
hash index saw only the representatives of a constant interval. The
measured build leaves a monotone prefix of 128 valid signed keys to the
ordered index. The original check and all 20 other focused checks passed.
This branch adds an interval check on eligible pages and keeps the
scratch live through publication.

### Independent comparison

Each installed build also answered 192 generated requests. Eight
populations, three measure sets, one and four workers and four inputs
agreed with independent sums, means, extrema, counts and conditional
contributions. These controls include shifted ranges, skew, NULLs, a
late outlier, sparse keys and 32,003 possible keys. The conditional case
still evaluates the original CASE projection before grouping.

Peak native reservations fell on 49 controls, rose on 12 and matched
on 131. All 12 increases were at four workers. The largest was 202,455
bytes for sparse IPC subtotals. The largest decrease was 289,298 bytes
for small-domain Parquet subtotals. Both builds peaked at 23,851,692
bytes across these controls. No request exceeded its 64 or 256 MiB grant.
These peaks include overlapping reader and merge state. They do not
isolate scratch allocations or process resident memory.

### What decided the result

Engine time fell on every input, including 3.854 ms on Parquet.
Parquet declaration, work outside the engine in collect and Arrow
export together rose by 6.291 ms. The complete workflow fell by
102.566 ms combined across all four inputs. The decision still uses
the 111 Parquet statements alone. Preserve the original observation
without attributing a small difference to the Rust change.

Engine time for the seven bucket queries across inputs fell by 229.569 ms.
The eight two-key controls rose by 14.159 ms. The remaining 384 calls
rose by 77.716 ms. These are whole requests. Group labels are workload
controls and do not establish that every page entered the new reducer.

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Seven bucket groups | 28 | 933.231 | 703.662 |
| Single integer totals | 12 | 307.680 | 183.015 |
| Comparison and conversion | 8 | 422.859 | 397.556 |
| Extrema and mean | 4 | 114.008 | 65.935 |
| Grouped mean | 4 | 88.684 | 57.156 |
| Two-key controls | 32 | 1,449.929 | 1,464.088 |
| High-cardinality controls | 16 | 417.178 | 422.375 |
| Grouped decimal probes | 16 | 1,961.469 | 1,957.838 |
| Joins | 96 | 3,970.637 | 3,970.269 |
| TPC-H | 88 | 7,420.179 | 7,440.945 |
| Grouping | 100 | 3,576.784 | 3,371.813 |
| Top-K | 36 | 1,995.550 | 2,009.788 |
| Lookups | 36 | 1,081.154 | 1,095.365 |
| Wide scans | 16 | 432.260 | 442.503 |
| Filters | 40 | 632.015 | 635.718 |
| Distinct | 20 | 245.647 | 248.596 |
| Sets | 8 | 184.040 | 183.942 |
| Windows | 4 | 82.367 | 83.999 |
| All queries | 444 | 19,620.632 | 19,482.938 |
