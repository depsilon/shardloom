# Shared integer totals from physical dictionary codes

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 193.044 ms against G223. Engine time across four inputs
rose by 1107.464 ms. G223 remains the four-input reference. The run used one
observation per request and does not establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 4.007541 | 4.341663 | 4.534707 |
| Direct Vortex | 6.920638 | 7.238074 | 7.437812 | 7.894390 |
| ORC | 5.356318 | 5.497857 | 5.742514 | 6.019656 |
| Arrow IPC | 3.400636 | 3.984625 | 3.787801 | 4.503533 |

Revision `dbeb1f6755a3689f1ccc4e1595fe4a6990521448` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

The source can often prove a scalar result from metadata. This trial
runs after those proofs decline. It binds a complete projection of flat
signed INT32 and INT64 columns on a held local file. It requires at
least one dictionary chunk, a SUM or AVG on each field and matching
physical and logical types. It shares each numerator and non-null count
across compatible results. Prior complete or partial coverage takes
precedence. A filter, limit, computed input, unknown encoding, nested
field, incomplete projection or insufficient grant keeps ordinary intake.

The pinned Parquet provider supplies the page reader, levels and index
decoder through a narrow visibility change. The reader checks each
referenced code and adds the dictionary entry to the shared integer
total. Plain sections continue from that total. It allocates no expanded
integer vector or histogram. It still reads all selected compressed
chunks and visits every live value. Range workers hold scratch, chunks
and page workspace under existing credits. They publish in source order.
The existing aggregate owner decides final precision, overflow and NULLs.

All 17 input digests matched. Of 1,487 integer chunks, 1,238 used only
dictionary data pages, 161 mixed plain and dictionary pages and 88 used
only plain pages. All 8,320 data pages for the 32 wide measures used RLE
dictionary codes. These 160 million cells included 3,902,433 NULLs in
317,411,685 compressed bytes. Page headers establish the opportunity.
Scored records do not expose per-query dispatch or allocations.

Separate fixtures exercised V1 and V2 levels, mixed and plain pages,
null groups, skew, aliases, order, widths through 32, filters and a
24 MiB grant. Each build checked 376 answers on four inputs at one
and four workers against independently computed results. Native tests
covered invalid dictionary codes, a late corrupt chunk, cancellation,
generation replacement, retry, retained fields and wide cancellation.
The installed test used all five entry points. The provider suite passed
1,852 tests with two ignored. No new engine, external execution or
implicit preparation was involved.

Peak native reservations fell in 98 requests, rose in 33 and matched in
245. The largest decrease was 33,612,247 bytes on `skew-parquet-4-aliases`.
The largest increase was 6,890,392 bytes on `ordered-ipc-4-width32`.
The observed maximum stayed at 142,672,336 bytes.

For the 94 Parquet controls, materialized input batches went from 1,909
to 337. In 68 requests the count went to zero. The physical read cost
across the sequences rose from 197,987,757 to 258,918,374 bytes. Source
workers matched on all 94. Each population requested increasing widths
in one session. The first column cost the same on both builds. At width
32 the four-worker dictionary case read 8,674,403 bytes on G223 and
15,631,289 on G231. A cold code fold cannot publish the complete native
column for subsequent widening requests. Existing coverage still won
when supplied in advance. The plain control at the same width used
25 batches and 7,649,214 bytes on both builds.

| Parquet wide scans | G223 engine, ms | G231 engine, ms |
| --- | ---: | ---: |
| One measure | 8.110 | 4.324 |
| Four measures | 23.431 | 31.420 |
| Sixteen measures | 86.359 | 56.173 |
| Thirty-two measures | 181.502 | 110.144 |
| All four | 299.402 | 202.061 |

The 97.341 ms decrease on these four calls did not carry the complete
decision. The remaining 107 Parquet requests rose by 161.843 ms in the
engine. IPC also rose by 583.989 ms overall even though it cannot read
Parquet dictionary codes. Do not infer the cost of the new code from
that variation. The one observation determines retention only. A future
test would need a different reuse strategy, with sparse and repeated
requests separated from first use and with all prior controls intact.

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| All wide scans | 16 | 432.260 | 494.761 |
| One measure | 4 | 12.616 | 22.870 |
| Four measures | 4 | 34.031 | 60.468 |
| Sixteen measures | 4 | 124.473 | 160.165 |
| Thirty-two measures | 4 | 261.141 | 251.259 |
| Wide integer Top-K | 12 | 918.025 | 980.131 |
| Joins | 96 | 3,970.637 | 4,107.942 |
| TPC-H | 88 | 7,420.179 | 7,824.149 |
| Grouping | 100 | 3,576.784 | 3,721.628 |
| Top-K | 36 | 1,995.550 | 2,114.397 |
| Lookups | 36 | 1,081.154 | 1,288.498 |
| Filters | 40 | 632.015 | 660.486 |
| Distinct | 20 | 245.647 | 247.584 |
| Sets | 8 | 184.040 | 184.971 |
| Windows | 4 | 82.367 | 83.681 |
| All queries | 444 | 19,620.632 | 20,728.096 |
