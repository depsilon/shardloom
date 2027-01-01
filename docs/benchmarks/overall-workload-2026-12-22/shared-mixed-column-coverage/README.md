# Reusing validated fields across mixed projections

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 847.241 ms against G223. Engine time across four inputs
rose by 5040.177 ms. G223 remains the four-input reference. The run used one
observation per request and does not establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 4.493514 | 4.341663 | 5.188904 |
| Direct Vortex | 6.920638 | 7.413739 | 7.437812 | 8.089954 |
| ORC | 5.356318 | 5.687916 | 5.742514 | 6.341325 |
| Arrow IPC | 3.400636 | 7.065641 | 3.787801 | 7.697728 |

Revision `5555aa9f9570eb5357fe7644725ccdb0c8b8731c` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

### What changed

The existing Parquet coverage owner could lend a completed key until
a date, decimal or Boolean joined the projection. The candidate checks
individual fields against the direct Arrow storage contract. It can hold
eligible dates and decimals, read an unsupported Boolean fresh and
reassemble fields in request order. It never publishes the Boolean or a
result. Before queueing a new record it checks whether the value buffers
alone would exceed the existing per-record limit. All directory, backing
and composition credits still apply.

The first version exposed a second cost. A warm join read no file data
but copied 16,389 rows into replay. A complete fixed-width intake can
now carry the proof of its original credited owner through composition.
A partial view or one assembled from separate fragments cannot claim
that owner. The ordinary replay cost comparison still decides whether to
lend the backing allocation. The repaired fixture copied five tail rows on
both cold and warm reads. The warm read served 32,778 field rows across
three regions with zero decoded rows and zero requested payload bytes.
One, two and four workers agreed. Three earlier tests expected even
complete warm buffers to be copied. They now check the exact short tail
or zero copies, including release and order. The partial-record control
still requires a copy.

### Separate work controls

One 17,003-row fixture held a key, then requested overlapping fields.
Each row below reports one transition. Requested bytes exclude metadata
outside the reader's data-byte counter. Field rows count one hit per
field and source row, so several hits can refer to the same source row.

| Projection | G223 field rows reused | Candidate field rows reused | G223 bytes | Candidate bytes |
| --- | ---: | ---: | ---: | ---: |
| 211-row prefix | 0 | 211 | 234,542 | 146,708 |
| Mixed fields | 0 | 17,003 | 442,098 | 277,177 |
| Fresh Boolean | 0 | 34,006 | 245,892 | 2,168 |
| Warm fields | 0 | 51,009 | 442,098 | 0 |

The cost is a larger live record. In this fixture the key alone held
about 187 KB. The candidate held about 594 KB after the mixed read.
A separate 33,811-row fixture requested 16 additional integer columns.
Their 4,327,808 value bytes alone exceeded the 4 MiB optional limit.
The next key request read 335,696 bytes on the parent and zero on the
candidate. The wide request still consumed its actual input.

Both installed builds checked 344 independently calculated results each.
Five 30,100-row populations cover shuffled and ordered keys, sparse and
all-null invoices, and a 24 MiB grant. The sixth population exercises the
oversized record with a 64 MiB grant. Each ran on four inputs at one and
four workers. Group sums, minima, maxima and counts were checked against
the generated arrays. No fallback or external execution was permitted.

| Parquet control counter over 86 calls | G223 | G232 |
| --- | ---: | ---: |
| Reused field rows | 602,000 | 3,077,622 |
| Regions with hits | 80 | 282 |
| Decoded rows | 2,309,866 | 1,640,244 |
| Requested data bytes | 11,273,986 | 8,804,252 |

Peak native reservations fell in 32 requests, rose in 131 and matched in
181. The largest decrease was 3,548,634 bytes on `too-wide-parquet-1-key_again`.
The largest increase was 825,440 bytes on `sparse-null-parquet-1-change`.
The observed maximum stayed at 20,903,216 bytes.

The scored workload uses ordinary SQL through Arrow return. Repeated
inputs inside a plan and overlap between requests are separate effects.
Across the four inputs, engine time on the mixed joins rose by 665.700 ms.
The repeated-input subset rose by 366.094 ms. Both include unrelated work.
The decision uses all 111 Parquet workflows.

### Interpretation

Every one of the 110 previously common calls was slower in engine time
on both Parquet and IPC. Median candidate-to-parent ratios were 1.147 and
2.054 respectively. The IPC reader does not consume Parquet coverage.
All eight worker receipts reported no guard failures. The single pass
cannot explain this broad shift, isolate a field-lookup cost or establish
that the same loss would repeat. The original decision stands.

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Mixed date and decimal joins | 32 | 3,296.985 | 3,962.685 |
| Repeated input queries | 32 | 2,016.543 | 2,382.637 |
| Wide reads | 16 | 432.260 | 793.702 |
| Wide payloads | 12 | 918.025 | 1,384.165 |
| Joins | 96 | 3,970.637 | 4,539.246 |
| TPC-H | 88 | 7,420.179 | 8,857.118 |
| Grouping | 100 | 3,576.784 | 4,276.847 |
| Top-K | 36 | 1,995.550 | 2,703.861 |
| Lookups | 36 | 1,081.154 | 1,969.946 |
| Filters | 40 | 632.015 | 860.873 |
| Distinct | 20 | 245.647 | 316.429 |
| Sets | 8 | 184.040 | 224.964 |
| Windows | 4 | 82.367 | 117.824 |
| All queries | 444 | 19,620.632 | 24,660.809 |
