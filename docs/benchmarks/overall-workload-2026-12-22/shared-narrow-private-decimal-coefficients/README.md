# Keep proved private decimal coefficients in narrower native buffers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 89.774 ms against G223. Engine time across the four inputs
rose by 70.898 ms. G223 remains the four-input reference.
One observation per request cannot establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 4.025699 | 4.341663 | 4.431437 |
| Direct Vortex | 6.920638 | 6.849336 | 7.437812 | 7.370238 |
| ORC | 5.356318 | 5.416986 | 5.742514 | 5.805098 |
| Arrow IPC | 3.400636 | 3.399510 | 3.787801 | 3.796993 |

Revision `2e4246f29d1ce6d364e74e3506559b66642abfad` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

The parent bound exact decimal scale and precision, then emitted a
128-bit coefficient for every arithmetic result. The trial changes
only private operands of a subsequent exact arithmetic expression.
It proves a signed 32- or 64-bit interval from the declared decimal or
integer domains and exact literals. Each operation checks scale alignment
and all four endpoint combinations independently. A later product
cannot inherit the proof for a sum. If a proof fails, the existing
wide evaluator retains responsibility for overflow and cancellation.

The existing native decimal operand borrows each narrower buffer with
its logical type and validity. The private builder reserves the actual
value and validity storage, checks required NULLs and precision and
transfers the grant with the values. Projected and shared results keep
the original Decimal128 representation. No aggregate sharing or reader
changes entered this trial.

### Independent arithmetic evidence

A separate diagnostic traced arithmetic on eleven independent requests
using the ordinary input definitions. It paired each private emission
with a subsequent operand borrow by buffer identity, width and extent.
All eleven answers matched. Ten used narrow intermediates. The single
product in Q06 did not. No buffer in this fixture needed a widening
copy before the next arithmetic operation.

| Coefficient payload | G223 representation | Trial |
| --- | ---: | ---: |
| 32-bit values | 0 | 0 |
| 64-bit values | 0 | 10,273,090 |
| 128-bit values | 21,161,870 | 10,888,780 |
| Value bytes produced | 338,589,920 | 256,405,200 |

Of 8,682 narrowed batches, none lacked a corresponding borrow.
The narrow values comprised 5,460,951 subtractions and 4,812,139
additions. Q01 supplied 9,624,278 of those values. The 82,184,720-byte
difference uses the original width for the same observed outputs.
It excludes validity, alignment, wrappers and allocator capacity.
Cumulative value bytes do not measure peak residency or CPU work.
The ordinary decision build omitted the diagnostic counters.

On Parquet, total engine time for the ten requests that exercised
narrowing in the independent control rose by 27.262 ms. Other TPC-H
requests rose by 21.775 ms and the other 89 rose by 33.621 ms. These
are whole requests. Individual movements cannot be attributed to
coefficient width alone. The aggregate workflow missed the gate. Remove the runtime change.

### Independent controls

Parent and trial matched the unbounded integer reference on all 384
calls across ordered, shuffled, dense, sparse, boundary and NULL-rich
inputs. The eight expressions included signed extremes, scale changes,
mixed widths, products, wide differences, conditional evaluation and
public output. Each ran with one and four workers under a 64 MiB grant
on all four inputs. No external engine or fallback was used. Peak
reservations fell on 33 calls, rose on 54 and tied on 297. The maximum
was 6,601,107 bytes for both builds. The largest increase was 160,397
bytes for sparse data with four workers. These observations include
concurrent source and operator state.

The 66 focused native tests covered both private widths, exact
literals, one-past bounds, unrepresentable and cancelling intermediates,
sliced validity, hidden storage, required NULLs, first errors, denied
reservations, grant release, cancellation, pointer identity and public
Decimal128 results. The feature checks passed 2,065 tests with six
ignored. The workspace passed 3,453 tests, the CLI passed 66 targeted
tests and all 37 repository checks passed. All 59 installed checks
and the four input preflights passed. CPU studies remain paused.

### Parquet workflow by disjoint request set

| Requests | Prior engine, ms | Trial engine, ms | Prior SQL through Arrow, ms | Trial SQL through Arrow, ms |
| --- | ---: | ---: | ---: | ---: |
| Q01, Q03, Q05, Q07, Q08, Q09, Q10, Q14, Q15, Q19 | 877.361 | 904.624 | 941.898 | 971.215 |
| Other TPC-H | 629.605 | 651.381 | 642.999 | 665.135 |
| Other 89 | 2436.073 | 2469.694 | 2756.765 | 2795.087 |
| All 111 | 3943.040 | 4025.699 | 4341.663 | 4431.437 |

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Revenue and pricing | 40 | 4,430.717 | 4,454.127 |
| Grouped pricing | 4 | 806.619 | 835.243 |
| Joined calculation | 4 | 612.040 | 625.229 |
| Conditional pricing | 4 | 297.233 | 299.500 |
| Single product | 4 | 300.647 | 310.203 |
| Two grouped star joins | 8 | 469.909 | 471.568 |
| Two fanout joins | 8 | 513.420 | 503.005 |
| Wide reads | 16 | 432.260 | 433.267 |
| Wide payloads | 12 | 918.025 | 924.553 |
| Joins | 96 | 3,970.637 | 3,957.224 |
| TPC-H | 88 | 7,420.179 | 7,467.351 |
| Grouping | 100 | 3,576.784 | 3,602.974 |
| Top-K | 36 | 1,995.550 | 1,998.731 |
| Lookups | 36 | 1,081.154 | 1,085.040 |
| Filters | 40 | 632.015 | 635.304 |
| Distinct | 20 | 245.647 | 245.928 |
| Sets | 8 | 184.040 | 183.020 |
| Windows | 4 | 82.367 | 82.693 |
| All queries | 444 | 19,620.632 | 19,691.531 |
