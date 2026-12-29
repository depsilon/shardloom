# Gather selected text from resident and compressed batches in one pass over each output buffer

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop the borrowed text change.** All 444 answers passed. The 111
Parquet workflows took 139.129 ms longer. Engine time rose on all four
inputs. Keep the [Boolean result words](../shared-boolean-result-words/README.md)
build as the reference.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.514699 | 4.635204 | 4.914316 | 5.053445 |
| Direct Vortex | 7.861022 | 8.094766 | 8.382017 | 8.638884 |
| ORC | 6.407144 | 6.559923 | 6.798637 | 6.970445 |
| Arrow IPC | 3.931031 | 4.055256 | 4.324122 | 4.466729 |

Revision `597c18970bc2cd33779e119657248bb15fcbb2ba` compared with
[Boolean result words](../shared-boolean-result-words/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The trial reused selected positions across resident text buffers,
independent dictionaries and compressed batches. Each segment kept its
own labels, validity and owner. The result builder sized the selected
values before copying them into one owned output. If it could not
validate text in this order, the ordinary ordered selection supplied
the original provider error.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| All TPC-H queries | 88 | 9,097.205 | 9,320.232 |
| Q19 | 4 | 616.025 | 610.330 |
| Q02, Q16 and Q22 | 12 | 516.187 | 532.546 |
| Q03, Q05, Q09 and Q10 | 16 | 2,271.328 | 2,339.169 |
| Q14 | 4 | 560.156 | 529.200 |
| All joins | 96 | 4,952.247 | 5,106.073 |
| Top-K | 36 | 2,003.150 | 2,056.787 |
| All queries | 444 | 22,713.895 | 23,345.149 |

Q19 saved 5.695 ms across four inputs. The 96 standalone joins took
153.826 ms longer. The four-input engine total rose 631.253 ms. These
observations include queries outside the affected operator, so they do
not establish that the change caused every difference.

All 212 focused tests and 1,779 selected native tests passed. The
controls mixed dictionary orders and repeated join matches, checked
parent validity, compared the exact provider error with invalid text
requested first or last, and read the result after releasing the sources.
Workspace, wheel and per-input checks passed. Only the trial evidence
is included in the accepted branch.
