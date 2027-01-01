# Direct Vortex on the same 111 requests

One pass per build on the same input generation. Both include the independently
verified monthly cast. The retained Parquet decision and rival results are unchanged.

| Seconds | Parent | Candidate |
| --- | ---: | ---: |
| Imports | 0.014625 | 0.014942 |
| Context creation | 0.156275 | 0.160883 |
| Registration | 0.000896 | 0.000939 |
| Session setup | 0.171796 | 0.176765 |
| SQL declaration | 0.045241 | 0.047235 |
| Engine execution | 6.805280 | 6.914927 |
| Other work inside `collect()` | 0.206876 | 0.212848 |
| Public `collect()` | 7.012157 | 7.127775 |
| Arrow export | 0.269226 | 0.276734 |
| Execution through Arrow | 7.281383 | 7.404509 |
| **SQL through Arrow** | 7.326624 | 7.451744 |
| **With session setup** | 7.498420 | 7.628509 |

## Whole queries by family, seconds

| Family | Queries | Parent engine | Candidate engine | Parent SQL through Arrow | Candidate SQL through Arrow |
| --- | ---: | ---: | ---: | ---: | ---: |
| Distinct | 5 | 0.088389 | 0.087003 | 0.095613 | 0.094560 |
| Filters | 10 | 0.263580 | 0.255706 | 0.278514 | 0.271131 |
| Grouping | 25 | 1.161449 | 1.166520 | 1.250099 | 1.256307 |
| Joins | 24 | 1.513180 | 1.533690 | 1.549517 | 1.571318 |
| Lookups | 9 | 0.478904 | 0.476109 | 0.649673 | 0.652255 |
| Sets | 2 | 0.057230 | 0.057857 | 0.060260 | 0.060989 |
| TPC-H | 22 | 2.627474 | 2.719303 | 2.734594 | 2.830713 |
| Top-K | 9 | 0.572162 | 0.574334 | 0.597376 | 0.600108 |
| Wide scans | 4 | 0.000706 | 0.000767 | 0.067321 | 0.069181 |
| Windows | 1 | 0.042207 | 0.043637 | 0.043656 | 0.045182 |
