# Direct Vortex on the same 111 requests

One pass per build on the same input generation. Both include the independently
verified monthly cast. The retained Parquet decision and rival results are unchanged.

| Seconds | Parent | Candidate |
| --- | ---: | ---: |
| Imports | 0.014567 | 0.014625 |
| Context creation | 0.156194 | 0.156275 |
| Registration | 0.000892 | 0.000896 |
| Session setup | 0.171653 | 0.171796 |
| SQL declaration | 0.045298 | 0.045241 |
| Engine execution | 6.842574 | 6.805280 |
| Other work inside `collect()` | 0.207400 | 0.206876 |
| Public `collect()` | 7.049974 | 7.012157 |
| Arrow export | 0.273646 | 0.269226 |
| Execution through Arrow | 7.323619 | 7.281383 |
| **SQL through Arrow** | 7.368918 | 7.326624 |
| **With session setup** | 7.540570 | 7.498420 |

## Whole queries by family, seconds

| Family | Queries | Parent engine | Candidate engine | Parent SQL through Arrow | Candidate SQL through Arrow |
| --- | ---: | ---: | ---: | ---: | ---: |
| Distinct | 5 | 0.087420 | 0.088389 | 0.094574 | 0.095613 |
| Filters | 10 | 0.270520 | 0.263580 | 0.285772 | 0.278514 |
| Grouping | 25 | 1.157075 | 1.161449 | 1.244004 | 1.250099 |
| Joins | 24 | 1.519617 | 1.513180 | 1.555403 | 1.549517 |
| Lookups | 9 | 0.488036 | 0.478904 | 0.662511 | 0.649673 |
| Sets | 2 | 0.057023 | 0.057230 | 0.059989 | 0.060260 |
| TPC-H | 22 | 2.643405 | 2.627474 | 2.753473 | 2.734594 |
| Top-K | 9 | 0.575630 | 0.572162 | 0.600963 | 0.597376 |
| Wide scans | 4 | 0.000718 | 0.000706 | 0.067602 | 0.067321 |
| Windows | 1 | 0.043129 | 0.042207 | 0.044628 | 0.043656 |
