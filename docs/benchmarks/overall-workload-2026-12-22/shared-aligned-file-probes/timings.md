# Direct Vortex on the same 111 requests

One pass per build on the same input generation. Both include the independently
verified monthly cast. The retained Parquet decision and rival results are unchanged.

| Seconds | Parent | Candidate |
| --- | ---: | ---: |
| Imports | 0.014625 | 0.014844 |
| Context creation | 0.156275 | 0.159841 |
| Registration | 0.000896 | 0.000913 |
| Session setup | 0.171796 | 0.175598 |
| SQL declaration | 0.045241 | 0.046750 |
| Engine execution | 6.805280 | 6.875991 |
| Other work inside `collect()` | 0.206876 | 0.212230 |
| Public `collect()` | 7.012157 | 7.088221 |
| Arrow export | 0.269226 | 0.282663 |
| Execution through Arrow | 7.281383 | 7.370884 |
| **SQL through Arrow** | 7.326624 | 7.417635 |
| **With session setup** | 7.498420 | 7.593232 |

## Whole queries by family, seconds

| Family | Queries | Parent engine | Candidate engine | Parent SQL through Arrow | Candidate SQL through Arrow |
| --- | ---: | ---: | ---: | ---: | ---: |
| Distinct | 5 | 0.088389 | 0.089426 | 0.095613 | 0.096719 |
| Filters | 10 | 0.263580 | 0.269137 | 0.278514 | 0.284704 |
| Grouping | 25 | 1.161449 | 1.186339 | 1.250099 | 1.276291 |
| Joins | 24 | 1.513180 | 1.426301 | 1.549517 | 1.463928 |
| Lookups | 9 | 0.478904 | 0.492175 | 0.649673 | 0.673250 |
| Sets | 2 | 0.057230 | 0.059173 | 0.060260 | 0.062240 |
| TPC-H | 22 | 2.627474 | 2.724057 | 2.734594 | 2.835996 |
| Top-K | 9 | 0.572162 | 0.585463 | 0.597376 | 0.611193 |
| Wide scans | 4 | 0.000706 | 0.000741 | 0.067321 | 0.068606 |
| Windows | 1 | 0.042207 | 0.043179 | 0.043656 | 0.044707 |
