# Direct Vortex on the same 111 requests

One pass per build on the same input generation. Both include the independently
verified monthly cast. The retained Parquet decision and rival results are unchanged.

| Seconds | Parent | Candidate |
| --- | ---: | ---: |
| Imports | 0.014522 | 0.014858 |
| Context creation | 0.155863 | 0.161385 |
| Registration | 0.000908 | 0.000922 |
| Session setup | 0.171292 | 0.177166 |
| SQL declaration | 0.043898 | 0.046178 |
| Engine execution | 23.089546 | 23.739791 |
| Other work inside `collect()` | 0.194343 | 0.196904 |
| Public `collect()` | 23.283889 | 23.936695 |
| Arrow export | 0.269998 | 0.275396 |
| Execution through Arrow | 23.553887 | 24.212091 |
| **SQL through Arrow** | 23.597785 | 24.258269 |
| **With session setup** | 23.769077 | 24.435434 |

## Whole queries by family, seconds

| Family | Queries | Parent engine | Candidate engine | Parent SQL through Arrow | Candidate SQL through Arrow |
| --- | ---: | ---: | ---: | ---: | ---: |
| Distinct | 5 | 0.183826 | 0.181182 | 0.191400 | 0.188613 |
| Filters | 10 | 0.242341 | 0.248745 | 0.257410 | 0.263981 |
| Grouping | 25 | 3.036075 | 3.256663 | 3.118743 | 3.342210 |
| Joins | 24 | 4.928658 | 4.981048 | 4.965229 | 5.018245 |
| Lookups | 9 | 0.555874 | 0.562977 | 0.722598 | 0.731216 |
| Sets | 2 | 0.157745 | 0.173066 | 0.160569 | 0.175935 |
| TPC-H | 22 | 12.478449 | 12.830780 | 12.586408 | 12.941153 |
| Top-K | 9 | 1.410504 | 1.409124 | 1.434017 | 1.432709 |
| Wide scans | 4 | 0.001025 | 0.001125 | 0.064924 | 0.067685 |
| Windows | 1 | 0.095049 | 0.095079 | 0.096487 | 0.096521 |
