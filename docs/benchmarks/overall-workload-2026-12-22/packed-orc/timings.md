# ORC on the same 111 requests

One pass per build on the same input generation. Both include the independently
verified monthly cast. The retained Parquet decision and rival results are unchanged.

| Seconds | Parent | Candidate |
| --- | ---: | ---: |
| Imports | 0.014607 | 0.014615 |
| Context creation | 0.155709 | 0.156697 |
| Registration | 0.000903 | 0.000909 |
| Session setup | 0.171219 | 0.172221 |
| SQL declaration | 0.042870 | 0.044252 |
| Engine execution | 23.841660 | 21.211813 |
| Other work inside `collect()` | 0.068986 | 0.073878 |
| Public `collect()` | 23.910647 | 21.285691 |
| Arrow export | 0.272876 | 0.272080 |
| Execution through Arrow | 24.183523 | 21.557771 |
| **SQL through Arrow** | 24.226393 | 21.602023 |
| **With session setup** | 24.397612 | 21.774244 |

## Whole queries by family, seconds

| Family | Queries | Parent engine | Candidate engine | Parent SQL through Arrow | Candidate SQL through Arrow |
| --- | ---: | ---: | ---: | ---: | ---: |
| Distinct | 5 | 0.720380 | 0.677169 | 0.723694 | 0.681078 |
| Filters | 10 | 0.260661 | 0.187350 | 0.267435 | 0.194476 |
| Grouping | 25 | 3.006812 | 2.757321 | 3.072503 | 2.821521 |
| Joins | 24 | 4.184499 | 3.690795 | 4.201818 | 3.707759 |
| Lookups | 9 | 0.819967 | 0.656468 | 0.970294 | 0.813569 |
| Sets | 2 | 0.389534 | 0.342840 | 0.390863 | 0.344261 |
| TPC-H | 22 | 10.761453 | 10.274240 | 10.840048 | 10.352513 |
| Top-K | 9 | 2.651401 | 1.808631 | 2.658218 | 1.815282 |
| Wide scans | 4 | 1.003937 | 0.776548 | 1.057858 | 0.830412 |
| Windows | 1 | 0.043015 | 0.040452 | 0.043662 | 0.041151 |
